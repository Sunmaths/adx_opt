# ============================================================
#  ADX ssp_bid 优化  v3 — Spark Edition (sparklyr)
#
#  Converted from opt_v3.R (data.table / mclapply) to
#  sparklyr + dplyr for execution on a Spark cluster.
#
#  Key changes vs opt_v3.R:
#    - All heavy computation runs on the Spark cluster
#    - mclapply segment loops replaced by grouped Spark
#      window functions (one pass over the full dataset)
#    - quantile breaks + cut() replaced by ntile() window fn
#    - percentile_approx() injected via dbplyr::sql()
#    - collect() called only for plotting and final display
#    - Full lookup table written to Parquet on HDFS/cloud
#
#  Profit model with fandian_ratio:
#    effective_revenue = dsp_bid * (1 - fandian_ratio)
#    net profit        = effective_revenue - ssp_bid
#    Type B threshold  = effective_revenue >= ssp_bid
#
#  Steps:
#    Step 1  Data validation
#    Step 2  Loss reason decomposition
#    Step 3  Win profit analysis
#    Step 4  SSP bid variation filter
#    Step 5  2D demand surface visualisation (top 6 segments)
#    Step 6  Full lookup table construction
#    Step 7  Recommendation output & plots
# ============================================================

library(sparklyr)
library(dplyr)
library(dbplyr)       # sql() for raw Spark SQL expressions
library(ggplot2)
library(scales)
library(forcats)
library(patchwork)
library(tidyr)

# ── Output directory ────────────────────────────────────────
OUTPUT_DIR <- "output_all/optimization_v3_spark"
dir.create(OUTPUT_DIR, showWarnings = FALSE, recursive = TRUE)

save_plot <- function(p, name, w = 11, h = 6.5) {
  path <- file.path(OUTPUT_DIR, paste0(name, ".png"))
  ggsave(path, p, width = w, height = h, dpi = 150)
  message("  Saved → ", path)
}

theme_adx <- function() {
  theme_minimal(base_size = 12) +
    theme(plot.title    = element_text(face = "bold", size = 14),
          plot.subtitle = element_text(colour = "grey50"),
          legend.position = "bottom")
}

# ── Hyperparameters ─────────────────────────────────────────
N_DSP_BINS <- 5
N_SSP_BINS <- 8
MIN_N_CELL <- 20
MIN_SEG_N  <- 1000

SEG <- c("dsp_id", "os_label", "pkg_name", "hour_group")


# ════════════════════════════════════════════════════════════
#  Spark Connection
#  Adjust master and config to match your cluster setup.
#  Add executor memory / cores inside spark_config() as needed.
# ════════════════════════════════════════════════════════════
conf <- spark_config()
# conf$spark.executor.memory  <- "8g"
# conf$spark.executor.cores   <- 4
# conf$spark.executor.instances <- 20

sc <- spark_connect(master = "yarn", config = conf)


# ════════════════════════════════════════════════════════════
#  Data Loading
#  Option A – read directly from HDFS / cloud (recommended)
#  Option B – register an existing R data frame (testing only)
# ════════════════════════════════════════════════════════════

## Option A (recommended): adjust path to your data location
# Ensure the path points to the dt_0620 dataset.
dt_sdf <- spark_read_parquet(sc, name = "dt",
                              path = "hdfs:///data/adx/opt/")
# dt_sdf <- spark_read_csv(sc, name = "dt",
#                          path  = "hdfs:///data/adx/opt/dt_0620.csv",
#                          delimiter = "|",
#                          infer_schema = TRUE)

## Option B – small data / local testing only
# dt_sdf <- sdf_copy_to(sc, as.data.frame(dt), name = "dt", overwrite = TRUE)


# ── Column standardisation ──────────────────────────────────
dt_sdf <- dt_sdf |>
  mutate(
    win = (label == 1L),
    effective_revenue = dsp_bid * (1 - fandian_ratio),
    os_label = case_when(
      os == 1L ~ "Android",
      os == 2L ~ "iOS",
      TRUE     ~ "Other"
    ),
    hour_group = case_when(
      data_hour <= 6  ~ "夜间(0-6)",
      data_hour <= 12 ~ "上午(7-12)",
      data_hour <= 18 ~ "下午(13-18)",
      TRUE            ~ "晚间(19-23)"
    )
  )

# Cache the base table — referenced in every subsequent step
dt_sdf <- sdf_persist(dt_sdf)
message(sprintf("  Total rows loaded: %s", comma(sdf_nrow(dt_sdf))))


# ════════════════════════════════════════════════════════════
#  Step 1  Data Validation
# ════════════════════════════════════════════════════════════
message("\n── Step 1: 数据验证 ──────────────────────────────")

win_check <- dt_sdf |>
  filter(win, !is.na(dsp_bid), !is.na(dsp_bid_price)) |>
  summarise(
    match_rate = mean(as.double(abs(dsp_bid - dsp_bid_price) < 1)),
    n          = n()
  ) |>
  collect()

ssp_check <- dt_sdf |>
  filter(win, !is.na(ssp_bid), !is.na(ssp_final_price)) |>
  summarise(
    match_rate = mean(as.double(abs(ssp_bid - ssp_final_price) < 1)),
    n          = n()
  ) |>
  collect()

overall_wr <- dt_sdf |>
  summarise(win_rate = mean(as.double(win))) |>
  collect()

message(sprintf("  dsp_bid ≈ dsp_bid_price 一致率: %.2f%%  (n=%s)",
                win_check$match_rate * 100, comma(win_check$n)))
message(sprintf("  ssp_bid ≈ ssp_final_price 一致率: %.2f%%  (n=%s)",
                ssp_check$match_rate * 100, comma(ssp_check$n)))
message(sprintf("  整体赢价率: %.2f%%", overall_wr$win_rate * 100))


# ════════════════════════════════════════════════════════════
#  Step 2  Loss Reason Decomposition
# ════════════════════════════════════════════════════════════
message("\n── Step 2: 输单原因分解 ──────────────────────────")

dt_sdf <- dt_sdf |>
  mutate(
    loss_type = case_when(
      win                                                       ~ NA_character_,
      is.na(dsp_bid) | is.na(ssp_bid) | is.na(fandian_ratio)    ~ "C_数据缺失",
      effective_revenue < ssp_bid                                ~ "A_DSP出价不足",
      TRUE                                                      ~ "B_竞争超价"
    ),
    is_type_b          = !win & !is.na(dsp_bid) & !is.na(ssp_bid) & !is.na(fandian_ratio) &
                         effective_revenue >= ssp_bid,
    opportunity_profit = if_else(is_type_b, effective_revenue - ssp_bid, NA_real_)
  ) |>
  sdf_persist()

total_loss_n <- dt_sdf |>
  filter(!win) |>
  summarise(n = n()) |>
  collect() |>
  pull(n)

loss_summary <- dt_sdf |>
  filter(!win) |>
  group_by(loss_type) |>
  summarise(count = n()) |>
  collect() |>
  mutate(pct = scales::percent(count / total_loss_n, accuracy = 0.1)) |>
  arrange(desc(count))

print(loss_summary)

# Opportunity profit vs realised profit by segment
type_b_seg <- dt_sdf |>
  filter(is_type_b) |>
  group_by(across(all_of(SEG))) |>
  summarise(
    b_count            = n(),
    total_oppty_profit = sum(opportunity_profit, na.rm = TRUE)
  )

win_seg <- dt_sdf |>
  filter(win, !is.na(dsp_bid), !is.na(ssp_bid), !is.na(fandian_ratio)) |>
  group_by(across(all_of(SEG))) |>
  summarise(
    win_count     = n(),
    actual_profit = sum(effective_revenue - ssp_bid, na.rm = TRUE)
  )

# full_join + coalesce in Spark, then collect before pmax()
seg_combined <- win_seg |>
  full_join(type_b_seg, by = SEG) |>
  mutate(
    actual_profit      = coalesce(actual_profit,      0),
    total_oppty_profit = coalesce(total_oppty_profit, 0)
  ) |>
  arrange(desc(total_oppty_profit)) |>
  collect() |>
  mutate(oppty_ratio = total_oppty_profit / pmax(actual_profit, 1))

top20 <- seg_combined |>
  filter(!is.na(pkg_name)) |>
  slice_head(n = 20) |>
  mutate(seg = paste(dsp_id, os_label, substr(pkg_name, 1, 18), hour_group, sep = "|"))

top20_long <- top20 |>
  select(seg, actual_profit, total_oppty_profit) |>
  pivot_longer(-seg, names_to = "type", values_to = "profit")

p_oppty <- ggplot(top20_long,
                  aes(x = fct_reorder(seg, profit, .fun = sum), y = profit, fill = type)) +
  geom_col(position = "stack") +
  coord_flip() +
  scale_y_continuous(labels = comma) +
  scale_fill_manual(values = c("actual_profit"      = "#4285f4",
                               "total_oppty_profit" = "#fbbc04"),
                    labels = c("已实现利润", "类型B机会利润")) +
  labs(title = "Top 20 流量段：已实现利润 vs 类型B机会利润",
       x = NULL, y = "利润", fill = NULL) +
  theme_adx()
save_plot(p_oppty, "01_actual_vs_opportunity_profit", h = 8)


# ════════════════════════════════════════════════════════════
#  Step 3  Win Profit Analysis
# ════════════════════════════════════════════════════════════
message("\n── Step 3: 赢价利润分析 ──────────────────────────")

win_stats <- dt_sdf |>
  filter(win, !is.na(dsp_bid), !is.na(ssp_bid), !is.na(fandian_ratio),
         dsp_bid > 0, ssp_bid > 0) |>
  mutate(
    adx_profit = effective_revenue - ssp_bid,
    take_rate  = adx_profit / effective_revenue
  )

win_summary <- win_stats |>
  summarise(
    n_win         = n(),
    avg_profit    = mean(adx_profit),
    avg_take_rate = mean(take_rate)
  ) |>
  collect()

message(sprintf("  赢价记录: %s 条",       comma(win_summary$n_win)))
message(sprintf("  平均 ADX 利润/次: %.2f", win_summary$avg_profit))
message(sprintf("  平均抽成率: %.2f%%",    win_summary$avg_take_rate * 100))

# Use percentile_approx on Spark before collecting the plot data
profit_pcts <- win_stats |>
  summarise(
    p99 = sql("percentile_approx(adx_profit, 0.99)"),
    med = sql("percentile_approx(adx_profit, 0.50)")
  ) |>
  collect()

win_plot_data <- win_stats |>
  filter(adx_profit <= profit_pcts$p99) |>
  select(adx_profit) |>
  collect()

p_profit_dist <- ggplot(win_plot_data, aes(adx_profit)) +
  geom_histogram(aes(y = after_stat(density)), bins = 80,
                 fill = "#4285f4", alpha = 0.7) +
  geom_density(colour = "#1a73e8", linewidth = 0.9) +
  geom_vline(xintercept = profit_pcts$med,
             linetype = "dashed", colour = "#ea4335") +
  scale_x_continuous(labels = comma) +
  labs(title    = "赢价单次 ADX 利润分布（effective_revenue − ssp_bid）",
       subtitle = paste0("中位数: ", round(profit_pcts$med)),
       x = "ADX 利润", y = "Density") +
  theme_adx()
save_plot(p_profit_dist, "02_win_profit_distribution")


# ════════════════════════════════════════════════════════════
#  Step 4  SSP Bid Variation Filter
# ════════════════════════════════════════════════════════════
message("\n── Step 4: ssp_bid 自然变动检验 ──────────────────")

ssp_variation <- dt_sdf |>
  filter(!is.na(ssp_bid), ssp_bid > 0) |>
  group_by(across(all_of(SEG))) |>
  summarise(
    n_total  = n(),
    win_rate = mean(as.double(win)),
    ssp_mean = mean(ssp_bid),
    ssp_var  = var(ssp_bid),
    ssp_p10  = sql("percentile_approx(ssp_bid, 0.10)"),
    ssp_p90  = sql("percentile_approx(ssp_bid, 0.90)")
  ) |>
  mutate(
    ssp_cv  = sqrt(ssp_var) / ssp_mean,
    p90_p10 = ssp_p90 / ssp_p10
  ) |>
  filter(n_total >= MIN_SEG_N) |>
  collect() |>
  arrange(desc(ssp_cv))

elastic_segs <- ssp_variation |>
  filter(ssp_cv > 0.15, p90_p10 > 1.5)

message(sprintf("  总流量段: %d，变动充分（CV>0.15）: %d",
                nrow(ssp_variation), nrow(elastic_segs)))


# ════════════════════════════════════════════════════════════
#  Step 5  2D Demand Surface Visualisation (top 6 segments)
# ════════════════════════════════════════════════════════════
message("\n── Step 5: 2D 需求曲面可视化 ─────────────────────")

top6_segs <- elastic_segs |>
  arrange(desc(n_total)) |>
  slice_head(n = 6)

# Push the segment filter list back to Spark as a broadcast join
top6_sdf <- sdf_copy_to(sc, top6_segs[SEG], name = "top6_segs", overwrite = TRUE)

# 2D binning: dsp_bin within SEG, then ssp_bin within SEG × dsp_bin
top6_binned <- dt_sdf |>
  inner_join(top6_sdf, by = SEG) |>
  filter(!is.na(ssp_bid), ssp_bid > 0, !is.na(dsp_bid), dsp_bid > 0, !is.na(fandian_ratio)) |>
  group_by(across(all_of(SEG))) |>
  mutate(dsp_bin = ntile(dsp_bid, N_DSP_BINS)) |>
  ungroup() |>
  group_by(across(all_of(c(SEG, "dsp_bin")))) |>
  mutate(ssp_bin = ntile(ssp_bid, N_SSP_BINS)) |>
  ungroup()

# Bin medians via separate aggregations then join back
dsp_mids <- top6_binned |>
  group_by(across(all_of(c(SEG, "dsp_bin")))) |>
  summarise(dsp_bin_mid = sql("percentile_approx(dsp_bid, 0.5)"))

ssp_mids <- top6_binned |>
  group_by(across(all_of(c(SEG, "dsp_bin", "ssp_bin")))) |>
  summarise(ssp_bin_mid = sql("percentile_approx(ssp_bid, 0.5)"))

# Cell-level aggregation
cells_top6 <- top6_binned |>
  group_by(across(all_of(c(SEG, "dsp_bin", "ssp_bin")))) |>
  summarise(
    n           = n(),
    win_rate    = mean(as.double(win)),
    # mean() ignores NULLs in Spark — equivalent to mean(effective_revenue[win == TRUE])
    bin_dsp_avg = mean(if_else(win, effective_revenue, NA_real_))
  ) |>
  left_join(dsp_mids, by = c(SEG, "dsp_bin")) |>
  left_join(ssp_mids, by = c(SEG, "dsp_bin", "ssp_bin")) |>
  filter(n >= MIN_N_CELL, !is.na(bin_dsp_avg)) |>
  mutate(
    exp_profit = win_rate * (bin_dsp_avg - ssp_bin_mid),
    seg_label  = paste(dsp_id, os_label, hour_group, sep = " · "),
    dsp_tier   = paste0("tier-", dsp_bin, " (dsp≈", round(dsp_bin_mid), ")")
  ) |>
  collect()

if (nrow(cells_top6) > 0) {
  opt_pts_top6 <- cells_top6 |>
    filter(exp_profit > 0) |>
    group_by(seg_label, dsp_bin) |>
    slice_max(exp_profit, n = 1, with_ties = FALSE) |>
    ungroup()

  p_surface <- ggplot(cells_top6,
                      aes(ssp_bin_mid, win_rate, colour = dsp_tier, group = dsp_tier)) +
    geom_line(linewidth = 0.8) +
    geom_point(aes(size = n), alpha = 0.7) +
    facet_wrap(~seg_label, scales = "free") +
    scale_x_continuous(labels = comma) +
    scale_y_continuous(labels = percent_format(accuracy = 0.1)) +
    scale_size_continuous(range = c(1, 4)) +
    labs(title    = "2D 需求曲面：P(win | ssp_bid, dsp_tier)",
         subtitle = "每条线 = 一个 dsp_bid 分位桶；高 dsp 层在高 ssp_bid 下仍有较高赢价率",
         x = "ssp_bid（桶中位数）", y = "赢价率",
         colour = "DSP bid 层", size = "请求量") +
    theme_adx() +
    theme(legend.position = "right", legend.text = element_text(size = 7))
  save_plot(p_surface, "03_2d_demand_surface", w = 15, h = 9)

  p_profit_surface <- ggplot(cells_top6 |> filter(exp_profit > 0),
                             aes(ssp_bin_mid, exp_profit, colour = dsp_tier, group = dsp_tier)) +
    geom_line(linewidth = 0.8) +
    geom_point(aes(size = n), alpha = 0.7) +
    geom_point(data = opt_pts_top6, shape = 18, size = 5, colour = "black") +
    facet_wrap(~seg_label, scales = "free") +
    scale_x_continuous(labels = comma) +
    scale_y_continuous(labels = comma) +
    scale_size_continuous(range = c(1, 4)) +
    labs(title    = "期望利润曲线（按 dsp_bid 层）",
         subtitle = "黑色菱形 = 各层最优 ssp_bid；高价请求应设更高 ssp_bid",
         x = "ssp_bid（桶中位数）", y = "期望利润/次",
         colour = "DSP bid 层", size = "请求量") +
    theme_adx() +
    theme(legend.position = "right", legend.text = element_text(size = 7))
  save_plot(p_profit_surface, "04_2d_profit_curve", w = 15, h = 9)
}


# ════════════════════════════════════════════════════════════
#  Step 6  Full Lookup Table (all elastic segments)
#
#  opt_v3.R looped over each segment with mclapply.
#  Here a single grouped Spark job replaces the entire loop:
#  ntile() partitioned by SEG produces per-segment quantile
#  bins across all segments in one distributed pass.
# ════════════════════════════════════════════════════════════
message("\n── Step 6: 构建 (流量段 × dsp_tier) 查找表 ──────")

elastic_sdf <- sdf_copy_to(sc, elastic_segs[SEG],
                            name = "elastic_segs", overwrite = TRUE)

# Filter base data to elastic segments only
elastic_data <- dt_sdf |>
  inner_join(elastic_sdf, by = SEG) |>
  filter(!is.na(ssp_bid), ssp_bid > 0, !is.na(dsp_bid), dsp_bid > 0, !is.na(fandian_ratio)) |>
  sdf_persist()

# 2D binning in two grouped mutate passes
binned_all <- elastic_data |>
  group_by(across(all_of(SEG))) |>
  mutate(dsp_bin = ntile(dsp_bid, N_DSP_BINS)) |>
  ungroup() |>
  group_by(across(all_of(c(SEG, "dsp_bin")))) |>
  mutate(ssp_bin = ntile(ssp_bid, N_SSP_BINS)) |>
  ungroup() |>
  sdf_persist()   # reused by cells_all and cur_stats_all

# Bin medians
dsp_mids_all <- binned_all |>
  group_by(across(all_of(c(SEG, "dsp_bin")))) |>
  summarise(dsp_bin_mid = sql("percentile_approx(dsp_bid, 0.5)"))

ssp_mids_all <- binned_all |>
  group_by(across(all_of(c(SEG, "dsp_bin", "ssp_bin")))) |>
  summarise(ssp_bin_mid = sql("percentile_approx(ssp_bid, 0.5)"))

# Cell-level demand surface
cells_all <- binned_all |>
  group_by(across(all_of(c(SEG, "dsp_bin", "ssp_bin")))) |>
  summarise(
    n           = n(),
    win_rate    = mean(as.double(win)),
    bin_dsp_avg = mean(if_else(win, effective_revenue, NA_real_))
  ) |>
  left_join(dsp_mids_all, by = c(SEG, "dsp_bin")) |>
  left_join(ssp_mids_all, by = c(SEG, "dsp_bin", "ssp_bin")) |>
  filter(n >= MIN_N_CELL, !is.na(bin_dsp_avg)) |>
  mutate(exp_profit = win_rate * (bin_dsp_avg - ssp_bin_mid))

# Optimal ssp_bin per (segment × dsp_tier): argmax exp_profit
# Grouped filter translates to a Spark SQL window MAX — no loop needed
opt_policy <- cells_all |>
  filter(exp_profit > 0) |>
  group_by(across(all_of(c(SEG, "dsp_bin")))) |>
  filter(exp_profit == max(exp_profit)) |>
  ungroup()

# Current policy stats per (segment × dsp_tier)
cur_stats_all <- binned_all |>
  group_by(across(all_of(c(SEG, "dsp_bin")))) |>
  summarise(
    n_total        = n(),
    dsp_lo         = min(dsp_bid),
    dsp_hi         = max(dsp_bid),
    cur_win_rate   = mean(as.double(win)),
    # median of ssp_bid on winning requests only
    cur_ssp_mid    = sql("percentile_approx(CASE WHEN win THEN ssp_bid END, 0.5)"),
    # profit per request counting losses as 0
    cur_avg_profit = mean(if_else(win, effective_revenue - ssp_bid, 0.0))
  ) |>
  ungroup()

# Join and compute uplift — keep only segments with positive uplift
lookup_sdf <- opt_policy |>
  inner_join(cur_stats_all, by = c(SEG, "dsp_bin")) |>
  mutate(
    profit_uplift_per_req = exp_profit - cur_avg_profit,
    total_profit_uplift   = profit_uplift_per_req * n_total
  ) |>
  filter(total_profit_uplift > 0) |>
  arrange(desc(total_profit_uplift)) |>
  sdf_persist()

message(sprintf("  查找表条目数: %d  (流量段 × dsp_tier)", sdf_nrow(lookup_sdf)))


# ════════════════════════════════════════════════════════════
#  Step 7  Recommendation Output
# ════════════════════════════════════════════════════════════
message("\n── Step 7: 推荐输出 ──────────────────────────────")

recommend_sdf <- lookup_sdf |>
  transmute(
    dsp_id,
    os_label,
    pkg_name,
    hour_group,
    dsp_tier          = dsp_bin,
    dsp_bid_范围      = paste0("[", round(dsp_lo), ", ", round(dsp_hi), "]"),
    dsp_bid_中位数    = round(dsp_bin_mid,  1),
    总请求量          = n_total,
    当前ssp_bid       = round(cur_ssp_mid,  1),
    最优ssp_bid       = round(ssp_bin_mid,  1),
    当前赢价率        = round(cur_win_rate,  4),
    最优期望赢价率    = round(win_rate,      4),
    利润提升_per_req  = round(profit_uplift_per_req, 2),
    利润提升_总量     = round(total_profit_uplift,   0)
  )

# Write the full table to Parquet on HDFS / cloud storage
spark_write_parquet(
  recommend_sdf,
  path = "hdfs:///data/adx/opt/lookup_table_v3/",
  mode = "overwrite"
)
message("  Full lookup table written to HDFS Parquet.")

# Collect top 30 rows for local display and CSV
recommend_local <- recommend_sdf |>
  head(30) |>
  collect()

message("  推荐查找表 Top 30：")
print(recommend_local)

write.csv(recommend_local,
          file.path(OUTPUT_DIR, "lookup_table_v3_top30.csv"),
          row.names = FALSE)

# Bubble chart — top 100 entries
bubble_data <- lookup_sdf |>
  head(100) |>
  collect()

p_bubble <- ggplot(
  bubble_data,
  aes(x = profit_uplift_per_req, y = total_profit_uplift,
      size = n_total, colour = os_label)
) +
  geom_point(alpha = 0.65) +
  geom_hline(yintercept = median(bubble_data$total_profit_uplift, na.rm = TRUE),
             linetype = "dashed", colour = "grey60") +
  geom_vline(xintercept = 0, colour = "grey80") +
  scale_x_continuous(labels = comma) +
  scale_y_continuous(labels = comma) +
  scale_size_continuous(range = c(2, 10), labels = comma) +
  labs(title    = "v3 调价推荐气泡图（Spark Edition）",
       subtitle = "每个点 = 一个 (流量段 × dsp_tier)；右上角 = 高优先级",
       x = "利润提升/次", y = "利润提升总量",
       size = "请求量", colour = "OS") +
  theme_adx()
save_plot(p_bubble, "05_v3_recommend_bubble", w = 11, h = 7)

# Total expected uplift across all optimisable entries
total_uplift <- lookup_sdf |>
  summarise(total = sum(total_profit_uplift)) |>
  collect() |>
  pull(total)

message(sprintf("\n  预期总利润增量（所有可优化条目）: %s", comma(round(total_uplift))))
message("\n✅ v3 Spark 优化分析完毕 → ", OUTPUT_DIR)

spark_disconnect(sc)
