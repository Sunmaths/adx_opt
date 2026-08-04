# ============================================================
#  ADX ssp_bid 优化  v5 — Spark Edition (sparklyr)
#
#  基于 opt_v5.R 的 Spark 集群版本，采用 "Spark 做聚合 + R 做曲线拟合" 的
#  混合架构，保留 v5 的核心方法论：
#
#    1. 70/30 train/holdout 划分（按流量段 key + request_id hash，可复现）。
#    2. Beta 收缩赢率（先验等效样本量 BETA_K）。
#    3. Isotonic 单调回归拟合需求曲线，在细网格上 argmax 期望利润。
#    4. 跨 dsp_tier 单调约束（高 tier 推荐价 ≥ 低 tier）。
#    5. Holdout 行级 uplift_i = proxy_opt_profit_i - cur_profit_i，
#       计算 se、z 值与可靠性等级（可靠/谨慎/不可信）。
#    6. 局部 effective_revenue：取 holdout 中 ssp_bid 最接近 opt_ssp 的桶。
#
#  与单机 v5 的差异：
#    - 随机划分由 per-row hash 实现，而非 R 的 set.seed/runif。
#    - Isotonic 拟合在 R 中对聚合后的 cell 表进行（~6 万行，可轻松单机处理）。
#    - 行级 holdout CI 在 Spark 中通过 join + stddev_samp 完成。
#    - 全量查找表以 Parquet 写入 HDFS，本地同时输出 CSV/Excel/PNG。
#
#  利润模型：
#    effective_revenue = dsp_bid * (1 - fandian_ratio)
#    net profit        = effective_revenue - ssp_bid
#    Type B threshold  = effective_revenue >= ssp_bid
#
#  流量段维度：
#    SEG = c("dsp_id", "os_label", "pkg_name", "hour_group")
# ============================================================

library(sparklyr)
library(dplyr)
library(dbplyr)
library(ggplot2)
library(scales)
library(forcats)
library(data.table)
library(openxlsx)

OUTPUT_DIR <- "output_all/optimization_v5_spark"
dir.create(OUTPUT_DIR, showWarnings = FALSE, recursive = TRUE)

# ── 超参数 ─────────────────────────────────────────────────
N_DSP_BINS    <- 5L     # dsp_bid 分位桶数（外层）
N_SSP_BINS    <- 10L    # ssp_bid 子桶数（每个 dsp_tier 内）
MIN_N_CELL    <- 50L    # 每格最小样本数
MIN_SEG_N     <- 1000L  # 流量段最小样本数
HOLDOUT_RATIO <- 0.30   # holdout 比例
FINE_GRID_N   <- 50L    # isotonic 细网格点数
BETA_K        <- 50     # Beta 收缩先验等效样本量
SEED_SALT     <- 2024L  # hash salt，保证可复现

SEG <- c("dsp_id", "os_label", "pkg_name", "hour_group")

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

# ── Spark 连接 ─────────────────────────────────────────────
# 根据集群资源调整 executor memory / cores / instances
conf <- spark_config()
# conf$spark.executor.memory   <- "8g"
# conf$spark.executor.cores    <- 4
# conf$spark.executor.instances <- 20

sc <- spark_connect(master = "yarn", config = conf)


# ════════════════════════════════════════════════════════════
#  数据读取
#  Option A：HDFS Parquet（推荐）
#  Option B：HDFS CSV（自动检测并丢弃前导行号列）
#  Option C：本地 R data frame（小数据测试）
# ════════════════════════════════════════════════════════════

## Option A（推荐）：从 HDFS Parquet 读取
# dt_sdf <- spark_read_parquet(sc, name = "dt",
#                              path = "hdfs:///data/adx/opt/")

## Option B：从 HDFS CSV 读取
# dt_sdf <- spark_read_csv(sc, name = "dt",
#                          path  = "hdfs:///data/adx/opt/dt_0620.csv",
#                          delimiter    = "|",
#                          header       = TRUE,
#                          infer_schema = TRUE)
# # 若 CSV 带前导行号列，Spark 会命名为 _c0，自动丢弃
# if ("_c0" %in% colnames(dt_sdf)) {
#   dt_sdf <- dt_sdf |> select(-`_c0`)
# }

## Option C（本地测试）：把 R 中的 dt 复制到 Spark
# dt_sdf <- sdf_copy_to(sc, as.data.frame(dt), name = "dt", overwrite = TRUE)

# 这里默认使用 Option A；请根据实际环境取消对应注释
# 如果 Option A 不可用，请注释掉下面这行并使用 Option B/C
dt_sdf <- spark_read_parquet(sc, name = "dt", path = "hdfs:///data/adx/opt/")


# ── 字段标准化 + 确定性 train/holdout 划分 ─────────────────
# 用 hash(segment_key | request_id) 生成 [0,1) 均匀数，< 0.3 为 holdout
# 这样划分不依赖 Spark RNG 状态，且同一行永远落在同一集合
dt_sdf <- dt_sdf |>
  mutate(
    win              = (label == 1L),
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
    ),
    row_hash = sql(sprintf(
      "pmod(abs(hash(concat_ws('|', dsp_id, os_label, pkg_name, hour_group, request_id)) + %d), 1000000)",
      SEED_SALT
    )),
    is_holdout = row_hash / 1000000.0 < HOLDOUT_RATIO
  ) |>
  select(-row_hash) |>
  sdf_persist()

message(sprintf("  Spark 总记录数: %s", comma(sdf_nrow(dt_sdf))))


# ════════════════════════════════════════════════════════════
#  Step 1  数据验证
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
#  Step 2  输单原因分解
# ════════════════════════════════════════════════════════════
message("\n── Step 2: 输单原因分解 ──────────────────────────")

dt_sdf <- dt_sdf |>
  mutate(
    loss_type = case_when(
      win                                                    ~ NA_character_,
      is.na(dsp_bid) | is.na(ssp_bid) | is.na(fandian_ratio) ~ "C_数据缺失",
      effective_revenue < ssp_bid                            ~ "A_DSP出价不足",
      TRUE                                                   ~ "B_竞争超价"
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

# 流量段维度已实现/机会利润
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
                    labels = c("已实现利润", "类型B机会利润(上界)")) +
  labs(title = "Top 20 流量段：已实现利润 vs 类型B机会利润（上界）",
       subtitle = "注意：Type B 机会利润假设可回收，实为乐观上界",
       x = NULL, y = "利润", fill = NULL) +
  theme_adx()
save_plot(p_oppty, "01_actual_vs_opportunity_profit", h = 8)


# ════════════════════════════════════════════════════════════
#  Step 3  赢价利润分析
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
#  Step 4  ssp_bid 自然变动检验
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
#  R 侧曲线拟合工具函数
# ════════════════════════════════════════════════════════════

# Beta 收缩赢率
beta_shrink <- function(wins, n, p0, k = BETA_K) {
  (wins + p0 * k) / (n + k)
}

# isotonic 单调回归 + 细网格
fit_isotonic_curve <- function(ssp_pts, wr_pts, grid = FINE_GRID_N) {
  ord <- order(ssp_pts)
  x <- ssp_pts[ord]; y <- wr_pts[ord]
  iso <- isoreg(x, y)
  lo <- x[1]; hi <- x[length(x)]
  if (lo >= hi) return(data.table(ssp = x, win_rate = pmin(pmax(y, 0), 1)))
  grid_x <- seq(lo, hi, length.out = grid)
  grid_y <- approx(x, iso$yf, xout = grid_x, method = "constant",
                   f = 0, rule = 2)$y
  data.table(ssp = grid_x, win_rate = pmin(pmax(grid_y, 0), 1))
}

# logistic 参数曲线拟合 + 细网格（Step 5 方法对比用）
fit_logistic_curve <- function(ssp_bid_vec, win_vec, ssp_pts, wr_pts,
                               grid = FINE_GRID_N) {
  if (length(ssp_bid_vec) >= 30 &&
      sum(win_vec) >= 5 && sum(!win_vec) >= 5) {
    fit <- tryCatch(
      suppressWarnings(glm(win_vec ~ ssp_bid_vec, family = binomial())),
      error = function(e) NULL
    )
    if (!is.null(fit) && fit$converged &&
        !is.na(unname(coef(fit)[2])) && coef(fit)[2] < 0) {
      lo <- min(ssp_pts); hi <- max(ssp_pts)
      grid_x <- seq(lo, hi, length.out = grid)
      grid_y <- predict(fit, newdata = data.frame(ssp_bid_vec = grid_x),
                        type = "response")
      grid_y <- pmin(pmax(grid_y, 0), 1)
      return(list(curve = data.table(ssp = grid_x, win_rate = grid_y), ok = TRUE))
    }
  }
  list(curve = fit_isotonic_curve(ssp_pts, wr_pts, grid), ok = FALSE)
}

# 加权 logistic 拟合：用于 Spark 版 Step 5，输入为聚合后的 (ssp_mid, wins, n)
fit_logistic_curve_weighted <- function(ssp_pts, wins, n, grid = FINE_GRID_N) {
  if (length(ssp_pts) >= 3 && sum(wins) >= 5 && sum(n - wins) >= 5) {
    fit <- tryCatch(
      suppressWarnings(glm(cbind(wins, n - wins) ~ ssp_pts, family = binomial())),
      error = function(e) NULL
    )
    if (!is.null(fit) && fit$converged &&
        !is.na(unname(coef(fit)[2])) && coef(fit)[2] < 0) {
      lo <- min(ssp_pts); hi <- max(ssp_pts)
      grid_x <- seq(lo, hi, length.out = grid)
      grid_y <- predict(fit, newdata = data.frame(ssp_pts = grid_x),
                        type = "response")
      grid_y <- pmin(pmax(grid_y, 0), 1)
      return(list(curve = data.table(ssp = grid_x, win_rate = grid_y), ok = TRUE))
    }
  }
  list(curve = fit_isotonic_curve(ssp_pts, wins / n, grid), ok = FALSE)
}

# 在曲线上 argmax 期望利润
argmax_profit <- function(curve, eff_rev) {
  p <- curve$win_rate * (eff_rev - curve$ssp)
  i <- which.max(p)
  list(opt_ssp = curve$ssp[i], opt_wr = curve$win_rate[i], opt_profit = p[i])
}

# 跨 dsp_tier 单调约束
enforce_monotone <- function(d, tier_col = "dsp_bin", price_col = "opt_ssp") {
  if (nrow(d) == 0) return(d)
  setDT(d)
  setorderv(d, tier_col)
  d[, (price_col) := cummax(get(price_col))]
  d[]
}


# ════════════════════════════════════════════════════════════
#  辅助：Spark 分桶聚合（train 用）
# ════════════════════════════════════════════════════════════

aggregate_train_cells <- function(sdf) {
  sdf |>
    filter(!is.na(ssp_bid), ssp_bid > 0, !is.na(dsp_bid), dsp_bid > 0, !is.na(fandian_ratio)) |>
    group_by(across(all_of(SEG))) |>
    mutate(dsp_bin = ntile(dsp_bid, N_DSP_BINS)) |>
    ungroup() |>
    group_by(across(all_of(c(SEG, "dsp_bin")))) |>
    mutate(ssp_bin = ntile(ssp_bid, N_SSP_BINS)) |>
    ungroup() |>
    filter(!is.na(dsp_bin), !is.na(ssp_bin)) |>
    group_by(across(all_of(c(SEG, "dsp_bin", "ssp_bin")))) |>
    summarise(
      n       = n(),
      wins    = sum(as.integer(win)),
      ssp_mid = sql("percentile_approx(ssp_bid, 0.5)"),
      eff_rev = mean(if_else(win, effective_revenue, NA_real_))
    ) |>
    ungroup()
}

# 对收集到 R 的 cell 表做 Beta 收缩
add_beta_shrinkage <- function(cells) {
  setDT(cells)
  # 先验 p0 = 段内赢率
  seg_prior <- cells[, .(seg_n = sum(n), seg_wins = sum(wins)), by = SEG]
  seg_prior[, p0 := seg_wins / seg_n]
  cells <- merge(cells, seg_prior[, c(SEG, "p0"), with = FALSE], by = SEG)
  cells[, win_rate := beta_shrink(wins, n, p0, BETA_K)]
  cells
}


# ════════════════════════════════════════════════════════════
#  Step 5  2D 需求曲面可视化（Top 6 弹性段）
# ════════════════════════════════════════════════════════════
message("\n── Step 5: 2D 需求曲面可视化（双方法对比）────────")

top6_segs <- elastic_segs |>
  arrange(desc(n_total)) |>
  slice_head(n = 6)

top6_sdf <- sdf_copy_to(sc, top6_segs[SEG], name = "top6_segs", overwrite = TRUE)

train_sdf <- dt_sdf |> filter(!is_holdout) |> sdf_persist()

cells_top6_train <- train_sdf |>
  inner_join(top6_sdf, by = SEG) |>
  aggregate_train_cells() |>
  collect() |>
  add_beta_shrinkage() |>
  filter(n >= MIN_N_CELL, !is.na(eff_rev))

# 在 R 中拟合 isotonic / logistic 并画图
rows <- list()
if (nrow(cells_top6_train) > 0) {
  for (seg_key in split(cells_top6_train, by = SEG)) {
    seg_label <- paste0("DSP=", seg_key$dsp_id[1], " ", seg_key$os_label[1],
                        " [", seg_key$hour_group[1], "]")
    for (tb in sort(unique(seg_key$dsp_bin))) {
      cc <- seg_key[dsp_bin == tb][order(ssp_mid)]
      if (nrow(cc) < 3) next
      eff_rev <- mean(cc$eff_rev, na.rm = TRUE)
      tier_label <- paste0("tier-", tb)

      iso_c <- fit_isotonic_curve(cc$ssp_mid, cc$win_rate)
      iso_c[, exp_profit := win_rate * (eff_rev - ssp)]
      iso_opt <- argmax_profit(iso_c, eff_rev)
      iso_c[, `:=`(method = "isotonic", dsp_bin = tb, seg_label = seg_label,
                   dsp_tier = tier_label, eff_rev = eff_rev)]

      # Spark 版 Step 5 无法把整段原始行传到 R，故对聚合 cell 做加权 logistic
      #（用 wins/n 作为响应权重），仅用于与 isotonic 的方法对比可视化
      lg <- fit_logistic_curve_weighted(cc$ssp_mid, cc$wins, cc$n)
      lg$curve[, exp_profit := win_rate * (eff_rev - ssp)]
      lg_opt <- argmax_profit(lg$curve, eff_rev)
      lg_c <- lg$curve
      lg_c[, `:=`(method = if (lg$ok) "logistic" else "logistic(fallback→iso)",
                  dsp_bin = tb, seg_label = seg_label, dsp_tier = tier_label,
                  eff_rev = eff_rev)]

      cc[, `:=`(seg_label = seg_label, dsp_tier = tier_label, eff_rev = eff_rev)]

      rows[[length(rows) + 1]] <- list(
        cells = cc,
        iso   = iso_c,
        lg    = lg_c,
        opt_cmp = data.table(
          seg_label = seg_label, dsp_tier = tier_label, dsp_bin = tb,
          method = c("isotonic", if (lg$ok) "logistic" else "logistic(fallback)"),
          opt_ssp  = c(iso_opt$opt_ssp, lg_opt$opt_ssp),
          opt_wr   = c(iso_opt$opt_wr, lg_opt$opt_wr),
          opt_profit = c(iso_opt$opt_profit, lg_opt$opt_profit),
          eff_rev  = eff_rev
        )
      )
    }
  }
}

if (length(rows) > 0) {
  cells_dt   <- rbindlist(lapply(rows, `[[`, "cells"),   fill = TRUE)
  curves_iso <- rbindlist(lapply(rows, `[[`, "iso"),     fill = TRUE)
  curves_lg  <- rbindlist(lapply(rows, `[[`, "lg"),      fill = TRUE)
  opt_cmp    <- rbindlist(lapply(rows, `[[`, "opt_cmp"), fill = TRUE)

  p_surface <- ggplot(cells_dt,
                      aes(ssp_mid, win_rate, colour = dsp_tier, group = dsp_tier)) +
    geom_point(aes(size = n), alpha = 0.7) +
    geom_line(data = curves_iso, aes(ssp, win_rate, colour = dsp_tier),
              linetype = "solid", linewidth = 0.7) +
    facet_wrap(~seg_label, scales = "free") +
    scale_x_continuous(labels = comma) +
    scale_y_continuous(labels = percent_format(accuracy = 0.1)) +
    scale_size_continuous(range = c(1, 4)) +
    labs(title    = "2D 需求曲面（Beta 收缩 + isotonic 拟合）",
         subtitle = "点=收缩后格点，线=isotonic 单调曲线",
         x = "ssp_bid（桶中位数）", y = "赢价率",
         colour = "DSP bid 层", size = "train 样本量") +
    theme_adx() +
    theme(legend.position = "right", legend.text = element_text(size = 7))
  save_plot(p_surface, "03_2d_demand_surface", w = 15, h = 9)

  opt_pts <- curves_iso[exp_profit > 0,
                        .SD[which.max(exp_profit)],
                        by = .(seg_label, dsp_tier, dsp_bin)]

  p_profit_surface <- ggplot(curves_iso[exp_profit > 0],
                             aes(ssp, exp_profit, colour = dsp_tier, group = dsp_tier)) +
    geom_line(linewidth = 0.8) +
    geom_point(data = opt_pts, shape = 18, size = 5, colour = "black") +
    facet_wrap(~seg_label, scales = "free") +
    scale_x_continuous(labels = comma) +
    scale_y_continuous(labels = comma) +
    labs(title    = "期望利润曲线（按 dsp_bid 层，isotonic 拟合）",
         subtitle = "黑色菱形 = 拟合曲线上各层最优 ssp_bid",
         x = "ssp_bid", y = "期望利润/次",
         colour = "DSP bid 层") +
    theme_adx() +
    theme(legend.position = "right", legend.text = element_text(size = 7))
  save_plot(p_profit_surface, "04_2d_profit_curve", w = 15, h = 9)

  opt_cmp[, label_text := sprintf("%.0f", opt_ssp)]
  p_cmp <- ggplot(opt_cmp, aes(x = dsp_tier, y = opt_ssp, fill = method)) +
    geom_col(position = position_dodge(width = 0.7), width = 0.6) +
    geom_text(aes(label = label_text), position = position_dodge(width = 0.7),
              vjust = -0.3, size = 3) +
    facet_wrap(~seg_label, scales = "free_y") +
    scale_y_continuous(labels = comma) +
    scale_fill_manual(values = c("isotonic" = "#4285f4",
                                 "logistic" = "#ea4335",
                                 "logistic(fallback→iso)" = "#fbbc04")) +
    labs(title    = "寻优方法对比：isotonic vs logistic 最优 ssp_bid",
         subtitle = "两种方法接近 = 推荐稳健；差异大 = 该 tier 曲线噪声大需谨慎",
         x = "dsp_bid 分位桶", y = "推荐最优 ssp_bid", fill = "拟合方法") +
    theme_adx() +
    theme(legend.position = "bottom",
          axis.text.x = element_text(angle = 30, hjust = 1))
  save_plot(p_cmp, "05b_method_comparison", w = 14, h = 8)
}


# ════════════════════════════════════════════════════════════
#  Step 6  全量查找表构建（train 聚合 → R 拟合 → holdout CI）
# ════════════════════════════════════════════════════════════
message("\n── Step 6: 构建 (流量段 × dsp_tier) 查找表（holdout 评估）──")

elastic_sdf <- sdf_copy_to(sc, elastic_segs[SEG],
                            name = "elastic_segs", overwrite = TRUE)

# 只保留弹性段
train_elastic <- train_sdf |>
  inner_join(elastic_sdf, by = SEG) |>
  sdf_persist()

holdout_elastic <- dt_sdf |>
  filter(is_holdout) |>
  inner_join(elastic_sdf, by = SEG) |>
  sdf_persist()

# ── 6.1 Spark 聚合 train cells ─────────────────────────────
train_cells <- train_elastic |>
  aggregate_train_cells() |>
  collect() |>
  add_beta_shrinkage() |>
  filter(n >= MIN_N_CELL, !is.na(eff_rev))

message(sprintf("  收集到 R 的 train cells: %d", nrow(train_cells)))

# ── 6.2 R 中拟合 isotonic → argmax → 单调约束 ─────────────
train_cells <- train_cells[order(dsp_id, os_label, pkg_name, hour_group, dsp_bin, ssp_mid)]

seg_list <- split(train_cells, by = SEG)
policy_list <- list()

for (seg_name in names(seg_list)) {
  seg_dt <- seg_list[[seg_name]]
  if (nrow(seg_dt) == 0) next

  tier_opt <- list()
  for (tb in sort(unique(seg_dt$dsp_bin))) {
    cc <- seg_dt[dsp_bin == tb][order(ssp_mid)]
    if (nrow(cc) < 3) next
    eff_rev <- mean(cc$eff_rev, na.rm = TRUE)
    curve_i <- fit_isotonic_curve(cc$ssp_mid, cc$win_rate)
    opt <- argmax_profit(curve_i, eff_rev)
    tier_opt[[as.character(tb)]] <- data.table(
      dsp_bin = tb, eff_rev = eff_rev,
      opt_ssp = opt$opt_ssp, opt_wr = opt$opt_wr,
      train_n = sum(cc$n)
    )
  }
  if (length(tier_opt) == 0) next

  policy <- rbindlist(tier_opt)
  policy <- enforce_monotone(policy, "dsp_bin", "opt_ssp")
  policy[, c(SEG) := seg_dt[1, ..SEG]]
  policy_list[[length(policy_list) + 1]] <- policy
}

if (length(policy_list) == 0) {
  stop("没有生成任何推荐策略，请检查 MIN_N_CELL / N_SSP_BINS 设置。")
}

recommendations <- rbindlist(policy_list, fill = TRUE)
recommendations[, wr_at_opt := opt_wr]
setcolorder(recommendations, c(SEG, "dsp_bin", "opt_ssp", "opt_wr", "wr_at_opt",
                                "eff_rev", "train_n"))

message(sprintf("  R 中拟合得到推荐条目: %d", nrow(recommendations)))

# ── 6.3 把推荐表广播回 Spark，做 holdout 行级评估 ─────────
rec_sdf <- sdf_copy_to(sc, as.data.frame(recommendations),
                       name = "recommendations", overwrite = TRUE)

holdout_eval <- holdout_elastic |>
  inner_join(rec_sdf, by = c(SEG, "dsp_bin")) |>
  mutate(
    cur_profit       = if_else(win, effective_revenue - ssp_bid, 0.0),
    proxy_opt_profit = wr_at_opt * (effective_revenue - opt_ssp),
    uplift_i         = proxy_opt_profit - cur_profit,
    ssp_dist         = abs(ssp_bid - opt_ssp)
  )

# 局部 effective_revenue：holdout 中 ssp_bid 最接近 opt_ssp 的桶
local_stats <- holdout_eval |>
  group_by(across(all_of(c(SEG, "dsp_bin")))) |>
  mutate(min_dist = min(ssp_dist)) |>
  ungroup() |>
  filter(ssp_dist == min_dist) |>
  group_by(across(all_of(c(SEG, "dsp_bin")))) |>
  summarise(
    local_n       = n(),
    local_ssp_mid = sql("percentile_approx(ssp_bid, 0.5)"),
    eff_rev       = mean(effective_revenue)
  ) |>
  ungroup()

# 行级 uplift 汇总：mean、sd、se、z
holdout_summary <- holdout_eval |>
  group_by(across(all_of(c(SEG, "dsp_bin")))) |>
  summarise(
    n_holdout      = n(),
    cur_profit_req = mean(cur_profit),
    opt_profit_req = mean(proxy_opt_profit),
    uplift_req     = mean(uplift_i),
    se_uplift      = sd(uplift_i) / sqrt(n()),
    cur_wr         = mean(as.double(win)),
    cur_ssp_mid    = sql("percentile_approx(CASE WHEN win THEN ssp_bid END, 0.5)"),
    dsp_lo         = min(dsp_bid),
    dsp_hi         = max(dsp_bid)
  ) |>
  ungroup()

# 合并 holdout 统计与推荐参数
lookup_sdf <- holdout_summary |>
  inner_join(local_stats, by = c(SEG, "dsp_bin")) |>
  inner_join(rec_sdf, by = c(SEG, "dsp_bin")) |>
  mutate(
    z_val        = if_else(se_uplift > 0, uplift_req / se_uplift, 0),
    uplift_total = uplift_req * n_holdout
  ) |>
  filter(uplift_total > 0) |>
  arrange(desc(uplift_total)) |>
  sdf_persist()

message(sprintf("  查找表条目数: %d  (流量段 × dsp_tier)", sdf_nrow(lookup_sdf)))


# ════════════════════════════════════════════════════════════
#  Step 7  推荐输出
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
    当前ssp_bid       = round(cur_ssp_mid, 1),
    最优ssp_bid       = round(opt_ssp, 1),
    n_train           = train_n,
    n_holdout         = n_holdout,
    局部ssp_mid       = round(local_ssp_mid, 1),
    局部样本量        = local_n,
    局部eff_rev       = round(eff_rev, 1),
    当前赢价率        = round(cur_wr, 4),
    最优期望赢价率    = round(wr_at_opt, 4),
    当前实现利润_req  = round(cur_profit_req, 2),
    最优实现利润_req  = round(opt_profit_req, 2),
    holdout提升_req   = round(uplift_req, 2),
    holdout提升_总量  = round(uplift_total, 0),
    提升se            = round(se_uplift, 2),
    提升z值           = round(z_val, 2)
  )

# 写入 HDFS Parquet
spark_write_parquet(
  recommend_sdf,
  path = "hdfs:///data/adx/opt/lookup_table_v5/",
  mode = "overwrite"
)
message("  全量查找表已写入 HDFS Parquet: hdfs:///data/adx/opt/lookup_table_v5/")

# 收集到本地做后续诊断图 / CSV / Excel
lookup_local <- recommend_sdf |>
  collect() |>
  mutate(
    当前赢价率     = scales::percent(当前赢价率, accuracy = 0.1),
    最优期望赢价率 = scales::percent(最优期望赢价率, accuracy = 0.1)
  )

# 可靠性等级
lookup_local <- lookup_local |>
  mutate(
    可靠性等级 = case_when(
      提升z值 >= 2 ~ "可靠",
      提升z值 >= 1 ~ "谨慎",
      TRUE         ~ "不可信"
    )
  ) |>
  arrange(desc(holdout提升_总量))

message("  推荐查找表 Top 30：")
print(head(lookup_local, 30))

fwrite(lookup_local, file.path(OUTPUT_DIR, "lookup_table_v5.csv"))
write.xlsx(lookup_local, file = file.path(OUTPUT_DIR, "recommend.xlsx"))

# 气泡图：Top 100
bubble_data <- lookup_local |>
  slice_head(n = 100)

p_bubble <- ggplot(
  bubble_data,
  aes(x = holdout提升_req, y = holdout提升_总量,
      size = n_holdout, colour = 可靠性等级)
) +
  geom_point(alpha = 0.7) +
  geom_hline(yintercept = median(bubble_data$holdout提升_总量, na.rm = TRUE),
             linetype = "dashed", colour = "grey60") +
  geom_vline(xintercept = 0, colour = "grey80") +
  scale_x_continuous(labels = comma) +
  scale_y_continuous(labels = comma) +
  scale_size_continuous(range = c(2, 10), labels = comma) +
  scale_colour_manual(values = c("可靠" = "#34a853", "谨慎" = "#fbbc04",
                                 "不可信" = "#ea4335")) +
  labs(title    = "v5 Spark 调价推荐气泡图（holdout 实测提升）",
       subtitle = "绿色=可靠(z>2)、黄色=谨慎、红色=不可信；右上绿色 = 优先放量",
       x = "holdout 利润提升/次", y = "holdout 利润提升总量",
       size = "holdout 样本量", colour = "可靠性") +
  theme_adx()
save_plot(p_bubble, "05_v5_recommend_bubble", w = 11, h = 7)


# ════════════════════════════════════════════════════════════
#  Step 8  可靠性诊断报告
# ════════════════════════════════════════════════════════════
message("\n── Step 8: 可靠性诊断 ────────────────────────────")

# 本地诊断表
diag_dt <- lookup_local |>
  mutate(
    seg = paste(dsp_id, os_label, substr(pkg_name, 1, 16), hour_group, sep = "|"),
    调价幅度 = round(最优ssp_bid - 当前ssp_bid, 1),
    调价比   = round(最优ssp_bid / pmax(当前ssp_bid, 1), 2)
  ) |>
  select(seg, dsp_tier, n_train, n_holdout, 调价幅度, 调价比,
         holdout提升_req, 提升z值, 可靠性等级)

fwrite(diag_dt, file.path(OUTPUT_DIR, "diagnostics.csv"))

p_diag <- ggplot(lookup_local,
                 aes(x = 提升z值, y = holdout提升_总量, size = n_holdout)) +
  geom_point(aes(colour = 可靠性等级), alpha = 0.7) +
  geom_vline(xintercept = c(1, 2), linetype = "dashed",
             colour = c("grey70", "#ea4335")) +
  scale_x_continuous(breaks = seq(-2, 10, by = 1)) +
  scale_y_continuous(labels = comma) +
  scale_size_continuous(range = c(1, 8), labels = comma) +
  scale_colour_manual(values = c("可靠" = "#34a853", "谨慎" = "#fbbc04",
                                 "不可信" = "#ea4335")) +
  annotate("text", x = 2.3, y = max(lookup_local$holdout提升_总量, na.rm = TRUE) * 0.9,
           label = "z=2 可靠线", colour = "#ea4335", hjust = 0, size = 3.5) +
  labs(title    = "可靠性诊断：holdout 提升量 vs 统计显著性",
       subtitle = "建议仅对 z>2（绿色）条目放量；z<1（红色）多为小样本噪声",
       x = "提升 z 值", y = "holdout 利润提升总量",
       size = "holdout 样本量", colour = "可靠性") +
  theme_adx()
save_plot(p_diag, "06_diagnostics", w = 11, h = 7)

rel_summary <- lookup_local |>
  group_by(可靠性等级) |>
  summarise(
    条目数 = n(),
    平均holdout样本量 = round(mean(n_holdout)),
    总提升量 = round(sum(holdout提升_总量))
  ) |>
  arrange(desc(可靠性等级))
print(rel_summary)

total_uplift_reliable <- lookup_local |>
  filter(可靠性等级 == "可靠") |>
  pull(holdout提升_总量) |>
  sum(na.rm = TRUE)

total_uplift_all <- lookup_local |>
  pull(holdout提升_总量) |>
  sum(na.rm = TRUE)

message(sprintf("\n  预期总利润增量（仅可靠条目 z>2）: %s", comma(round(total_uplift_reliable))))
message(sprintf("  预期总利润增量（全部条目，含不可信）: %s", comma(round(total_uplift_all))))
message(sprintf("  其中 %.0f%% 的提升量来自 z>2 的可靠条目 —— 建议仅对这部分放量。",
                100 * total_uplift_reliable / pmax(total_uplift_all, 1)))
message("\n✅ v5 Spark 优化分析完毕 → ", OUTPUT_DIR)

spark_disconnect(sc)
