# ============================================================
#  ADX ssp_bid 优化  v3
#
#  核心改进（相较 v2）：
#    v2 对每个流量段推荐一个固定最优 ssp_bid，忽略了同段内
#    dsp_bid 差异巨大的问题——高价请求和低价请求用同一个
#    ssp_bid 会在低价请求上亏损。
#
#    v3 利用 dsp_bid（出价时已知，DSP 已报价）作为条件变量，
#    对每个 (流量段 × dsp_bid 分位桶) 独立寻优：
#
#      argmax_S  P(win | S, dsp_tier) × (avg_effective_revenue − S)
#
#    输出查找表：(流量段, dsp_bid 区间) → 推荐最优 ssp_bid
#
#  数据结构：
#    label = 1  → 赢价，ADX 净收入 = dsp_bid * (1 - fandian_ratio) - ssp_bid
#    label = 0  → 未赢，ssp_bid / dsp_bid / fandian_ratio 仍有记录
#
#  流量段维度：
#    SEG = c("dsp_id", "os_label", "pkg_name", "hour_group")
#
#  分析路径：
#    Step 1  数据验证
#    Step 2  输单原因分解
#    Step 3  赢价利润分析
#    Step 4  ssp_bid 变动检验（流量段筛选）
#    Step 5  2D 需求曲面可视化  P(win | ssp_bid, dsp_tier)
#    Step 6  全量查找表构建     argmax per (流量段 × dsp_tier)
#    Step 7  推荐输出与利润提升估算
# ============================================================

library(data.table)
library(ggplot2)
library(scales)
library(forcats)
library(parallel)
library(openxlsx)

OUTPUT_DIR <- "output_all/optimization_v3"
dir.create(OUTPUT_DIR, showWarnings = FALSE, recursive = TRUE)

dt <- fread("dt_0620.csv", sep = "|") 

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

# ── 超参数 ─────────────────────────────────────────────────
N_DSP_BINS <- 5    # dsp_bid 分位桶数（外层）
N_SSP_BINS <- 10    # ssp_bid 子桶数（内层，每个 dsp_tier 内）
MIN_N_CELL <- 30   # 每格最小样本数
MIN_SEG_N  <- 1000 # 流量段最小样本数（2D 需比 v2 更多数据）


# ── 字段标准化 ───────────────────────────────────────────────
setDT(dt)

dt[, win := (label == 1L)]

# 有效 DSP 净收入（扣除返点）
dt[, effective_revenue := dsp_bid * (1 - fandian_ratio)]

if (!("os_label" %in% names(dt)))
  dt[, os_label := fcase(
    os == 1L, "Android",
    os == 2L, "iOS",
    default  = "Other"
  )]

dt[, hour_group := fcase(
  data_hour %between% c(0,  6),  "夜间(0-6)",
  data_hour %between% c(7,  12), "上午(7-12)",
  data_hour %between% c(13, 18), "下午(13-18)",
  default                        = "晚间(19-23)"
)]

SEG <- c("dsp_id", "os_label", "pkg_name", "hour_group")


# ════════════════════════════════════════════════════════════
#  Step 1  数据验证
# ════════════════════════════════════════════════════════════
message("\n── Step 1: 数据验证 ──────────────────────────────")

win_check <- dt[win == TRUE & !is.na(dsp_bid) & !is.na(dsp_bid_price),
                .(match_rate = mean(abs(dsp_bid - dsp_bid_price) < 1, na.rm = TRUE), n = .N)]
message(sprintf("  dsp_bid ≈ dsp_bid_price 一致率: %.2f%%  (n=%s)",
                win_check$match_rate * 100, scales::comma(win_check$n)))

ssp_check <- dt[win == TRUE & !is.na(ssp_bid) & !is.na(ssp_final_price),
                .(match_rate = mean(abs(ssp_bid - ssp_final_price) < 1, na.rm = TRUE), n = .N)]
message(sprintf("  ssp_bid ≈ ssp_final_price 一致率: %.2f%%  (n=%s)",
                ssp_check$match_rate * 100, scales::comma(ssp_check$n)))

message(sprintf("  整体赢价率: %.2f%%", mean(dt$win) * 100))


# ════════════════════════════════════════════════════════════
#  Step 2  输单原因分解
# ════════════════════════════════════════════════════════════
message("\n── Step 2: 输单原因分解 ──────────────────────────")

dt[win == FALSE, loss_type := fcase(
  is.na(dsp_bid) | is.na(ssp_bid) | is.na(fandian_ratio), "C_数据缺失",
  effective_revenue < ssp_bid,                         "A_DSP出价不足",
  effective_revenue >= ssp_bid,                        "B_竞争超价"
)]

loss_summary <- dt[win == FALSE, .(count = .N, pct = .N / sum(!dt$win)),
                   by = loss_type][order(-count)]
loss_summary[, pct := scales::percent(pct, accuracy = 0.1)]
print(loss_summary)

dt[, is_type_b := (win == FALSE & !is.na(dsp_bid) & !is.na(ssp_bid) & !is.na(fandian_ratio) &
                     effective_revenue >= ssp_bid)]
dt[is_type_b == TRUE, opportunity_profit := effective_revenue - ssp_bid]

type_b_seg <- dt[is_type_b == TRUE, .(
  b_count            = .N,
  total_oppty_profit = sum(opportunity_profit, na.rm = TRUE)
), by = SEG]

win_seg <- dt[win == TRUE & !is.na(dsp_bid) & !is.na(ssp_bid) & !is.na(fandian_ratio), .(
  win_count     = .N,
  actual_profit = sum(effective_revenue - ssp_bid, na.rm = TRUE)
), by = SEG]

seg_combined <- merge(win_seg, type_b_seg, by = SEG, all = TRUE)
seg_combined[is.na(actual_profit),      actual_profit      := 0]
seg_combined[is.na(total_oppty_profit), total_oppty_profit := 0]
seg_combined[, oppty_ratio := total_oppty_profit / pmax(actual_profit, 1)]
setorder(seg_combined, -total_oppty_profit)

top20 <- seg_combined[!is.na(pkg_name)][1:min(20, .N)]
top20_long <- melt(
  top20[, .(seg = paste(dsp_id, os_label, substr(pkg_name, 1, 18), hour_group, sep = "|"),
            actual_profit, total_oppty_profit)],
  id.vars = "seg", variable.name = "type", value.name = "profit"
)
p_oppty <- ggplot(top20_long,
                  aes(x = fct_reorder(seg, profit, .fun = sum), y = profit, fill = type)) +
  geom_col(position = "stack") +
  coord_flip() +
  scale_y_continuous(labels = scales::comma) +
  scale_fill_manual(values = c("actual_profit" = "#4285f4",
                               "total_oppty_profit" = "#fbbc04"),
                    labels = c("已实现利润", "类型B机会利润")) +
  labs(title = "Top 20 流量段：已实现利润 vs 类型B机会利润",
       x = NULL, y = "利润", fill = NULL) +
  theme_adx()
save_plot(p_oppty, "01_actual_vs_opportunity_profit", h = 8)


# ════════════════════════════════════════════════════════════
#  Step 3  赢价利润分析
# ════════════════════════════════════════════════════════════
message("\n── Step 3: 赢价利润分析 ──────────────────────────")

win_dt <- dt[win == TRUE & !is.na(dsp_bid) & !is.na(ssp_bid) & !is.na(fandian_ratio) &
               dsp_bid > 0 & ssp_bid > 0]
win_dt[, adx_profit := effective_revenue - ssp_bid]
win_dt[, take_rate  := adx_profit / effective_revenue]

message(sprintf("  赢价记录: %s 条", scales::comma(nrow(win_dt))))
message(sprintf("  平均 ADX 利润/次: %.2f", mean(win_dt$adx_profit)))
message(sprintf("  平均抽成率: %.2f%%", mean(win_dt$take_rate) * 100))

p_profit_dist <- ggplot(win_dt[adx_profit <= quantile(adx_profit, 0.99)],
                        aes(adx_profit)) +
  geom_histogram(aes(y = after_stat(density)), bins = 80,
                 fill = "#4285f4", alpha = 0.7) +
  geom_density(colour = "#1a73e8", linewidth = 0.9) +
  geom_vline(xintercept = median(win_dt$adx_profit),
             linetype = "dashed", colour = "#ea4335") +
  scale_x_continuous(labels = scales::comma) +
  labs(title    = "赢价单次 ADX 利润分布（effective_revenue − ssp_bid）",
       subtitle = paste0("中位数: ", round(median(win_dt$adx_profit))),
       x = "ADX 利润", y = "Density") +
  theme_adx()
save_plot(p_profit_dist, "02_win_profit_distribution")


# ════════════════════════════════════════════════════════════
#  Step 4  ssp_bid 自然变动检验
# ════════════════════════════════════════════════════════════
message("\n── Step 4: ssp_bid 自然变动检验 ──────────────────")

ssp_variation <- dt[!is.na(ssp_bid) & ssp_bid > 0, .(
  n_total  = .N,
  win_rate = mean(win),
  ssp_cv   = sd(ssp_bid) / mean(ssp_bid),
  p90_p10  = quantile(ssp_bid, 0.90) / quantile(ssp_bid, 0.10)
), by = SEG][n_total >= MIN_SEG_N][order(-ssp_cv)]

elastic_segs <- ssp_variation[ssp_cv > 0.15 & p90_p10 > 1.5]
message(sprintf("  总流量段: %d，变动充分（CV>0.15）: %d",
                nrow(ssp_variation), nrow(elastic_segs)))


# ════════════════════════════════════════════════════════════
#  Step 5  2D 需求曲面可视化
#
#  对 top 流量段，以 dsp_bid 分位桶为颜色分组，
#  展示每层内 P(win | ssp_bid) 及期望利润曲线，
#  直观验证：不同 dsp_bid 层的最优 ssp_bid 确实不同。
# ════════════════════════════════════════════════════════════
message("\n── Step 5: 2D 需求曲面可视化 ─────────────────────")

setkeyv(dt, SEG)
n_cores <- max(1L, detectCores() - 1L)
message(sprintf("  使用核心数: %d", n_cores))

top_elastic <- elastic_segs[order(-n_total)][1:min(6, .N)]

demand_surfaces <- mclapply(seq_len(nrow(top_elastic)), function(i) {
  setDTthreads(1)
  seg_i <- top_elastic[i]

  d <- dt[.(seg_i$dsp_id, seg_i$os_label, seg_i$pkg_name, seg_i$hour_group)
         ][!is.na(ssp_bid) & ssp_bid > 0 & !is.na(dsp_bid) & dsp_bid > 0 & !is.na(fandian_ratio)]
  if (nrow(d) < MIN_SEG_N) return(NULL)

  # Bin dsp_bid into quantile tiers (outer dimension)
  dsp_brks <- unique(quantile(d$dsp_bid, probs = seq(0, 1, 1 / N_DSP_BINS), na.rm = TRUE))
  if (length(dsp_brks) < 2) return(NULL)
  d[, dsp_bin := cut(dsp_bid, breaks = dsp_brks, include.lowest = TRUE, labels = FALSE)]
  d[, dsp_bin_mid := as.numeric(median(dsp_bid)), by = dsp_bin]

  # Within each dsp_bin, bin ssp_bid (inner dimension)
  d[, ssp_bin := {
    brks <- unique(quantile(ssp_bid, probs = seq(0, 1, 1 / N_SSP_BINS), na.rm = TRUE))
    if (length(brks) < 2) NA_integer_
    else as.integer(cut(ssp_bid, breaks = brks, include.lowest = TRUE, labels = FALSE))
  }, by = dsp_bin]
  d[, ssp_bin_mid := as.numeric(median(ssp_bid)), by = .(dsp_bin, ssp_bin)]

  # Cell-level aggregation
  cells <- d[!is.na(dsp_bin) & !is.na(ssp_bin), .(
    n           = .N,
    win_rate    = mean(win),
    dsp_mid     = first(dsp_bin_mid),
    ssp_mid     = first(ssp_bin_mid),
    bin_dsp_avg = mean(effective_revenue[win == TRUE], na.rm = TRUE)
  ), by = .(dsp_bin, ssp_bin)][n >= MIN_N_CELL & !is.na(bin_dsp_avg)]

  if (nrow(cells) < N_DSP_BINS) return(NULL)

  cells[, `:=`(
    exp_profit = win_rate * (bin_dsp_avg - ssp_mid),
    seg_label  = paste0("DSP=", seg_i$dsp_id, " ", seg_i$os_label,
                        " [", seg_i$hour_group, "]"),
    dsp_tier   = paste0("tier-", dsp_bin, " (dsp≈", round(dsp_mid), ")")
  )]
  cells
}, mc.cores = n_cores)

surface_dt <- rbindlist(demand_surfaces, fill = TRUE)

if (nrow(surface_dt) > 0) {
  # Plot 1: win rate curves by dsp_tier — one line per tier per segment
  p_surface <- ggplot(surface_dt,
                      aes(ssp_mid, win_rate, colour = dsp_tier, group = dsp_tier)) +
    geom_line(linewidth = 0.8) +
    geom_point(aes(size = n), alpha = 0.7) +
    facet_wrap(~seg_label, scales = "free") +
    scale_x_continuous(labels = scales::comma) +
    scale_y_continuous(labels = scales::percent) +
    scale_size_continuous(range = c(1, 4)) +
    labs(title    = "2D 需求曲面：P(win | ssp_bid, dsp_tier)",
         subtitle = "每条线 = 一个 dsp_bid 分位桶；高 dsp 层在高 ssp_bid 下仍有较高赢价率",
         x = "ssp_bid（桶中位数）", y = "赢价率",
         colour = "DSP bid 层", size = "请求量") +
    theme_adx() +
    theme(legend.position = "right", legend.text = element_text(size = 7))
  save_plot(p_surface, "03_2d_demand_surface", w = 15, h = 9)

  # Plot 2: expected profit curves — different optimal ssp_bid per tier is the key message
  opt_points <- surface_dt[exp_profit > 0,
                            .SD[which.max(exp_profit)],
                            by = .(seg_label, dsp_bin)]

  p_profit_surface <- ggplot(surface_dt[exp_profit > 0],
                             aes(ssp_mid, exp_profit, colour = dsp_tier, group = dsp_tier)) +
    geom_line(linewidth = 0.8) +
    geom_point(aes(size = n), alpha = 0.7) +
    geom_point(data = opt_points, shape = 18, size = 5, colour = "black") +
    facet_wrap(~seg_label, scales = "free") +
    scale_x_continuous(labels = scales::comma) +
    scale_y_continuous(labels = scales::comma) +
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
#  Step 6  全量查找表构建
#
#  对所有变动充分的流量段，逐段构建 2D 需求曲面，
#  per (流量段 × dsp_tier) 找最优 ssp_bid，
#  与当前策略（历史观测均值）对比，计算利润提升。
# ════════════════════════════════════════════════════════════
message("\n── Step 6: 构建 (流量段 × dsp_tier) 查找表 ──────")

all_surfaces <- mclapply(seq_len(nrow(elastic_segs)), function(i) {
  setDTthreads(1)
  seg_i <- elastic_segs[i]

  d <- dt[.(seg_i$dsp_id, seg_i$os_label, seg_i$pkg_name, seg_i$hour_group)
         ][!is.na(ssp_bid) & ssp_bid > 0 & !is.na(dsp_bid) & dsp_bid > 0 & !is.na(fandian_ratio)]
  if (nrow(d) < MIN_SEG_N) return(NULL)

  # Outer bins: dsp_bid tiers
  dsp_brks <- unique(quantile(d$dsp_bid, probs = seq(0, 1, 1 / N_DSP_BINS), na.rm = TRUE))
  if (length(dsp_brks) < 2) return(NULL)
  d[, dsp_bin := cut(dsp_bid, breaks = dsp_brks, include.lowest = TRUE, labels = FALSE)]
  d[, dsp_bin_mid := as.numeric(median(dsp_bid)), by = dsp_bin]

  # Inner bins: ssp_bid per dsp_tier
  d[, ssp_bin := {
    brks <- unique(quantile(ssp_bid, probs = seq(0, 1, 1 / N_SSP_BINS), na.rm = TRUE))
    if (length(brks) < 2) NA_integer_
    else as.integer(cut(ssp_bid, breaks = brks, include.lowest = TRUE, labels = FALSE))
  }, by = dsp_bin]
  d[, ssp_bin_mid := as.numeric(median(ssp_bid)), by = .(dsp_bin, ssp_bin)]

  # Cell-level demand estimates
  cells <- d[!is.na(dsp_bin) & !is.na(ssp_bin), .(
    n           = .N,
    win_rate    = mean(win),
    dsp_mid     = first(dsp_bin_mid),
    ssp_mid     = first(ssp_bin_mid),
    bin_dsp_avg = mean(effective_revenue[win == TRUE], na.rm = TRUE)
  ), by = .(dsp_bin, ssp_bin)][n >= MIN_N_CELL & !is.na(bin_dsp_avg)]

  cells[, exp_profit := win_rate * (bin_dsp_avg - ssp_mid)]

  # Optimal ssp_bin per dsp_tier
  opt_policy <- cells[exp_profit > 0, .SD[which.max(exp_profit)], by = dsp_bin]
  if (nrow(opt_policy) == 0) return(NULL)

  # Current policy: observed per-request profit per dsp_tier
  # cur_avg_profit = mean profit per request (losses count as 0)
  cur_stats <- d[, .(
    n_total        = .N,
    dsp_lo         = min(dsp_bid,  na.rm = TRUE),
    dsp_hi         = max(dsp_bid,  na.rm = TRUE),
    cur_win_rate   = mean(win),
    cur_ssp_mid    = as.numeric(median(ssp_bid[win == TRUE], na.rm = TRUE)),
    cur_avg_profit = mean((effective_revenue - ssp_bid) * as.integer(win), na.rm = TRUE)
  ), by = dsp_bin]

  result <- merge(opt_policy, cur_stats, by = "dsp_bin")
  result[, `:=`(
    dsp_id     = seg_i$dsp_id,
    os_label   = seg_i$os_label,
    pkg_name   = seg_i$pkg_name,
    hour_group = seg_i$hour_group,
    profit_uplift_per_req = exp_profit - cur_avg_profit,
    total_profit_uplift   = (exp_profit - cur_avg_profit) * n_total
  )]

  result[total_profit_uplift > 0]
}, mc.cores = n_cores)

lookup_dt <- rbindlist(all_surfaces, fill = TRUE)
setorder(lookup_dt, -total_profit_uplift)
message(sprintf("  查找表条目数: %d  (流量段 × dsp_tier)", nrow(lookup_dt)))


# ════════════════════════════════════════════════════════════
#  Step 7  推荐输出
# ════════════════════════════════════════════════════════════
message("\n── Step 7: 推荐输出 ──────────────────────────────")

recommend <- lookup_dt[, .(
  dsp_id,
  os_label,
  pkg_name,
  hour_group,
  dsp_tier          = dsp_bin,
  dsp_bid_范围      = paste0("[", round(dsp_lo), ", ", round(dsp_hi), "]"),
  dsp_bid_中位数    = round(dsp_mid, 1),
  总请求量          = scales::comma(n_total),
  当前ssp_bid       = round(cur_ssp_mid, 1),
  最优ssp_bid       = round(ssp_mid, 1),
  当前赢价率        = scales::percent(cur_win_rate, accuracy = 0.1),
  最优期望赢价率    = scales::percent(win_rate,     accuracy = 0.1),
  利润提升_per_req  = round(profit_uplift_per_req, 2),
  利润提升_总量     = round(total_profit_uplift,   0)
)]

message("  推荐查找表 Top 30：")
print(head(recommend, 30))
fwrite(recommend, file.path(OUTPUT_DIR, "lookup_table_v3.csv"))

# Bubble chart: each point is one (segment × dsp_tier) combination
p_bubble <- ggplot(
  lookup_dt[1:min(100, .N)],
  aes(x = profit_uplift_per_req,
      y = total_profit_uplift,
      size = n_total,
      colour = os_label)
) +
  geom_point(alpha = 0.65) +
  geom_hline(yintercept = median(lookup_dt$total_profit_uplift, na.rm = TRUE),
             linetype = "dashed", colour = "grey60") +
  geom_vline(xintercept = 0, linetype = "solid", colour = "grey80") +
  scale_x_continuous(labels = scales::comma) +
  scale_y_continuous(labels = scales::comma) +
  scale_size_continuous(range = c(2, 10), labels = scales::comma) +
  labs(title    = "v3 调价推荐气泡图",
       subtitle = "每个点 = 一个 (流量段 × dsp_tier)；右上角 = 高优先级",
       x = "利润提升/次", y = "利润提升总量",
       size = "请求量", colour = "OS") +
  theme_adx()
save_plot(p_bubble, "05_v3_recommend_bubble", w = 11, h = 7)

message(sprintf("\n  预期总利润增量（所有可优化条目）: %s",
                scales::comma(round(sum(lookup_dt$total_profit_uplift, na.rm = TRUE)))))
message("\n✅ v3 优化分析完毕 → ", OUTPUT_DIR)

write.xlsx(recommend, file = file.path(OUTPUT_DIR, "recommend.xlsx"))
