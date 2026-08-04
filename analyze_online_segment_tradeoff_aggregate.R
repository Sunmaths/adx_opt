# ============================================================
#  Scheme 4d segment-level trade-off 聚合（本地离线部分）
#
#  输入：analyze_online_segment_tradeoff.R 在集群上产出的
#        segment_level_YYYYMMDD.csv（已包含 control/treatment/fallback）
#  输出：聚合后的 segment_tradeoff.csv、汇总表、象限分布、可视化
# ============================================================

library(data.table)
library(ggplot2)
library(scales)

args <- commandArgs(trailingOnly = TRUE)
DSP_ID <- if (length(args) >= 1) args[1] else "616"

INPUT_DIR <- file.path("output_all/online_effect", paste0("segment_tradeoff_20260728_20260731_20260801_dsp", DSP_ID))
OUTPUT_DIR <- INPUT_DIR
dir.create(OUTPUT_DIR, showWarnings = FALSE, recursive = TRUE)

seg_cols <- c("dsp_id", "os_label", "pkg_name", "hour_group", "fandian_ratio", "dsp_lo", "dsp_hi")

# ── 读取逐天 segment-level 数据 ──────────────────────────────
files <- list.files(INPUT_DIR, pattern = "^segment_level_\\d{8}\\.csv$", full.names = TRUE)
if (length(files) == 0) stop(sprintf("在 %s 未找到 segment_level_*.csv 文件", INPUT_DIR))

all_dt <- rbindlist(lapply(files, fread, encoding = "UTF-8"), use.names = TRUE, fill = TRUE)
fwrite(all_dt, file.path(OUTPUT_DIR, "segment_level_all_days.csv"))

# ── 聚合到 segment 级别 ──────────────────────────────────────
agg_dt <- all_dt[
  bucket %in% c("control", "treatment"),
  .(
    requests = sum(requests, na.rm = TRUE),
    wins = sum(wins, na.rm = TRUE),
    avg_dsp_bid = weighted.mean(avg_dsp_bid, requests, na.rm = TRUE),
    avg_ssp_bid = weighted.mean(avg_ssp_bid, requests, na.rm = TRUE),
    avg_ssp_dsp_ratio = weighted.mean(avg_ssp_dsp_ratio, requests, na.rm = TRUE),
    profit_bid_bid = sum(profit_bid_bid, na.rm = TRUE),
    profit_final_final = sum(profit_final_final, na.rm = TRUE),
    revenue_bid_bid = sum(revenue_bid_bid, na.rm = TRUE),
    revenue_final_final = sum(revenue_final_final, na.rm = TRUE),
    n_days = length(unique(online_date))
  ),
  by = c(seg_cols, "bucket")
]

agg_dt[, win_rate := ifelse(requests > 0, wins / requests, 0)]
agg_dt[, profit_per_req_bid_bid := ifelse(requests > 0, profit_bid_bid / requests, 0)]
agg_dt[, profit_per_req_final_final := ifelse(requests > 0, profit_final_final / requests, 0)]
agg_dt[, revenue_per_req_bid_bid := ifelse(requests > 0, revenue_bid_bid / requests, 0)]
agg_dt[, revenue_per_req_final_final := ifelse(requests > 0, revenue_final_final / requests, 0)]

# ── 宽表与差值 ───────────────────────────────────────────────
wide <- dcast(
  agg_dt,
  dsp_id + os_label + pkg_name + hour_group + fandian_ratio + dsp_lo + dsp_hi ~ bucket,
  value.var = c("requests", "wins", "win_rate", "avg_ssp_bid", "avg_ssp_dsp_ratio",
                "profit_per_req_bid_bid", "profit_per_req_final_final",
                "revenue_per_req_bid_bid", "revenue_per_req_final_final",
                "profit_bid_bid", "profit_final_final",
                "revenue_bid_bid", "revenue_final_final")
)

ensure_bucket_cols <- function(DT, prefix, metrics) {
  for (m in metrics) {
    col <- paste0(prefix, "_", m)
    if (!col %in% names(DT)) DT[, (col) := NA_real_]
  }
  DT
}
metric_names <- c("requests", "wins", "win_rate", "avg_ssp_bid", "avg_ssp_dsp_ratio",
                  "profit_per_req_bid_bid", "profit_per_req_final_final",
                  "revenue_per_req_bid_bid", "revenue_per_req_final_final",
                  "profit_bid_bid", "profit_final_final",
                  "revenue_bid_bid", "revenue_final_final")
wide <- ensure_bucket_cols(wide, "control", metric_names)
wide <- ensure_bucket_cols(wide, "treatment", metric_names)

wide[, d_win_rate := win_rate_treatment - win_rate_control]
wide[, d_ssp_bid := avg_ssp_bid_treatment - avg_ssp_bid_control]
wide[, d_ssp_dsp_ratio := avg_ssp_dsp_ratio_treatment - avg_ssp_dsp_ratio_control]
wide[, d_profit_per_req_bb := profit_per_req_bid_bid_treatment - profit_per_req_bid_bid_control]
wide[, d_profit_per_req_ff := profit_per_req_final_final_treatment - profit_per_req_final_final_control]
wide[, d_revenue_per_req_bb := revenue_per_req_bid_bid_treatment - revenue_per_req_bid_bid_control]
wide[, d_revenue_per_req_ff := revenue_per_req_final_final_treatment - revenue_per_req_final_final_control]
wide[, bid_uplift_ratio := ifelse(avg_ssp_bid_control > 0, avg_ssp_bid_treatment / avg_ssp_bid_control - 1, NA)]

# 统计显著性：赢价率变化的双样本比例 z 检验
wide[, se_d_win_rate := sqrt(win_rate_control * (1 - win_rate_control) / requests_control +
                               win_rate_treatment * (1 - win_rate_treatment) / requests_treatment)]
wide[, z_d_win_rate := d_win_rate / se_d_win_rate]
wide[, sig_d_win_rate := abs(z_d_win_rate) > 1.96]

wide[, has_both := !is.na(requests_control) & !is.na(requests_treatment) &
                   requests_control >= 100 & requests_treatment >= 100]

# 去掉上一版脚本遗留的 control_*/treatment_* 空列（如有）
old_cols <- names(wide)[grepl("^(control|treatment)_", names(wide))]
if (length(old_cols) > 0) wide[, (old_cols) := NULL]

fwrite(wide, file.path(OUTPUT_DIR, "segment_tradeoff.csv"))

# ── 汇总统计 ────────────────────────────────────────────────
summary_dt <- wide[has_both == TRUE, .(
  n_segments = .N,
  total_control_requests = sum(requests_control, na.rm = TRUE),
  total_treatment_requests = sum(requests_treatment, na.rm = TRUE),
  avg_control_win_rate = weighted.mean(win_rate_control, requests_control, na.rm = TRUE),
  avg_treatment_win_rate = weighted.mean(win_rate_treatment, requests_treatment, na.rm = TRUE),
  avg_control_ssp_ratio = weighted.mean(avg_ssp_dsp_ratio_control, requests_control, na.rm = TRUE),
  avg_treatment_ssp_ratio = weighted.mean(avg_ssp_dsp_ratio_treatment, requests_treatment, na.rm = TRUE),
  d_win_rate = weighted.mean(d_win_rate, requests_control + requests_treatment, na.rm = TRUE),
  d_profit_per_req_bb = weighted.mean(d_profit_per_req_bb, requests_control + requests_treatment, na.rm = TRUE),
  d_profit_per_req_ff = weighted.mean(d_profit_per_req_ff, requests_control + requests_treatment, na.rm = TRUE),
  d_revenue_per_req_bb = weighted.mean(d_revenue_per_req_bb, requests_control + requests_treatment, na.rm = TRUE),
  d_revenue_per_req_ff = weighted.mean(d_revenue_per_req_ff, requests_control + requests_treatment, na.rm = TRUE)
)]

fwrite(summary_dt, file.path(OUTPUT_DIR, "segment_tradeoff_summary.csv"))

# ── 可视化 ───────────────────────────────────────────────────
plot_dt <- wide[has_both == TRUE & !is.na(d_profit_per_req_ff) & !is.na(d_win_rate)]
plot_dt[, segment_volume := requests_control + requests_treatment]
plot_dt[, profit_type := ifelse(d_profit_per_req_ff > 0, "降价提升利润", "降价损失利润")]

p1 <- ggplot(plot_dt, aes(x = d_profit_per_req_ff, y = d_win_rate, size = segment_volume, color = profit_type)) +
  geom_point(alpha = 0.5) +
  geom_hline(yintercept = 0, linetype = "dashed", color = "grey50") +
  geom_vline(xintercept = 0, linetype = "dashed", color = "grey50") +
  scale_size_continuous(range = c(1, 6), labels = comma) +
  labs(
    title = "Scheme 4d segment-level 真实 trade-off",
    subtitle = "每个点 = 一个 (SEG, dsp_tier)；横轴 = treatment vs control 利润变化；纵轴 = 赢价率变化",
    x = "Δ profit / request（final_final）",
    y = "Δ win_rate",
    size = "总请求数",
    color = "利润影响"
  ) +
  theme_minimal(base_size = 12) +
  theme(legend.position = "bottom")

ggsave(file.path(OUTPUT_DIR, "tradeoff_winrate_vs_profit.png"), p1, width = 10, height = 7, dpi = 150)

quadrant_dt <- plot_dt[, .(
  n = .N,
  total_volume = sum(segment_volume)
), by = .(
  profit_quadrant = ifelse(d_profit_per_req_ff > 0, "降价提升利润", "降价损失利润"),
  winrate_quadrant = ifelse(d_win_rate > 0, "降价提升赢价率", "降价降低赢价率")
)]

fwrite(quadrant_dt, file.path(OUTPUT_DIR, "segment_tradeoff_quadrants.csv"))

# ── 基于显著性的 actionable 分类 ─────────────────────────────
# 注：数据中只有“当前价”和“4d 降价后的价”两个点，没有真正测试“提价”。
# 这里的“应提价保量”是基于：降价后赢价率显著下降 → 反推提价可恢复赢价率。
plot_dt[, action := ifelse(
  sig_d_win_rate & d_win_rate < 0 & d_profit_per_req_ff <= 0,
  "应提价保量（降价双输）",
  ifelse(
    sig_d_win_rate & d_win_rate < 0 & d_profit_per_req_ff > 0,
    "可降价贡献利润（但掉量）",
    ifelse(
      sig_d_win_rate & d_win_rate > 0,
      "反向弹性（罕见，需再观察）",
      "赢价率变化不显著"
    )
  )
)]

action_dt <- plot_dt[, .(
  n = .N,
  total_volume = sum(segment_volume),
  avg_d_win_rate = weighted.mean(d_win_rate, segment_volume, na.rm = TRUE),
  avg_d_profit_ff = weighted.mean(d_profit_per_req_ff, segment_volume, na.rm = TRUE)
), by = action][order(-total_volume)]

fwrite(action_dt, file.path(OUTPUT_DIR, "segment_tradeoff_actions.csv"))

# 画图：显著 vs 不显著
p2 <- ggplot(plot_dt, aes(x = d_profit_per_req_ff, y = d_win_rate, size = segment_volume, color = sig_d_win_rate)) +
  geom_point(alpha = 0.5) +
  geom_hline(yintercept = 0, linetype = "dashed", color = "grey50") +
  geom_vline(xintercept = 0, linetype = "dashed", color = "grey50") +
  scale_size_continuous(range = c(1, 6), labels = comma) +
  labs(
    title = "Scheme 4d segment-level trade-off（显著性着色）",
    subtitle = "蓝色 = 赢价率变化显著（|z| > 1.96）；灰色 = 不显著",
    x = "Δ profit / request（final_final）",
    y = "Δ win_rate",
    size = "总请求数",
    color = "赢价率变化显著"
  ) +
  theme_minimal(base_size = 12) +
  theme(legend.position = "bottom")

ggsave(file.path(OUTPUT_DIR, "tradeoff_winrate_vs_profit_sig.png"), p2, width = 10, height = 7, dpi = 150)

# ── Top segment 列表 ─────────────────────────────────────────
# 利润贡献型：降价提升利润、且 win_rate 显著下降（前 20 大流量）
profit_contributors <- plot_dt[d_profit_per_req_ff > 0 & sig_d_win_rate & d_win_rate < 0][order(-segment_volume)][1:20]
fwrite(profit_contributors[, .(dsp_id, os_label, pkg_name, hour_group, fandian_ratio, dsp_lo, dsp_hi,
                               segment_volume, win_rate_control, win_rate_treatment, d_win_rate, z_d_win_rate,
                               d_profit_per_req_ff, d_revenue_per_req_ff, bid_uplift_ratio)],
       file.path(OUTPUT_DIR, "top_profit_contributors.csv"))

# 赢价率敏感型：降价导致 win_rate 显著大跌，应提价保量（前 20 大流量）
winrate_sensitives <- plot_dt[sig_d_win_rate & d_win_rate < 0][order(-segment_volume)][1:20]
fwrite(winrate_sensitives[, .(dsp_id, os_label, pkg_name, hour_group, fandian_ratio, dsp_lo, dsp_hi,
                              segment_volume, win_rate_control, win_rate_treatment, d_win_rate, z_d_win_rate,
                              d_profit_per_req_ff, d_revenue_per_req_ff, bid_uplift_ratio)],
       file.path(OUTPUT_DIR, "top_winrate_sensitive.csv"))

message(sprintf("\n=== segment-level trade-off 汇总（0728/0731/0801）==="))
print(summary_dt, row.names = FALSE)
message("\n── 原始象限分布 ──")
print(quadrant_dt, row.names = FALSE)
message("\n── actionable 分类（基于赢价率显著性）──")
print(action_dt, row.names = FALSE)
message(sprintf("\n结果保存：%s", OUTPUT_DIR))
message("\n✅ 完成")
