# ============================================================
#  Portfolio 生产表 vs 对照组（control）效果预估
#
#  输入：
#    - 生产表 full 文件（含 price_ratio_to_current）
#    - segment_tradeoff_test.csv（含 control/treatment 两桶）
#  输出：
#    - 按对照组口径预估的收入、利润、赢价率变化
# ============================================================

library(data.table)

args <- commandArgs(trailingOnly = TRUE)
PROD_FULL_PATH <- if (length(args) >= 1) args[1] else "output_all/optimization_v6_portfolio_dsp616/prod/20260801/lookup_table_v6_spark_cluster_prod_full.csv"
TEST_PATH <- if (length(args) >= 2) args[2] else "output_all/online_effect/segment_tradeoff_train_20260728_20260731_test_20260801_dsp616/segment_tradeoff_test.csv"
METRIC <- if (length(args) >= 3) args[3] else "bid_bid"

seg_cols <- c("dsp_id", "os_label", "pkg_name", "hour_group", "fandian_ratio", "dsp_lo", "dsp_hi")
mono_keys <- c("dsp_id", "os_label", "pkg_name", "hour_group", "fandian_ratio")

# ── 读取测试期 tradeoff ──────────────────────────────────────
test <- fread(TEST_PATH, encoding = "UTF-8")
if (METRIC == "bid_bid") {
  test[, pi0 := profit_per_req_bid_bid_control]
  test[, pi1 := profit_per_req_bid_bid_treatment]
  test[, r0 := revenue_per_req_bid_bid_control]
  test[, r1 := revenue_per_req_bid_bid_treatment]
} else {
  test[, pi0 := profit_per_req_final_final_control]
  test[, pi1 := profit_per_req_final_final_treatment]
  test[, r0 := revenue_per_req_final_final_control]
  test[, r1 := revenue_per_req_final_final_treatment]
}
test[, p0 := avg_ssp_bid_control]
test[, p1 := avg_ssp_bid_treatment]
test[, w0 := win_rate_control]
test[, w1 := win_rate_treatment]
test[, n_req := (requests_control + requests_treatment) / 2]

# 只保留能定义斜率的 segment
test <- test[p1 < p0 & p0 > 0]
test[, test_id := .I]

# ── 读取生产表 ratio ─────────────────────────────────────────
prod <- fread(PROD_FULL_PATH, encoding = "UTF-8")

# 数值字段对齐
for (col in c("dsp_id", "fandian_ratio", "dsp_lo", "dsp_hi")) {
  test[, (col) := as.numeric(get(col))]
  prod[, (col) := as.numeric(get(col))]
}

setkeyv(test, seg_cols)
setkeyv(prod, seg_cols)

# 按区间重叠把生产表 ratio 映射到测试 segment
olap <- foverlaps(test, prod, by.x = seg_cols, by.y = seg_cols,
                  type = "any", mult = "all", nomatch = NA)
olap[, overlap_len := pmax(pmin(dsp_hi, i.dsp_hi) - pmax(dsp_lo, i.dsp_lo), 0)]

ratio_map <- olap[,
  .(price_ratio = weighted.mean(price_ratio, overlap_len, na.rm = TRUE),
    matched = sum(!is.na(base_price))),
  by = test_id
]

test <- merge(test, ratio_map, by = "test_id", all.x = TRUE)
test[is.na(price_ratio), price_ratio := 1.0]

# ── 按对照价 p0 计算 Portfolio 目标价 ─────────────────────────
test[, rec_price := price_ratio * p0]
test[, rec_frac := ifelse(rec_price > p0,
                          1 + (rec_price - p0) / (p0 - p1),
                          (rec_price - p1) / (p0 - p1))]
test[, rec_win_rate := pmin(pmax(
  w1 + rec_frac * (w0 - w1) +
    ifelse(rec_frac > 1, (rec_frac - 1) * (w0 - w1), 0),
  0), 1)]
test[, rec_revenue := pmax(
  r1 + rec_frac * (r0 - r1) +
    ifelse(rec_frac > 1, (rec_frac - 1) * (r0 - r1), 0),
  0)]
test[, rec_profit := rec_revenue - rec_price * rec_win_rate]

# 防止低于 treatment 价
threshold <- 1e-12
test[rec_price < p1 + threshold, rec_win_rate := w1]
test[rec_price < p1 + threshold, rec_revenue := r1]
test[rec_price < p1 + threshold, rec_profit := pi1]

# ── 汇总 ─────────────────────────────────────────────────────
summary_dt <- data.table(
  scenario = c("对照组（control / 当前价）", "Portfolio 生产表"),
  n_segments = c(nrow(test), nrow(test)),
  total_requests = c(test[, sum(n_req, na.rm = TRUE)], test[, sum(n_req, na.rm = TRUE)]),
  avg_price = c(test[, weighted.mean(p0, n_req, na.rm = TRUE)],
                test[, weighted.mean(rec_price, n_req, na.rm = TRUE)]),
  avg_win_rate = c(test[, weighted.mean(w0, n_req, na.rm = TRUE)],
                   test[, weighted.mean(rec_win_rate, n_req, na.rm = TRUE)]),
  total_revenue = c(test[, sum(n_req * r0, na.rm = TRUE)],
                    test[, sum(n_req * rec_revenue, na.rm = TRUE)]),
  total_profit = c(test[, sum(n_req * pi0, na.rm = TRUE)],
                   test[, sum(n_req * rec_profit, na.rm = TRUE)])
)
summary_dt[, profit_per_req := total_profit / total_requests]
summary_dt[, revenue_per_req := total_revenue / total_requests]
summary_dt[, revenue_change_vs_control := total_revenue / summary_dt[scenario == "对照组（control / 当前价）", total_revenue] - 1]
summary_dt[, profit_change_vs_control := total_profit - summary_dt[scenario == "对照组（control / 当前价）", total_profit]]

OUT_DIR <- dirname(PROD_FULL_PATH)
fwrite(summary_dt, file.path(OUT_DIR, "portfolio_vs_control_estimate.csv"))

message("\n=== Portfolio 生产表 vs 对照组预估 ===")
print(summary_dt, row.names = FALSE)
message(sprintf("\n结果保存：%s", file.path(OUT_DIR, "portfolio_vs_control_estimate.csv")))
message("\n✅ 完成")
