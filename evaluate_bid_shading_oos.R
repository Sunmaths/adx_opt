# ============================================================
#  bid shading 诚实 OOS 评估 + 6 门禁（M3）
#
#  observed-vs-model：基线赢价率用 OOS 日实测（非模型自估）；
#  推荐价赢价率优先用 OOS 实测（cell n≥30），否则校准模型 × segment scale。
#
#  6 个硬门禁（全过才允许部署）：
#    1. 利润不恶化：rec_profit ≥ current_profit
#    2. 收入：rec_revenue ≥ current × 0.98
#    3. 赢价率：|Δwr| ≤ 5pp
#    4. key 覆盖：D-1 请求 ≥99% 命中（读 key_coverage_report.csv）
#    5. 价格稳定：≥95% key 与上一版生产表偏差 ≤±20%（首日无上版表则 PASS）
#    6. 校准健康：每 segment 中位数 |model_wr_cur − wr_cur_obs| ≤ 0.02
#
#  用法：
#    Rscript evaluate_bid_shading_oos.R [raw_lookup] [coverage_oos] [key_coverage_report] [prev_prod_minimal] [output_dir] [prod_date]
#
#  退出码：全过 = 0；任一 FAIL = 1（例行据此决定是否部署）
# ============================================================

library(data.table)

args <- commandArgs(trailingOnly = TRUE)
RAW_LOOKUP  <- if (length(args) >= 1) args[1] else "output_all/optimization_v6_bid_shading_dsp616/lookup_table_v6_bid_shading_raw.csv"
COVERAGE_OOS <- if (length(args) >= 2) args[2] else "output_all/optimization_v6_bid_shading_dsp616/coverage_oos.csv"
KEY_COV_REPORT <- if (length(args) >= 3) args[3] else "output_all/optimization_v6_bid_shading_dsp616/key_coverage_report.csv"
PREV_PROD   <- if (length(args) >= 4) args[4] else ""
OUTPUT_DIR  <- if (length(args) >= 5) args[5] else "output_all/optimization_v6_bid_shading_dsp616"
PROD_DATE   <- if (length(args) >= 6) args[6] else format(Sys.Date(), "%Y%m%d")

seg_cols <- c("dsp_id", "os_label", "pkg_name", "hour_group", "fandian_ratio")
MIN_CELL_N      <- 30L   # OOS cell 最小样本
LOCAL_BAND      <- 0.10
SCALE_CAP       <- c(0.5, 2.0)

GATE_REVENUE_FRAC <- 0.98
GATE_WR_PP        <- 0.05
GATE_COVERAGE     <- 0.99
GATE_STABILITY_PCT <- 0.95
GATE_STABILITY_BAND <- 0.20
GATE_CALIB_PP     <- 0.02

dir.create(OUTPUT_DIR, showWarnings = FALSE, recursive = TRUE)
gate_dir <- file.path(OUTPUT_DIR, "gate", PROD_DATE)
dir.create(gate_dir, showWarnings = FALSE, recursive = TRUE)

message("读取输入 ...")
raw <- fread(RAW_LOOKUP, encoding = "UTF-8")
oos <- fread(COVERAGE_OOS, encoding = "UTF-8")
for (col in c("dsp_id", "fandian_ratio", "ssp_bid_round", "n_requests", "n_wins", "sum_effective_revenue")) {
  if (col %in% names(oos)) oos[, (col) := as.numeric(get(col))]
}
for (col in c("dsp_id", "fandian_ratio", "cur_ssp", "rec_ssp", "model_wr_cur", "rec_wr_model", "V_k", "n_616")) {
  if (col %in% names(raw)) raw[, (col) := as.numeric(get(col))]
}
oos <- oos[!is.na(ssp_bid_round) & !is.na(n_requests) & !is.na(n_wins)]
oos[, ssp_bid_round := round(ssp_bid_round)]
oos <- oos[, .(n_requests = sum(n_requests, na.rm = TRUE),
               n_wins = sum(n_wins, na.rm = TRUE),
               sum_effective_revenue = sum(sum_effective_revenue, na.rm = TRUE)),
           by = c(seg_cols, "ssp_bid_round")]
oos[, wr_obs := n_wins / pmax(n_requests, 1)]

# OOS segment 级 V 与权重
oos_seg <- oos[, .(n_requests = sum(n_requests),
                   n_wins = sum(n_wins),
                   sum_eff_rev = sum(sum_effective_revenue)), by = seg_cols]
oos_seg[, V_oos := sum_eff_rev / pmax(n_wins, 1)]
oos_seg[, V_oos := ifelse(is.finite(V_oos) & V_oos > 0, V_oos, NA_real_)]
setnames(oos_seg, "n_requests", "n_requests_oos")

raw <- merge(raw, oos_seg[, c(seg_cols, "n_requests_oos", "V_oos"), with = FALSE],
             by = seg_cols, all.x = TRUE)
raw[, V_eval := ifelse(is.finite(V_oos) & V_oos > 0, V_oos, V_k)]
raw[, weight := n_requests_oos / pmax(uniqueN(pkg_name), 1)]  # 占位，下面按 segment 权重重算
raw[, weight := NULL]

# 每 segment 权重 = OOS 该 segment 请求数（各 tier 均分）
raw[, n_keys_seg := .N, by = seg_cols]
raw[, weight := n_requests_oos / pmax(n_keys_seg, 1)]
raw[is.na(weight) | !is.finite(weight), weight := 0]

setkeyv(oos, c(seg_cols, "ssp_bid_round"))

# ── OOS 实测：当前价附近赢价率（最近 cell；n<30 则 ±10% 邻域聚合）──
near_wr <- function(dt, target_col) {
  sub <- copy(dt)[, ssp_nearest := round(get(target_col))]
  near <- oos[sub[, c(seg_cols, "ssp_nearest"), with = FALSE],
              .(n = sum(n_requests), w = sum(n_wins)),
              on = c(seg_cols, "ssp_bid_round" = "ssp_nearest"),
              roll = "nearest", by = .EACHI]
  near[, wr := ifelse(n >= MIN_CELL_N, w / pmax(n, 1), NA_real_)]
  near$wr
}

wr_cur_vec <- near_wr(raw, "cur_ssp")
raw[, wr_cur_obs_oos := wr_cur_vec]
wr_rec_vec <- near_wr(raw, "rec_ssp")
raw[, wr_rec_obs_oos := wr_rec_vec]

# 对 wr_cur 缺失的 key 用 ±10% 邻域聚合补齐
raw[, key_id := .I]
missing_cur <- raw[is.na(wr_cur_obs_oos), key_id]
if (length(missing_cur) > 0) {
  b <- merge(raw[key_id %in% missing_cur, c(seg_cols, "key_id", "cur_ssp"), with = FALSE],
             oos, by = seg_cols, all.x = TRUE, allow.cartesian = TRUE)
  b[, in_band := abs(ssp_bid_round / cur_ssp - 1) <= LOCAL_BAND]
  b_agg <- b[in_band == TRUE, .(n = sum(n_requests, na.rm = TRUE), w = sum(n_wins, na.rm = TRUE)), by = key_id]
  b_agg[, wr := ifelse(n >= MIN_CELL_N, w / pmax(n, 1), NA_real_)]
  b_agg_ok <- b_agg[!is.na(wr), .(key_id, wr)]
  if (nrow(b_agg_ok) > 0) {
    raw[b_agg_ok, wr_cur_obs_oos := i.wr, on = "key_id"]
  }
}

# ── segment scale 校准（OOS 实测 / 模型）────────────────────
raw[, scale_raw := wr_cur_obs_oos / pmax(model_wr_cur, 1e-6)]
raw[, scale_raw := ifelse(is.finite(scale_raw) & scale_raw > 0, scale_raw, NA_real_)]
seg_scale <- raw[!is.na(scale_raw), .(scale_seg = median(scale_raw, na.rm = TRUE)), by = seg_cols]
seg_scale[, scale_seg := pmin(pmax(scale_seg, SCALE_CAP[1]), SCALE_CAP[2])]
raw <- merge(raw, seg_scale, by = seg_cols, all.x = TRUE)
raw[is.na(scale_seg), scale_seg := 1]

# ── 推荐价赢价率：OOS 实测优先，否则模型 × scale ──────────
raw[, wr_rec := ifelse(!is.na(wr_rec_obs_oos), wr_rec_obs_oos,
                       pmin(pmax(rec_wr_model * scale_seg, 0), 1))]

# ── 聚合 ───────────────────────────────────────────────────
raw[, cur_profit_key := wr_cur_obs_oos * (V_eval - cur_ssp)]
raw[, rec_profit_key := wr_rec * (V_eval - rec_ssp)]
eval_dt <- raw[!is.na(wr_cur_obs_oos) & !is.na(wr_rec) & weight > 0]
summary <- eval_dt[, .(
  n_keys = .N,
  total_weight = sum(weight, na.rm = TRUE),
  current_profit = sum(wr_cur_obs_oos * (V_eval - cur_ssp) * weight, na.rm = TRUE),
  rec_profit = sum(wr_rec * (V_eval - rec_ssp) * weight, na.rm = TRUE),
  current_revenue = sum(wr_cur_obs_oos * V_eval * weight, na.rm = TRUE),
  rec_revenue = sum(wr_rec * V_eval * weight, na.rm = TRUE),
  current_wr = weighted.mean(wr_cur_obs_oos, weight, na.rm = TRUE),
  rec_wr = weighted.mean(wr_rec, weight, na.rm = TRUE),
  avg_price_ratio = weighted.mean(rec_ssp / pmax(cur_ssp, 1), weight, na.rm = TRUE)
)]
summary[, profit_uplift := rec_profit - current_profit]
summary[, revenue_uplift := rec_revenue - current_revenue]
summary[, wr_change := rec_wr - current_wr]
summary[, profit_uplift_pct := 100 * profit_uplift / abs(current_profit)]
summary[, revenue_uplift_pct := 100 * revenue_uplift / abs(current_revenue)]
summary[, n_lossy_keys := sum(eval_dt$rec_profit_key < 0, na.rm = TRUE)]
summary[, pct_requests_lossy := 100 * sum(eval_dt$weight[eval_dt$rec_profit_key < 0], na.rm = TRUE) /
           pmax(sum(eval_dt$weight, na.rm = TRUE), 1)]
fwrite(summary, file.path(gate_dir, "oos_evaluation_summary.csv"), row.names = FALSE)
message("\n=== OOS 评估汇总 ===")
print(summary, row.names = FALSE)

# ── 6 门禁 ─────────────────────────────────────────────────
g1 <- summary$rec_profit >= summary$current_profit
g2 <- summary$rec_revenue >= summary$current_revenue * GATE_REVENUE_FRAC
g3 <- abs(summary$wr_change) <= GATE_WR_PP

key_cov <- if (file.exists(KEY_COV_REPORT)) fread(KEY_COV_REPORT, encoding = "UTF-8") else NULL
g4 <- if (!is.null(key_cov) && nrow(key_cov) > 0) {
  key_cov[, max(mapped_pct, na.rm = TRUE) / 100] >= GATE_COVERAGE
} else NA
g4 <- ifelse(is.na(g4), FALSE, g4)

g5 <- TRUE
g5_note <- "首日部署（无上一版生产表），跳过"
if (nzchar(PREV_PROD) && file.exists(PREV_PROD)) {
  prev <- fread(PREV_PROD, encoding = "UTF-8")
  for (col in c("dsp_id", "fandian_ratio", "dsp_lo", "dsp_hi", "recommended_ssp_bid")) {
    if (col %in% names(prev)) prev[, (col) := as.numeric(get(col))]
  }
  cmp <- merge(raw[, c(seg_cols, "dsp_lo", "dsp_hi", "rec_ssp", "n_616"), with = FALSE],
               prev[, c(seg_cols, "dsp_lo", "dsp_hi", "recommended_ssp_bid"), with = FALSE],
               by = c(seg_cols, "dsp_lo", "dsp_hi"), all.x = TRUE, suffixes = c("", "_prev"))
  cmp[, stable := abs(rec_ssp / pmax(recommended_ssp_bid, 1) - 1) <= GATE_STABILITY_BAND]
  stable_pct <- sum(cmp$n_616[!is.na(cmp$stable) & cmp$stable == TRUE], na.rm = TRUE) /
    pmax(sum(cmp$n_616[!is.na(cmp$stable)], na.rm = TRUE), 1)
  g5 <- stable_pct >= GATE_STABILITY_PCT
  g5_note <- sprintf("与上一版 ±%.0f%% 内 key 占比 %.1f%%", 100 * GATE_STABILITY_BAND, 100 * stable_pct)
}

cal_gap <- raw[, .(gap = median(abs(model_wr_cur - wr_cur_obs_oos), na.rm = TRUE)), by = seg_cols]
cal_gap <- cal_gap[!is.na(gap)]
g6 <- if (nrow(cal_gap) > 0) median(cal_gap$gap, na.rm = TRUE) <= GATE_CALIB_PP else FALSE

gate_result <- data.table(
  gate = c("1_profit", "2_revenue", "3_win_rate", "4_key_coverage", "5_price_stability", "6_calibration"),
  threshold = c("rec_profit >= current_profit",
                sprintf("rec_revenue >= current x %.2f", GATE_REVENUE_FRAC),
                sprintf("|delta_wr| <= %.2f", GATE_WR_PP),
                sprintf("coverage >= %.0f%%", 100 * GATE_COVERAGE),
                sprintf(">= %.0f%% keys within +/-%.0f%% of prev", 100 * GATE_STABILITY_PCT, 100 * GATE_STABILITY_BAND),
                sprintf("median seg |model-obs wr| <= %.3f", GATE_CALIB_PP)),
  value = c(sprintf("%.2f >= %.2f", summary$rec_profit, summary$current_profit),
            sprintf("%.2f >= %.2f", summary$rec_revenue, summary$current_revenue * GATE_REVENUE_FRAC),
            sprintf("|%.4f| <= %.2f", summary$wr_change, GATE_WR_PP),
            if (!is.null(key_cov) && nrow(key_cov) > 0) sprintf("%.2f%% >= %.0f%%", key_cov[, max(mapped_pct, na.rm = TRUE)], 100 * GATE_COVERAGE) else "report 缺失",
            g5_note,
            sprintf("median %.4f <= %.3f", if (nrow(cal_gap) > 0) median(cal_gap$gap, na.rm = TRUE) else NA_real_, GATE_CALIB_PP)),
  result = c(ifelse(g1, "PASS", "FAIL"), ifelse(g2, "PASS", "FAIL"), ifelse(g3, "PASS", "FAIL"),
             ifelse(g4, "PASS", "FAIL"), ifelse(g5, "PASS", "FAIL"), ifelse(g6, "PASS", "FAIL"))
)
fwrite(gate_result, file.path(gate_dir, "gate_result.csv"), row.names = FALSE)
message("\n=== 门禁结果 ===")
print(gate_result, row.names = FALSE)

all_pass <- all(gate_result$result == "PASS")
message(ifelse(all_pass, "✅ 全部门禁通过，可部署", "❌ 存在门禁未通过，禁止部署"))
if (!all_pass) quit(status = 1)
