# ============================================================
#  观察性 CDF 方案的 holdout 离线验证（向量化版）
# ============================================================

library(data.table)

args <- commandArgs(trailingOnly = TRUE)
PROD_PATH  <- if (length(args) >= 1) args[1] else "output_all/optimization_v6_observational_pdf/prod/20260815/lookup_table_v6_observational_pdf_prod.csv"
CDF_PATH   <- if (length(args) >= 2) args[2] else "output_all/optimization_v6_observational_pdf/fitted_cdf.csv"
OOS_PATH   <- if (length(args) >= 3) args[3] else "output_all/optimization_v6_observational_pdf/coverage_oos_20260815.csv"
OUTPUT_DIR <- if (length(args) >= 4) args[4] else "output_all/optimization_v6_observational_pdf"

CALIBRATE_CDF <- as.logical(Sys.getenv("OBS_CALIBRATE_CDF", "FALSE"))

seg_cols <- c("dsp_id", "os_label", "pkg_name", "hour_group", "fandian_ratio")

dir.create(OUTPUT_DIR, showWarnings = FALSE, recursive = TRUE)

message("读取数据 ...")
prod <- fread(PROD_PATH, encoding = "UTF-8")
prod[, dsp_id := as.numeric(dsp_id)]
prod[, fandian_ratio := as.numeric(fandian_ratio)]

cdf <- fread(CDF_PATH, encoding = "UTF-8")
for (col in c("dsp_id", "fandian_ratio", "ssp", "win_rate")) cdf[, (col) := as.numeric(get(col))]
cdf <- cdf[!is.na(ssp) & !is.na(win_rate)]
cdf <- unique(cdf, by = c(seg_cols, "ssp"))
setkeyv(cdf, seg_cols)

oos <- fread(OOS_PATH, encoding = "UTF-8")
for (col in c("dsp_id", "fandian_ratio", "ssp_bid_round", "n_requests", "n_wins", "sum_effective_revenue", "sample_rate")) {
  if (col %in% names(oos)) oos[, (col) := as.numeric(get(col))]
}
oos <- oos[!is.na(n_requests) & !is.na(n_wins) & !is.na(ssp_bid_round)]
oos[, win_rate_oos := n_wins / pmax(n_requests, 1)]
setkeyv(oos, seg_cols)

# OOS segment V 与请求量
oos_seg <- oos[, .(
  n_requests = sum(n_requests, na.rm = TRUE),
  n_wins = sum(n_wins, na.rm = TRUE),
  sum_eff_rev = sum(sum_effective_revenue, na.rm = TRUE)
), by = seg_cols]
oos_seg[, V_oos := sum_eff_rev / pmax(n_wins, 1)]
oos_seg[, V_oos := ifelse(is.finite(V_oos) & V_oos > 0, V_oos, NA_real_)]
setkeyv(oos_seg, seg_cols)

# 合并到 prod
prod[, V_train := V]
prod[, n_keys_in_seg := .N, by = seg_cols]
prod <- merge(prod, oos_seg[, c(seg_cols, "n_requests", "V_oos"), with = FALSE],
              by = seg_cols, all.x = TRUE)
setnames(prod, "n_requests", "n_requests_seg")
prod[, weight := n_requests_seg / pmax(n_keys_in_seg, 1)]
prod[is.na(weight), weight := 1]
prod[, V_eval := ifelse(is.finite(V_oos) & V_oos > 0, V_oos, V_train)]

# 查找 OOS 当前价最近桶的观测 win_rate
setkeyv(oos, c(seg_cols, "ssp_bid_round"))
# 为每个 key 找到最近 ssp_bid_round
prod[, ssp_nearest := round(current_ssp_bid)]
prod_oos_nearest <- oos[prod[, c(seg_cols, "ssp_nearest"), with = FALSE], .(win_rate_oos),
                            on = c(seg_cols, "ssp_bid_round" = "ssp_nearest"), roll = "nearest", nomatch = NA]
prod[, wr_current_oos := prod_oos_nearest$win_rate_oos]

# 用训练期 CDF 插值 rec 价 win_rate
# 按 segment 分组，对 rec 价近似
prod[, wr_rec_train := NA_real_]
for (j in seq_len(nrow(prod))) {
  sc <- prod[j, ..seg_cols]
  cdf_seg <- cdf[sc, nomatch = 0]
  if (nrow(cdf_seg) == 0) next
  b <- prod$recommended_ssp_bid[j]
  if (nrow(cdf_seg) >= 2) {
    wr <- approx(cdf_seg$ssp, cdf_seg$win_rate, xout = b, method = "linear", rule = 2)$y
  } else {
    wr <- cdf_seg$win_rate[1]
  }
  prod$wr_rec_train[j] <- pmin(pmax(wr, 0), 1)
}

# CDF 校准：用 OOS 当天当前价观测 win_rate / 训练期 CDF 当前价 win_rate 作为缩放因子
if (CALIBRATE_CDF) {
  message("按 segment 校准训练期 CDF ...")
  # 重新查训练期 CDF 在当前价的 win_rate
  prod[, train_wr_current := NA_real_]
  for (j in seq_len(nrow(prod))) {
    sc <- prod[j, ..seg_cols]
    cdf_seg <- cdf[sc, nomatch = 0]
    if (nrow(cdf_seg) == 0) next
    cdf_seg <- unique(cdf_seg, by = "ssp")
    b <- prod$current_ssp_bid[j]
    if (nrow(cdf_seg) >= 2) {
      wr <- approx(cdf_seg$ssp, cdf_seg$win_rate, xout = b, method = "linear", rule = 2)$y
    } else {
      wr <- cdf_seg$win_rate[1]
    }
    prod$train_wr_current[j] <- pmin(pmax(wr, 1e-6), 1)
  }
  prod[, calib_scale := wr_current_oos / train_wr_current]
  # 只用 scale 在 (0, 10) 内的 segment，中位数更稳健
  seg_scale <- prod[!is.na(calib_scale) & is.finite(calib_scale) & calib_scale > 0 & calib_scale < 10,
                    .(calib_scale_seg = median(calib_scale, na.rm = TRUE)), by = seg_cols]
  prod <- merge(prod, seg_scale, by = seg_cols, all.x = TRUE)
  prod[, wr_rec_train := pmin(pmax(wr_rec_train * calib_scale_seg, 0), 1)]
}

# 计算利润/收入
prod[, current_profit_oos := wr_current_oos * (V_eval - current_ssp_bid)]
prod[, current_revenue_oos := wr_current_oos * V_eval]
prod[, rec_profit_oos := wr_rec_train * (V_eval - recommended_ssp_bid)]
prod[, rec_revenue_oos := wr_rec_train * V_eval]

# 汇总（加权）
eval_dt <- prod[!is.na(wr_current_oos) & !is.na(wr_rec_train)]
summary <- eval_dt[, .(
  n_keys = .N,
  total_weight = sum(weight, na.rm = TRUE),
  current_profit = sum(current_profit_oos * weight, na.rm = TRUE),
  rec_profit = sum(rec_profit_oos * weight, na.rm = TRUE),
  current_revenue = sum(current_revenue_oos * weight, na.rm = TRUE),
  rec_revenue = sum(rec_revenue_oos * weight, na.rm = TRUE),
  current_wr = weighted.mean(wr_current_oos, weight, na.rm = TRUE),
  rec_wr = weighted.mean(wr_rec_train, weight, na.rm = TRUE),
  avg_price_ratio = weighted.mean(recommended_ssp_bid / pmax(current_ssp_bid, 1), weight, na.rm = TRUE)
)]
summary[, profit_uplift := rec_profit - current_profit]
summary[, revenue_uplift := rec_revenue - current_revenue]
summary[, wr_change := rec_wr - current_wr]
summary[, profit_uplift_pct := 100 * profit_uplift / abs(current_profit)]
summary[, revenue_uplift_pct := 100 * revenue_uplift / abs(current_revenue)]

fwrite(summary, file.path(OUTPUT_DIR, "oos_evaluation_summary.csv"))
message("\n=== OOS 评估汇总 ===")
print(summary, row.names = FALSE)

# 门禁
pass_profit  <- summary$rec_profit >= summary$current_profit
pass_revenue <- summary$revenue_uplift_pct >= 0
pass_wr      <- abs(summary$wr_change) <= 0.05

message("\n=== 离线门禁 ===")
message(sprintf("利润不恶化: %s", ifelse(pass_profit, "通过", "不通过")))
message(sprintf("收入 uplift >= 0%%: %s", ifelse(pass_revenue, "通过", "不通过")))
message(sprintf("赢价率变化绝对值 <= 5%%: %s", ifelse(pass_wr, "通过", "不通过")))

if (pass_profit & pass_revenue & pass_wr) {
  message("✅ 离线门禁通过，可考虑小流量 A/B 实验")
} else {
  message("❌ 离线门禁未通过，不建议上线")
}
message(sprintf("\n输出: %s", file.path(OUTPUT_DIR, "oos_evaluation_summary.csv")))
