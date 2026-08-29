# ============================================================
#  模拟“线上实时 scale 校准 + 动态切换”策略的 holdout 效果
#
#  逻辑：
#    1. 读取 online_policy.csv 和 OOS coverage_raw。
#    2. 对每个 segment 计算实时 scale = OOS 观测当前价 win_rate / 训练期期望 win_rate。
#    3. 对每 key：若 scale >= scale_threshold 则用推荐价，否则用当前价。
#    4. 用训练期 CDF 的 rec win_rate * scale 估计推荐价在 OOS 的 win_rate；
#       用 OOS 观测 win_rate 估计当前价 win_rate。
#    5. 按 segment 请求量加权汇总利润/收入/赢价率。
#
#  用法：
#    Rscript simulate_online_policy.R [policy_path] [fitted_cdf_path] [oos_raw_path] [output_dir]
# ============================================================

library(data.table)

args <- commandArgs(trailingOnly = TRUE)
POLICY_PATH <- if (length(args) >= 1) args[1] else "output_all/optimization_v6_observational_pdf/prod/20260815/online_policy.csv"
CDF_PATH    <- if (length(args) >= 2) args[2] else "output_all/optimization_v6_observational_pdf/fitted_cdf.csv"
OOS_PATH    <- if (length(args) >= 3) args[3] else "output_all/optimization_v6_observational_pdf/coverage_oos_20260815.csv"
OUTPUT_DIR  <- if (length(args) >= 4) args[4] else "output_all/optimization_v6_observational_pdf"

seg_cols <- c("dsp_id", "os_label", "pkg_name", "hour_group", "fandian_ratio")

MIN_SCALE <- as.numeric(Sys.getenv("OBS_MIN_SCALE", "0.50"))

dir.create(OUTPUT_DIR, showWarnings = FALSE, recursive = TRUE)

message("读取数据 ...")
policy <- fread(POLICY_PATH, encoding = "UTF-8")
policy[, dsp_id := as.numeric(dsp_id)]
policy[, fandian_ratio := as.numeric(fandian_ratio)]

cdf <- fread(CDF_PATH, encoding = "UTF-8")
for (col in c("dsp_id", "fandian_ratio", "ssp", "win_rate")) cdf[, (col) := as.numeric(get(col))]
cdf <- cdf[!is.na(ssp) & !is.na(win_rate)]
cdf <- unique(cdf, by = c(seg_cols, "ssp"))
setkeyv(cdf, seg_cols)

oos <- fread(OOS_PATH, encoding = "UTF-8")
for (col in c("dsp_id", "fandian_ratio", "ssp_bid_round", "n_requests", "n_wins", "sum_effective_revenue")) {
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

# 给 policy 合并 OOS segment V 和请求量，并分配权重
policy[, n_keys_in_seg := .N, by = seg_cols]
policy <- merge(policy, oos_seg[, c(seg_cols, "n_requests", "V_oos"), with = FALSE],
                by = seg_cols, all.x = TRUE)
setnames(policy, "n_requests", "n_requests_seg")
policy[, weight := n_requests_seg / pmax(n_keys_in_seg, 1)]
policy[is.na(weight), weight := 1]
policy[, V_eval := ifelse(is.finite(V_oos) & V_oos > 0, V_oos, V)]  # fallback 用训练期 V

# OOS 当前价最近桶的观测 win_rate
setkeyv(oos, c(seg_cols, "ssp_bid_round"))
policy[, ssp_nearest := round(current_ssp_bid)]
obs <- oos[policy[, c(seg_cols, "ssp_nearest"), with = FALSE], .(win_rate_oos),
           on = c(seg_cols, "ssp_bid_round" = "ssp_nearest"), roll = "nearest", nomatch = NA]
policy[, wr_current_oos := obs$win_rate_oos]

# 计算 segment-level 实时 scale（中位数更稳健）
policy[, raw_scale := wr_current_oos / pmax(train_wr_current, 1e-9)]
policy[, raw_scale := pmin(pmax(raw_scale, 0.01), 10)]
seg_scale <- policy[!is.na(raw_scale) & is.finite(raw_scale),
                    .(scale_seg = median(raw_scale, na.rm = TRUE)), by = seg_cols]
policy <- merge(policy, seg_scale, by = seg_cols, all.x = TRUE)
# 若 segment 无 scale，保守地设为 1
policy[is.na(scale_seg), scale_seg := 1.0]
# 极低 scale 直接不切换
policy[, scale_seg := pmax(scale_seg, MIN_SCALE)]

# 决策：scale >= threshold 才切换
policy[, use_rec := !is.na(scale_seg) & !is.na(scale_threshold) & scale_seg >= scale_threshold]
policy[, online_price := ifelse(use_rec, recommended_ssp_bid, current_ssp_bid)]

# 对切换的 key，用训练期 CDF 查推荐价 win_rate 并按 scale 校准
lookup_wr_cdf <- function(seg, b) {
  cdf_seg <- cdf[seg, nomatch = 0]
  if (nrow(cdf_seg) == 0) return(NA_real_)
  cdf_seg <- unique(cdf_seg, by = "ssp")
  wr <- if (nrow(cdf_seg) >= 2) {
    approx(cdf_seg$ssp, cdf_seg$win_rate, xout = b, method = "linear", rule = 2)$y
  } else {
    cdf_seg$win_rate[1]
  }
  pmin(pmax(wr, 0), 1)
}

policy[, wr_rec_calib := NA_real_]
for (j in seq_len(nrow(policy))) {
  if (!policy$use_rec[j]) next
  sc <- policy[j, ..seg_cols]
  b <- policy$recommended_ssp_bid[j]
  wr <- lookup_wr_cdf(sc, b)
  if (!is.na(wr)) policy$wr_rec_calib[j] <- pmin(pmax(wr * policy$scale_seg[j], 0), 1)
}

# 指标
policy[, current_profit_oos := wr_current_oos * (V_eval - current_ssp_bid)]
policy[, current_revenue_oos := wr_current_oos * V_eval]
policy[, online_profit_oos := ifelse(use_rec,
                                     wr_rec_calib * (V_eval - online_price),
                                     wr_current_oos * (V_eval - online_price))]
policy[, online_revenue_oos := ifelse(use_rec,
                                      wr_rec_calib * V_eval,
                                      wr_current_oos * V_eval)]
policy[, online_wr := ifelse(use_rec, wr_rec_calib, wr_current_oos)]

# 汇总
eval_dt <- policy[!is.na(wr_current_oos)]
summary <- eval_dt[, .(
  n_keys = .N,
  n_switch = sum(use_rec),
  total_weight = sum(weight, na.rm = TRUE),
  current_profit = sum(current_profit_oos * weight, na.rm = TRUE),
  online_profit = sum(online_profit_oos * weight, na.rm = TRUE),
  current_revenue = sum(current_revenue_oos * weight, na.rm = TRUE),
  online_revenue = sum(online_revenue_oos * weight, na.rm = TRUE),
  current_wr = weighted.mean(wr_current_oos, weight, na.rm = TRUE),
  online_wr = weighted.mean(online_wr, weight, na.rm = TRUE),
  avg_price_ratio = weighted.mean(online_price / pmax(current_ssp_bid, 1), weight, na.rm = TRUE)
)]
summary[, profit_uplift := online_profit - current_profit]
summary[, revenue_uplift := online_revenue - current_revenue]
summary[, wr_change := online_wr - current_wr]
summary[, profit_uplift_pct := 100 * profit_uplift / abs(current_profit)]
summary[, revenue_uplift_pct := 100 * revenue_uplift / abs(current_revenue)]

fwrite(summary, file.path(OUTPUT_DIR, "online_policy_simulation_summary.csv"))
fwrite(policy[, .(dsp_id, os_label, pkg_name, hour_group, fandian_ratio, dsp_lo, dsp_hi,
                  current_ssp_bid, recommended_ssp_bid, online_price, use_rec,
                  scale_seg, scale_threshold, wr_current_oos, wr_rec_calib)],
       file.path(OUTPUT_DIR, "online_policy_simulation_detail.csv"), row.names = FALSE)

message("\n=== 线上策略模拟汇总 ===")
print(summary, row.names = FALSE)

pass_profit  <- summary$online_profit >= summary$current_profit
pass_revenue <- summary$revenue_uplift_pct >= 0
pass_wr      <- abs(summary$wr_change) <= 0.05

message("\n=== 离线门禁 ===")
message(sprintf("利润不恶化: %s", ifelse(pass_profit, "通过", "不通过")))
message(sprintf("收入 uplift >= 0%%: %s", ifelse(pass_revenue, "通过", "不通过")))
message(sprintf("赢价率变化绝对值 <= 5%%: %s", ifelse(pass_wr, "通过", "不通过")))

if (pass_profit & pass_revenue & pass_wr) {
  message("✅ 策略通过门禁，可考虑小流量 A/B")
} else {
  message("❌ 策略未通过门禁")
}
message(sprintf("\n输出: %s", file.path(OUTPUT_DIR, "online_policy_simulation_summary.csv")))
