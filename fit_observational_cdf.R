# ============================================================
#  用观察性数据拟合 win-rate CDF（Beta 收缩 + isotonic）
#
#  用法：
#    Rscript fit_observational_cdf.R [coverage_raw_path] [coverage_report_path] [output_dir]
#
#  默认：
#    coverage_raw_path   = output_all/optimization_v6_observational_pdf/coverage_raw.csv
#    coverage_report_path = output_all/optimization_v6_observational_pdf/segment_coverage_report.csv
#    output_dir          = output_all/optimization_v6_observational_pdf/
# ============================================================

library(data.table)

args <- commandArgs(trailingOnly = TRUE)
RAW_PATH    <- if (length(args) >= 1) args[1] else "output_all/optimization_v6_observational_pdf/coverage_raw.csv"
REPORT_PATH <- if (length(args) >= 2) args[2] else "output_all/optimization_v6_observational_pdf/segment_coverage_report.csv"
OUTPUT_DIR  <- if (length(args) >= 3) args[3] else "output_all/optimization_v6_observational_pdf"

BETA_K   <- as.numeric(Sys.getenv("OBS_BETA_K", "30"))
GRID_N   <- as.integer(Sys.getenv("OBS_GRID_N", "201"))
MIN_N    <- as.integer(Sys.getenv("OBS_MIN_N", "50"))

beta_shrink <- function(wins, n, p0, k = BETA_K) {
  (wins + p0 * k) / (n + k)
}

fit_isotonic_cdf <- function(ssp_pts, wr_pts, grid_n = GRID_N) {
  ord <- order(ssp_pts)
  x <- ssp_pts[ord]
  y <- pmin(pmax(wr_pts[ord], 0), 1)
  iso <- isoreg(x, y)
  lo <- min(x)
  hi <- max(x)
  if (lo >= hi) {
    return(data.table(ssp = x, win_rate = y))
  }
  grid_x <- seq(lo, hi, length.out = grid_n)
  grid_y <- approx(x, iso$yf, xout = grid_x, method = "constant", f = 0, rule = 2)$y
  data.table(ssp = grid_x, win_rate = pmin(pmax(grid_y, 0), 1))
}

dir.create(OUTPUT_DIR, showWarnings = FALSE, recursive = TRUE)

message("读取数据 ...")
cov <- fread(RAW_PATH, encoding = "UTF-8")
num_cols <- c("dsp_id", "fandian_ratio", "ssp_bid_round", "n_requests", "n_wins", "sum_effective_revenue", "sample_rate")
for (col in num_cols) {
  if (col %in% names(cov)) cov[, (col) := as.numeric(get(col))]
}
cov <- cov[!is.na(n_requests) & !is.na(n_wins) & !is.na(ssp_bid_round)]
seg_report <- fread(REPORT_PATH, encoding = "UTF-8")
seg_cols <- c("dsp_id", "os_label", "pkg_name", "hour_group", "fandian_ratio")

# 只保留有训练价值的 segment
use_seg <- seg_report[coverage_class %in% c("sufficient", "moderate") & n_requests >= MIN_N, ..seg_cols]
setkeyv(use_seg, seg_cols)
setkeyv(cov, seg_cols)
cov_fit <- cov[use_seg, nomatch = 0]

# 全局 prior
p0_global <- cov_fit[, sum(n_wins, na.rm = TRUE) / sum(n_requests, na.rm = TRUE)]

message(sprintf("拟合 %d 个 segment 的 CDF ...", uniqueN(cov_fit[, ..seg_cols])))
fit_list <- cov_fit[, {
  n <- sum(n_requests)
  w <- sum(n_wins)
  p0 <- if (n > 0) w / n else p0_global
  wr <- beta_shrink(n_wins, n_requests, p0, BETA_K)
  cdf <- fit_isotonic_cdf(ssp_bid_round, wr, GRID_N)
  # 补充端点：低于历史最低出价 → win_rate 外推到 0（保守）
  if (min(ssp_bid_round) > 0) {
    lo_pt <- data.table(ssp = 0, win_rate = 0)
  } else {
    lo_pt <- data.table(ssp = numeric(0), win_rate = numeric(0))
  }
  hi_val <- max(1, max(ssp_bid_round) * 1.01)
  hi_pt <- data.table(ssp = hi_val, win_rate = 1)
  .(cdf = list(rbind(lo_pt, cdf, hi_pt, use.names = TRUE)))
}, by = seg_cols]

fitted <- rbindlist(fit_list$cdf, idcol = "seg_idx")
seg_idx_map <- fit_list[, ..seg_cols][, seg_idx := .I]
fitted <- merge(fitted, seg_idx_map, by = "seg_idx")
fitted[, seg_idx := NULL]
setcolorder(fitted, c(seg_cols, "ssp", "win_rate"))
setorder(fitted, dsp_id, os_label, pkg_name, hour_group, fandian_ratio, ssp)

# 强制单调非降（数值误差）
fitted[, win_rate := cummax(win_rate), by = seg_cols]

fwrite(fitted, file.path(OUTPUT_DIR, "fitted_cdf.csv"), row.names = FALSE)
message(sprintf("已写入 fitted_cdf.csv，共 %d 行", nrow(fitted)))

# 每个 segment 的 CDF 端点摘要
cdf_summary <- fitted[, .(
  ssp_min = min(ssp),
  ssp_max = max(ssp),
  wr_min  = win_rate[which.min(ssp)],
  wr_max  = win_rate[which.max(ssp)]
), by = seg_cols]
fwrite(cdf_summary, file.path(OUTPUT_DIR, "fitted_cdf_summary.csv"), row.names = FALSE)
message("✅ 完成")
