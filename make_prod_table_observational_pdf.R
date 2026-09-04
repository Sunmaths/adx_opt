# ============================================================
#  基于观察性 CDF 生成 Scheme3-key 对齐的候选生产表
#
#  优化目标：在利润不低于当前价期望利润的约束下，最大化期望收入。
#    max  V * F(ssp)
#    s.t. (V - ssp) * F(ssp) >= PROFIT_FLOOR_REL * current_profit
#         ssp <= V * PROFIT_SAFETY_FACTOR
#         ssp in [current*(1-CAP_MAX), current*(1+CAP_MAX)]
#
#  用法：
#    Rscript make_prod_table_observational_pdf.R \
#      [fitted_cdf_path] [coverage_report_path] [scheme3_minimal_path] [output_dir] [prod_date]
# ============================================================

library(data.table)

args <- commandArgs(trailingOnly = TRUE)
CDF_PATH     <- if (length(args) >= 1) args[1] else "output_all/optimization_v6_observational_pdf/fitted_cdf.csv"
REPORT_PATH  <- if (length(args) >= 2) args[2] else "output_all/optimization_v6_observational_pdf/segment_coverage_report.csv"
SCHEME3_PATH <- if (length(args) >= 3) args[3] else "output_all/optimization_v6_scheme3_dsp616/prod/20260809/lookup_table_v6_spark_cluster_prod_minimal.csv"
OUTPUT_DIR   <- if (length(args) >= 4) args[4] else "output_all/optimization_v6_observational_pdf"
PROD_DATE    <- if (length(args) >= 5) args[5] else format(Sys.Date(), "%Y%m%d")

DSP_REP              <- Sys.getenv("OBS_DSP_REP", "mid")
if (!(DSP_REP %in% c("lo", "mid", "hi"))) DSP_REP <- "mid"
CAP_MAX              <- as.numeric(Sys.getenv("OBS_CAP_MAX", "0.15"))
ALLOW_LOWER          <- as.logical(Sys.getenv("OBS_ALLOW_LOWER", "TRUE"))
PROFIT_SAFETY_FACTOR <- as.numeric(Sys.getenv("OBS_PROFIT_SAFETY_FACTOR", "0.95"))
PROFIT_FLOOR_REL     <- as.numeric(Sys.getenv("OBS_PROFIT_FLOOR_REL", "1.00"))
REVENUE_FLOOR_REL    <- as.numeric(Sys.getenv("OBS_REVENUE_FLOOR_REL", "1.00"))
GRID_N               <- as.integer(Sys.getenv("OBS_GRID_N", "401"))

seg_cols <- c("dsp_id", "os_label", "pkg_name", "hour_group", "fandian_ratio")

dir.create(OUTPUT_DIR, showWarnings = FALSE, recursive = TRUE)

message("读取 CDF / coverage / Scheme3 ...")
cdf <- fread(CDF_PATH, encoding = "UTF-8")
num_cols <- c("dsp_id", "fandian_ratio", "ssp", "win_rate")
for (col in num_cols) if (col %in% names(cdf)) cdf[, (col) := as.numeric(get(col))]
cdf <- cdf[!is.na(ssp) & !is.na(win_rate)]
setkeyv(cdf, seg_cols)

seg_report <- fread(REPORT_PATH, encoding = "UTF-8")
seg_report[, dsp_id := as.numeric(dsp_id)]
seg_report[, fandian_ratio := as.numeric(fandian_ratio)]

scheme3 <- fread(SCHEME3_PATH, encoding = "UTF-8")
setnames(scheme3, "recommended_ssp_bid", "current_ssp_bid")
scheme3[, dsp_id := as.numeric(dsp_id)]
scheme3[, fandian_ratio := as.numeric(fandian_ratio)]

seg_report[, has_cdf := coverage_class %in% c("sufficient", "moderate")]
scheme3 <- merge(scheme3,
                  seg_report[, .(dsp_id, os_label, pkg_name, hour_group, fandian_ratio, has_cdf)],
                  by = seg_cols, all.x = TRUE)
scheme3[, has_cdf := ifelse(is.na(has_cdf), FALSE, has_cdf)]

scheme3[, dsp_rep := switch(DSP_REP,
                            lo  = pmax(1, dsp_lo),
                            mid = pmax(1, (dsp_lo + dsp_hi) / 2),
                            hi  = pmax(1, dsp_hi))]
scheme3[, V := dsp_rep * (1 - fandian_ratio)]

# 工具函数：在 segment CDF 上查 win_rate
lookup_wr <- function(seg, b) {
  cdf_seg <- cdf[seg, nomatch = 0]
  if (nrow(cdf_seg) == 0) return(NA_real_)
  cdf_seg <- unique(cdf_seg, by = "ssp")
  if (nrow(cdf_seg) >= 2) {
    wr <- approx(cdf_seg$ssp, cdf_seg$win_rate, xout = b, method = "linear", rule = 2)$y
  } else {
    wr <- cdf_seg$win_rate[1]
  }
  pmin(pmax(wr, 0), 1)
}

# 为每个 key 生成候选网格、查 win_rate、按约束选最优
message("搜索收入最大且满足利润约束的出价 ...")
scheme3[, row_id := .I]
keys_opt <- scheme3[has_cdf == TRUE & is.finite(V) & V > 0]

rec_list <- list()
if (nrow(keys_opt) > 0) {
  for (i in seq_len(nrow(keys_opt))) {
    sc <- keys_opt[i]
    cur <- sc$current_ssp_bid
    seg <- sc[, ..seg_cols]
    cur_wr <- lookup_wr(seg, cur)
    if (is.na(cur_wr) || cur_wr <= 0) {
      rec_list[[i]] <- data.table(row_id = sc$row_id, opt_ssp = cur, opt_revenue = NA_real_, opt_profit = NA_real_, current_profit = NA_real_, current_revenue = NA_real_)
      next
    }
    current_profit <- (sc$V - cur) * cur_wr
    profit_floor <- current_profit * PROFIT_FLOOR_REL

    b_lo <- if (ALLOW_LOWER) pmax(0, cur * (1 - CAP_MAX)) else cur
    b_hi <- pmin(cur * (1 + CAP_MAX), sc$V * PROFIT_SAFETY_FACTOR)
    if (b_lo >= b_hi) {
      rec_list[[i]] <- data.table(row_id = sc$row_id, opt_ssp = cur, opt_revenue = cur_wr * sc$V,
                                  opt_profit = current_profit, current_profit = current_profit,
                                  current_revenue = cur_wr * sc$V)
      next
    }
    grid_b <- seq(b_lo, b_hi, length.out = GRID_N)
    wr_grid <- lookup_wr(seg, grid_b)
    ok <- !is.na(wr_grid) & wr_grid > 0
    grid_b <- grid_b[ok]
    wr_grid <- wr_grid[ok]
    if (length(grid_b) == 0) {
      rec_list[[i]] <- data.table(row_id = sc$row_id, opt_ssp = cur, opt_revenue = cur_wr * sc$V,
                                  opt_profit = current_profit, current_profit = current_profit,
                                  current_revenue = cur_wr * sc$V)
      next
    }
    profit_grid <- (sc$V - grid_b) * wr_grid
    revenue_grid <- sc$V * wr_grid
    current_revenue <- sc$V * cur_wr
    feasible <- profit_grid >= profit_floor & revenue_grid >= current_revenue * REVENUE_FLOOR_REL
    if (!any(feasible)) {
      # 没有可行解：保守地保持当前价
      rec_list[[i]] <- data.table(row_id = sc$row_id, opt_ssp = cur, opt_revenue = cur_wr * sc$V,
                                  opt_profit = current_profit, current_profit = current_profit,
                                  current_revenue = current_revenue)
      next
    }
    best <- which.max(revenue_grid[feasible])
    opt_b <- grid_b[feasible][best]
    rec_list[[i]] <- data.table(row_id = sc$row_id, opt_ssp = opt_b,
                                opt_revenue = revenue_grid[feasible][best],
                                opt_profit = profit_grid[feasible][best],
                                current_profit = current_profit,
                                current_revenue = current_revenue)
  }
  rec_dt <- rbindlist(rec_list)
  scheme3 <- merge(scheme3, rec_dt, by = "row_id", all.x = TRUE)
} else {
  scheme3[, c("opt_ssp", "opt_revenue", "opt_profit", "current_profit", "current_revenue") := NA_real_]
}

scheme3[is.na(opt_ssp), opt_ssp := current_ssp_bid]
scheme3[, recommended_ssp_bid := opt_ssp]
scheme3[!is.na(V) & V > 0, recommended_ssp_bid := pmin(recommended_ssp_bid, V * PROFIT_SAFETY_FACTOR)]

# 跨 tier cummax 单调性
scheme3[, order_idx := .I]
setorder(scheme3, os_label, pkg_name, hour_group, fandian_ratio, dsp_lo)
scheme3[, recommended_ssp_bid := cummax(recommended_ssp_bid), by = setdiff(seg_cols, "dsp_id")]
setorder(scheme3, order_idx)
scheme3[, order_idx := NULL]

scheme3[, recommended_ssp_bid := round(recommended_ssp_bid, 1)]
scheme3[, direction := fcase(
  recommended_ssp_bid > current_ssp_bid + 1e-6, "raise",
  recommended_ssp_bid < current_ssp_bid - 1e-6, "lower",
  default = "same"
)]

# 记录训练期 CDF 在当前价和推荐价的 win_rate，供线上实时校准用
scheme3[, train_wr_current := ifelse(V > current_ssp_bid + 1e-6,
                                     current_profit / (V - current_ssp_bid), NA_real_)]
scheme3[, train_wr_current := pmin(pmax(train_wr_current, 0), 1)]
scheme3[, train_wr_rec := ifelse(V > 0, opt_revenue / V, NA_real_)]
scheme3[, train_wr_rec := pmin(pmax(train_wr_rec, 0), 1)]

OUT_PROD <- file.path(OUTPUT_DIR, "prod", PROD_DATE)
dir.create(OUT_PROD, showWarnings = FALSE, recursive = TRUE)

out_minimal <- scheme3[, .(dsp_id, os_label, pkg_name, hour_group, fandian_ratio, dsp_lo, dsp_hi, recommended_ssp_bid)]
fwrite(out_minimal, file.path(OUT_PROD, "lookup_table_v6_spark_cluster_prod_minimal.csv"), row.names = FALSE)

out_full <- scheme3[, .(dsp_id, os_label, pkg_name, hour_group, fandian_ratio, dsp_lo, dsp_hi,
                       current_ssp_bid, recommended_ssp_bid, opt_ssp, V,
                       current_profit, opt_profit, opt_revenue, current_revenue,
                       train_wr_current, train_wr_rec,
                       has_cdf, direction, max_change_ratio = CAP_MAX)]
fwrite(out_full, file.path(OUT_PROD, "lookup_table_v6_observational_pdf_prod.csv"), row.names = FALSE)

summary_dt <- scheme3[, .(
  n_segments = .N,
  n_with_cdf = sum(has_cdf),
  total_current_price = sum(current_ssp_bid, na.rm = TRUE),
  total_rec_price = sum(recommended_ssp_bid, na.rm = TRUE),
  avg_current_price = mean(current_ssp_bid, na.rm = TRUE),
  avg_rec_price = mean(recommended_ssp_bid, na.rm = TRUE),
  avg_price_ratio = weighted.mean(recommended_ssp_bid / pmax(current_ssp_bid, 1), current_ssp_bid, na.rm = TRUE),
  n_raise = sum(direction == "raise"),
  n_lower = sum(direction == "lower"),
  n_same  = sum(direction == "same")
)]
fwrite(summary_dt, file.path(OUT_PROD, "prod_summary.csv"))

message("\n=== 生产表汇总 ===")
print(summary_dt, row.names = FALSE)
message(sprintf("\n输出目录: %s", OUT_PROD))
message("✅ 完成")
