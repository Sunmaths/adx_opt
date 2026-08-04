# ============================================================
#  对比 Scheme 3（提价放量）与 Scheme 1（短期方案）在 OOS 上的表现
#
#  用法：
#    Rscript compare_scheme3_vs_scheme1.R
# ============================================================

library(data.table)

OOS_DATE    <- "20260726"
DSP_ID      <- "616"
REV_WEIGHT  <- "0.1"   # 当前生产默认 revenue_weight
SCHEME1_DIR <- file.path("output_all", "optimization_v6_scheme1_dsp616", "prod", OOS_DATE)
SCHEME3_DIR <- file.path("output_all", "optimization_v6_scheme3_dsp616", paste0("revenue_weight_", REV_WEIGHT), "prod", OOS_DATE)
SCHEME3_FALLBACK_DIR <- file.path("output_all", "optimization_v6_scheme3_dsp616", "prod", OOS_DATE)
GRID_CSV    <- file.path("output_all", "optimization_v6_scheme3_dsp616", "revenue_weight_grid_summary.csv")

read_prod <- function(path, name) {
  if (!file.exists(path)) {
    message(sprintf("%s not found: %s", name, path))
    return(NULL)
  }
  dt <- fread(path, encoding = "UTF-8")
  message(sprintf("%s rows: %d", name, nrow(dt)))
  dt
}

summarize <- function(dt, name) {
  if (is.null(dt) || nrow(dt) == 0) {
    return(data.table(
      scheme = name,
      prod_rows = 0L,
      total_expected_uplift = NA_real_,
      avg_rec_price = NA_real_,
      avg_model_price = NA_real_,
      avg_current_price = NA_real_,
      avg_bid_uplift_ratio = NA_real_,
      avg_alpha = NA_real_,
      avg_max_change_ratio = NA_real_,
      avg_z = NA_real_,
      avg_n_oos = NA_real_,
      pct_reliable = NA_real_,
      pct_cautious = NA_real_,
      pct_stable = NA_real_,
      pct_moderate = NA_real_,
      pct_unstable = NA_real_,
      pct_eff_rev_capped = NA_real_,
      pct_price_capped = NA_real_
    ))
  }
  res <- data.table(
    scheme = name,
    prod_rows = nrow(dt),
    total_expected_uplift = sum(dt$expected_uplift, na.rm = TRUE),
    avg_rec_price = mean(dt$recommended_ssp_bid, na.rm = TRUE),
    avg_model_price = mean(dt$model_ssp_bid, na.rm = TRUE),
    avg_current_price = mean(dt$current_ssp_bid, na.rm = TRUE),
    avg_alpha = mean(dt$alpha, na.rm = TRUE),
    avg_max_change_ratio = mean(dt$max_change_ratio, na.rm = TRUE),
    avg_z = mean(dt$z_val, na.rm = TRUE),
    avg_n_oos = mean(dt$n_oos, na.rm = TRUE),
    pct_reliable = mean(dt$reliability == "reliable", na.rm = TRUE),
    pct_cautious = mean(dt$reliability == "cautious", na.rm = TRUE),
    pct_stable = mean(dt$stability_flag == "stable", na.rm = TRUE),
    pct_moderate = mean(dt$stability_flag == "moderate", na.rm = TRUE),
    pct_unstable = mean(dt$stability_flag == "unstable", na.rm = TRUE),
    pct_eff_rev_capped = mean(dt$eff_rev_capped, na.rm = TRUE),
    pct_price_capped = mean(dt$price_capped, na.rm = TRUE),
    pct_raise = if ("direction" %in% names(dt)) mean(dt$direction == "raise", na.rm = TRUE) else NA_real_,
    pct_lower = if ("direction" %in% names(dt)) mean(dt$direction == "lower", na.rm = TRUE) else NA_real_,
    pct_same  = if ("direction" %in% names(dt)) mean(dt$direction == "same", na.rm = TRUE) else NA_real_
  )
  if ("direction" %in% names(dt)) {
    res[, pct_raise := mean(dt$direction == "raise", na.rm = TRUE)]
    res[, pct_lower := mean(dt$direction == "lower", na.rm = TRUE)]
    res[, pct_same  := mean(dt$direction == "same", na.rm = TRUE)]
  }
  res
}

message("── 读取生产表 ──")
scheme1_dt <- read_prod(file.path(SCHEME1_DIR, "lookup_table_v6_spark_cluster_prod.csv"), "Scheme 1")
scheme3_dt <- read_prod(file.path(SCHEME3_DIR, "lookup_table_v6_spark_cluster_prod.csv"), paste0("Scheme 3 revenue_weight=", REV_WEIGHT))
if (is.null(scheme3_dt)) {
  scheme3_dt <- read_prod(file.path(SCHEME3_FALLBACK_DIR, "lookup_table_v6_spark_cluster_prod.csv"), paste0("Scheme 3 revenue_weight=", REV_WEIGHT, " (fallback)"))
}

summary_dt <- rbindlist(list(
  summarize(scheme1_dt, "Scheme1_shortterm"),
  summarize(scheme3_dt, paste0("Scheme3_revenue_weight_", REV_WEIGHT))
), use.names = TRUE, fill = TRUE)

OUT_DIR <- file.path("output_all", "scheme_comparison", sprintf("dsp%s_%s_scheme3", DSP_ID, OOS_DATE))
dir.create(OUT_DIR, showWarnings = FALSE, recursive = TRUE)

fwrite(summary_dt, file.path(OUT_DIR, "scheme3_vs_scheme1_summary.csv"))

message("\n=== Scheme 1 vs Scheme 3（生产表）===")
print(summary_dt, row.names = FALSE)

# 读取 revenue_weight grid summary
if (file.exists(GRID_CSV)) {
  grid_dt <- fread(GRID_CSV)
  message("\n=== Scheme 3 revenue_weight grid OOS uplift ===")
  print(grid_dt, row.names = FALSE)
  fwrite(grid_dt, file.path(OUT_DIR, "scheme3_revenue_weight_grid.csv"))
}

message(sprintf("\n结果保存：%s", OUT_DIR))
