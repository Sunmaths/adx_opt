# ============================================================
#  汇总 Scheme 4 revenue_weight grid 在 OOS 20260728 上的表现
#
#  用法：
#    Rscript compare_scheme4_grid.R
# ============================================================

library(data.table)

DSP_ID   <- "616"
OOS_DATE <- "20260728"
BASE_DIR <- file.path("output_all", paste0("optimization_v6_scheme4_dsp", DSP_ID))
SUMMARY_CSV <- file.path(BASE_DIR, "revenue_weight_grid_summary.csv")

OUT_DIR <- file.path("output_all", "scheme_comparison", sprintf("dsp%s_%s_scheme4_grid", DSP_ID, OOS_DATE))
dir.create(OUT_DIR, showWarnings = FALSE, recursive = TRUE)

read_prod <- function(rw) {
  path <- file.path(BASE_DIR, paste0("revenue_weight_", rw), "prod", OOS_DATE,
                    "lookup_table_v6_spark_cluster_prod.csv")
  if (!file.exists(path)) return(NULL)
  dt <- fread(path, encoding = "UTF-8")
  dt[, revenue_weight := rw]
  dt
}

weights <- c("0.1", "0.3", "0.7", "0.9")
prod_list <- lapply(weights, read_prod)
names(prod_list) <- weights

summarize <- function(dt, rw) {
  if (is.null(dt) || nrow(dt) == 0) {
    return(data.table(
      revenue_weight = rw,
      prod_rows = 0L,
      total_expected_uplift = NA_real_,
      avg_rec_price = NA_real_,
      avg_model_price = NA_real_,
      avg_current_price = NA_real_,
      avg_eff_rev = NA_real_,
      avg_alpha = NA_real_,
      avg_z = NA_real_,
      avg_n_oos = NA_real_,
      pct_reliable = NA_real_,
      pct_cautious = NA_real_,
      pct_stable = NA_real_,
      pct_moderate = NA_real_,
      pct_raise = NA_real_,
      pct_lower = NA_real_,
      pct_same = NA_real_
    ))
  }
  data.table(
    revenue_weight = rw,
    prod_rows = nrow(dt),
    total_expected_uplift = sum(dt$expected_uplift, na.rm = TRUE),
    avg_rec_price = mean(dt$recommended_ssp_bid, na.rm = TRUE),
    avg_model_price = mean(dt$model_ssp_bid, na.rm = TRUE),
    avg_current_price = mean(dt$current_ssp_bid, na.rm = TRUE),
    avg_eff_rev = mean(dt$eff_rev, na.rm = TRUE),
    avg_alpha = mean(dt$alpha, na.rm = TRUE),
    avg_z = mean(dt$z_val, na.rm = TRUE),
    avg_n_oos = mean(dt$n_oos, na.rm = TRUE),
    pct_reliable = mean(dt$reliability == "reliable", na.rm = TRUE),
    pct_cautious = mean(dt$reliability == "cautious", na.rm = TRUE),
    pct_stable = mean(dt$stability_flag == "stable", na.rm = TRUE),
    pct_moderate = mean(dt$stability_flag == "moderate", na.rm = TRUE),
    pct_raise = if ("direction" %in% names(dt)) mean(dt$direction == "raise", na.rm = TRUE) else NA_real_,
    pct_lower = if ("direction" %in% names(dt)) mean(dt$direction == "lower", na.rm = TRUE) else NA_real_,
    pct_same  = if ("direction" %in% names(dt)) mean(dt$direction == "same", na.rm = TRUE) else NA_real_
  )
}

summary_dt <- rbindlist(lapply(weights, function(w) summarize(prod_list[[w]], w)), use.names = TRUE)

if (file.exists(SUMMARY_CSV)) {
  grid_dt <- fread(SUMMARY_CSV)
  summary_dt[, revenue_weight := as.character(revenue_weight)]
  grid_dt[, revenue_weight := as.character(revenue_weight)]
  summary_dt <- grid_dt[summary_dt, on = .(revenue_weight)]
}

fwrite(summary_dt, file.path(OUT_DIR, "scheme4_grid_summary.csv"))

message("=== Scheme 4 revenue_weight grid (OOS 20260728) ===")
print(summary_dt, row.names = FALSE)

message(sprintf("\n结果保存：%s", OUT_DIR))
