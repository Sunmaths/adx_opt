# ============================================================
#  对比基线 V6 与短期方案（Scheme 1）在 20260717 评估日的生产表
#
#  用法：
#    Rscript compare_baseline_vs_scheme1_0717.R
# ============================================================

library(data.table)

EVAL_DATE <- "20260717"
DSP_ID    <- "616"

BASELINE_CSV <- file.path(
  "output_all", "optimization_v6_spark_cluster", "prod", EVAL_DATE,
  "lookup_table_v6_spark_cluster_prod.csv"
)

SCHEME1_CSV <- file.path(
  "output_all", "optimization_v6_scheme1_dsp616_0717", "prod", EVAL_DATE,
  "lookup_table_v6_spark_cluster_prod.csv"
)

read_prod <- function(path, name, filter_dsp_id = NULL) {
  if (!file.exists(path)) {
    message(sprintf("%s not found: %s", name, path))
    return(NULL)
  }
  dt <- fread(path, encoding = "UTF-8")
  if (!is.null(filter_dsp_id)) {
    dt <- dt[dsp_id == filter_dsp_id]
  }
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
  total_n_oos <- sum(dt$n_oos, na.rm = TRUE)
  data.table(
    scheme = name,
    prod_rows = nrow(dt),
    total_expected_uplift = sum(dt$expected_uplift, na.rm = TRUE),
    total_n_oos = total_n_oos,
    per_request_uplift = if (total_n_oos > 0) sum(dt$expected_uplift, na.rm = TRUE) / total_n_oos else NA_real_,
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
    pct_price_capped = mean(dt$price_capped, na.rm = TRUE)
  )
}

message("── 读取生产表 ──")
baseline_dt <- read_prod(BASELINE_CSV, "Baseline V6", filter_dsp_id = 616L)
scheme1_dt  <- read_prod(SCHEME1_CSV,  "Scheme 1 short-term")

summary_dt <- rbindlist(list(
  summarize(baseline_dt, "Baseline_V6"),
  summarize(scheme1_dt, "Scheme1_shortterm")
), use.names = TRUE, fill = TRUE)

OUT_DIR <- file.path("output_all", "scheme_comparison", sprintf("dsp%s_%s", DSP_ID, EVAL_DATE))
dir.create(OUT_DIR, showWarnings = FALSE, recursive = TRUE)

fwrite(summary_dt, file.path(OUT_DIR, "baseline_vs_scheme1_summary.csv"))

message("\n=== 基线 V6 vs 短期方案（生产表）===")
print(summary_dt, row.names = FALSE)

message(sprintf("\n结果保存：%s", OUT_DIR))
