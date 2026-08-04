# ============================================================
#  对比 Scheme 1、Scheme 2 与长期 CatBoost 方案
#
#  用法：
#    Rscript compare_longterm.R [dsp_id] [oos_date]
# ============================================================

library(data.table)

args <- commandArgs(trailingOnly = TRUE)
DSP_ID   <- if (length(args) >= 1) args[1] else "616"
OOS_DATE <- if (length(args) >= 2) args[2] else "20260716"

SCHEME1_DIR <- file.path("output_all", sprintf("optimization_v6_scheme1_dsp%s", DSP_ID))
SCHEME2_DIR <- file.path("output_all", sprintf("optimization_v6_scheme2_dsp%s", DSP_ID))
LONG_DIR    <- file.path("output_all", sprintf("optimization_v6_longterm_dsp%s", DSP_ID))

read_lookup <- function(dir) {
  path <- file.path(dir, "lookup_table_v6_spark_cluster.csv")
  if (!file.exists(path)) return(NULL)
  fread(path, encoding = "UTF-8")
}

read_prod <- function(dir, fname = "lookup_table_v6_spark_cluster_prod.csv") {
  path <- file.path(dir, "prod", OOS_DATE, fname)
  if (!file.exists(path)) return(NULL)
  fread(path, encoding = "UTF-8")
}

read_long_raw <- function(dir) {
  path <- file.path(dir, "lookup_table_v6_longterm_raw.csv")
  if (!file.exists(path)) return(NULL)
  fread(path, encoding = "UTF-8")
}

read_long_prod <- function(dir) {
  path <- file.path(dir, "prod", OOS_DATE, "lookup_table_v6_longterm_prod.csv")
  if (!file.exists(path)) return(NULL)
  fread(path, encoding = "UTF-8")
}

read_long_oos <- function(dir) {
  path <- file.path(dir, "oos_summary.csv")
  if (!file.exists(path)) return(NULL)
  fread(path)
}

summarize_scheme <- function(dt, name) {
  if (is.null(dt) || nrow(dt) == 0) {
    return(data.table(
      scheme = name,
      lookup_rows = 0L,
      total_uplift = NA_real_,
      per_request_uplift = NA_real_,
      pct_positive = NA_real_,
      avg_z = NA_real_,
      pct_reliable = NA_real_,
      pct_cautious = NA_real_,
      pct_stable = NA_real_,
      pct_moderate = NA_real_,
      pct_unstable = NA_real_
    ))
  }
  if ("提升z值" %in% names(dt)) setnames(dt, "提升z值", "z_val")
  if ("holdout提升_总量" %in% names(dt)) setnames(dt, "holdout提升_总量", "expected_uplift")
  if ("可靠性等级" %in% names(dt)) setnames(dt, "可靠性等级", "reliability_cn")

  dt[, z_val := as.numeric(z_val)]
  dt[, expected_uplift := as.numeric(expected_uplift)]
  total_uplift <- sum(dt$expected_uplift, na.rm = TRUE)
  n_requests <- sum(dt$n_holdout, na.rm = TRUE)

  data.table(
    scheme = name,
    lookup_rows = nrow(dt),
    total_uplift = total_uplift,
    per_request_uplift = if (n_requests > 0) total_uplift / n_requests else NA_real_,
    pct_positive = mean(dt$expected_uplift > 0, na.rm = TRUE),
    avg_z = mean(dt$z_val, na.rm = TRUE),
    pct_reliable = mean(dt$reliability_cn == "可靠", na.rm = TRUE),
    pct_cautious = mean(dt$reliability_cn == "谨慎", na.rm = TRUE),
    pct_stable = mean(dt$v6_stability_flag == "stable", na.rm = TRUE),
    pct_moderate = mean(dt$v6_stability_flag == "moderate", na.rm = TRUE),
    pct_unstable = mean(dt$v6_stability_flag == "unstable", na.rm = TRUE)
  )
}

summarize_prod <- function(dt, name) {
  if (is.null(dt) || nrow(dt) == 0) {
    return(data.table(scheme = name, prod_rows = 0L, avg_rec_price = NA_real_))
  }
  data.table(
    scheme = name,
    prod_rows = nrow(dt),
    avg_rec_price = mean(dt$recommended_ssp_bid, na.rm = TRUE)
  )
}

summarize_long <- function(dt, name) {
  if (is.null(dt) || nrow(dt) == 0) {
    return(data.table(
      scheme = name,
      lookup_rows = 0L,
      total_uplift = NA_real_,
      per_request_uplift = NA_real_,
      model_wr_at_opt = NA_real_,
      cur_wr = NA_real_,
      cur_profit_req = NA_real_,
      opt_profit_req = NA_real_
    ))
  }
  total_uplift <- dt$total_uplift[1]
  n_sample <- dt$n[1]
  n_total <- dt$oos_total_n[1]
  data.table(
    scheme = name,
    lookup_rows = NA_integer_,
    total_uplift = total_uplift * (n_total / n_sample),  # 扩样到全量
    per_request_uplift = dt$uplift_req[1],
    model_wr_at_opt = dt$model_wr_at_opt[1],
    cur_wr = dt$cur_wr[1],
    cur_profit_req = dt$cur_profit_req[1],
    opt_profit_req = dt$opt_profit_req[1]
  )
}

message("── 读取各方案输出 ──")
lt1 <- read_lookup(SCHEME1_DIR)
prod1 <- read_prod(SCHEME1_DIR)
lt2 <- read_lookup(SCHEME2_DIR)
prod2 <- read_prod(SCHEME2_DIR)
long_raw <- read_long_raw(LONG_DIR)
long_prod <- read_long_prod(LONG_DIR)
long_oos <- read_long_oos(LONG_DIR)

summary_lt <- rbindlist(list(
  summarize_scheme(lt1, "Scheme1_shortterm"),
  summarize_scheme(lt2, "Scheme2_mediumterm"),
  summarize_long(long_oos, "LongTerm_CatBoost")
), use.names = TRUE, fill = TRUE)

summary_prod <- rbindlist(list(
  summarize_prod(prod1, "Scheme1_shortterm"),
  summarize_prod(prod2, "Scheme2_mediumterm"),
  summarize_prod(long_prod, "LongTerm_CatBoost")
), use.names = TRUE, fill = TRUE)

OUT_DIR <- file.path("output_all", "scheme_comparison", sprintf("dsp%s_%s", DSP_ID, OOS_DATE))
dir.create(OUT_DIR, showWarnings = FALSE, recursive = TRUE)

fwrite(summary_lt, file.path(OUT_DIR, "lookup_and_oos_summary.csv"))
fwrite(summary_prod, file.path(OUT_DIR, "prod_summary.csv"))

message("\n=== 查找表 / OOS 汇总 ===")
print(summary_lt, row.names = FALSE)

message("\n=== 生产表汇总 ===")
print(summary_prod, row.names = FALSE)

message(sprintf("\n结果保存：%s", OUT_DIR))
