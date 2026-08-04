# ============================================================
#  比较 Scheme 1 与 Scheme 2 的输出
#
#  用法：
#    Rscript compare_schemes.R [dsp_id]
#
#  默认读取：
#    output_all/optimization_v6_scheme1_dsp616/lookup_table_v6_spark_cluster.csv
#    output_all/optimization_v6_scheme2_dsp616/lookup_table_v6_spark_cluster.csv
#    以及对应 prod/TARGET_DATE 下的生产表
# ============================================================

library(data.table)

args <- commandArgs(trailingOnly = TRUE)
DSP_ID <- if (length(args) >= 1) args[1] else "616"
OOS_DATE <- if (length(args) >= 2) args[2] else "20260716"

SCHEME1_DIR <- file.path("output_all", sprintf("optimization_v6_scheme1_dsp%s", DSP_ID))
SCHEME2_DIR <- file.path("output_all", sprintf("optimization_v6_scheme2_dsp%s", DSP_ID))

read_lookup <- function(dir) {
  path <- file.path(dir, "lookup_table_v6_spark_cluster.csv")
  if (!file.exists(path)) return(NULL)
  fread(path, encoding = "UTF-8")
}

read_prod <- function(dir) {
  path <- file.path(dir, "prod", OOS_DATE, "lookup_table_v6_spark_cluster_prod.csv")
  if (!file.exists(path)) return(NULL)
  fread(path, encoding = "UTF-8")
}

summarize <- function(dt, name) {
  if (is.null(dt) || nrow(dt) == 0) {
    return(data.table(
      scheme = name,
      rows = 0L,
      total_uplift = NA_real_,
      pct_positive = NA_real_,
      avg_z = NA_real_,
      pct_reliable = NA_real_,
      pct_cautious = NA_real_,
      pct_stable = NA_real_,
      pct_moderate = NA_real_,
      pct_unstable = NA_real_,
      pct_shrunk = NA_real_
    ))
  }
  # 统一列名
  if ("提升z值" %in% names(dt)) setnames(dt, "提升z值", "z_val")
  if ("holdout提升_总量" %in% names(dt)) setnames(dt, "holdout提升_总量", "expected_uplift")
  if ("可靠性等级" %in% names(dt)) setnames(dt, "可靠性等级", "reliability_cn")

  dt[, z_val := as.numeric(z_val)]
  dt[, expected_uplift := as.numeric(expected_uplift)]

  data.table(
    scheme = name,
    rows = nrow(dt),
    total_uplift = sum(dt$expected_uplift, na.rm = TRUE),
    pct_positive = mean(dt$expected_uplift > 0, na.rm = TRUE),
    avg_z = mean(dt$z_val, na.rm = TRUE),
    pct_reliable = mean(dt$reliability_cn == "可靠", na.rm = TRUE),
    pct_cautious = mean(dt$reliability_cn == "谨慎", na.rm = TRUE),
    pct_stable = mean(dt$v6_stability_flag == "stable", na.rm = TRUE),
    pct_moderate = mean(dt$v6_stability_flag == "moderate", na.rm = TRUE),
    pct_unstable = mean(dt$v6_stability_flag == "unstable", na.rm = TRUE),
    pct_shrunk = if ("shrunk_from_parent" %in% names(dt))
      mean(dt$shrunk_from_parent != "none", na.rm = TRUE) else 0
  )
}

summarize_prod <- function(dt, name) {
  if (is.null(dt) || nrow(dt) == 0) {
    return(data.table(scheme = name, prod_rows = 0L, prod_uplift = NA_real_,
                      avg_rec_price = NA_real_, avg_alpha = NA_real_))
  }
  data.table(
    scheme = name,
    prod_rows = nrow(dt),
    prod_uplift = sum(dt$expected_uplift, na.rm = TRUE),
    avg_rec_price = mean(dt$recommended_ssp_bid, na.rm = TRUE),
    avg_alpha = mean(dt$alpha, na.rm = TRUE)
  )
}

message("── 读取 Scheme 1 输出 ──")
lt1 <- read_lookup(SCHEME1_DIR)
prod1 <- read_prod(SCHEME1_DIR)

message("── 读取 Scheme 2 输出 ──")
lt2 <- read_lookup(SCHEME2_DIR)
prod2 <- read_prod(SCHEME2_DIR)

summary_lt <- rbindlist(list(
  summarize(lt1, "Scheme1_shortterm"),
  summarize(lt2, "Scheme2_mediumterm")
), use.names = TRUE, fill = TRUE)

summary_prod <- rbindlist(list(
  summarize_prod(prod1, "Scheme1_shortterm"),
  summarize_prod(prod2, "Scheme2_mediumterm")
), use.names = TRUE, fill = TRUE)

OUT_DIR <- file.path("output_all", "scheme_comparison", sprintf("dsp%s_%s", DSP_ID, OOS_DATE))
dir.create(OUT_DIR, showWarnings = FALSE, recursive = TRUE)

fwrite(summary_lt, file.path(OUT_DIR, "lookup_summary.csv"))
fwrite(summary_prod, file.path(OUT_DIR, "prod_summary.csv"))

message("\n=== 查找表级汇总 ===")
print(summary_lt, row.names = FALSE)

message("\n=== 生产表级汇总 ===")
print(summary_prod, row.names = FALSE)

message(sprintf("\n结果保存：%s", OUT_DIR))
