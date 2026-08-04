# ============================================================
#  重新评估 2026-07-16 线上效果（-1 兜底已按 control 处理）
# ============================================================
#
#  用法：
#    Rscript evaluate_postfix_20260716.R [date] [dsp_id]
# ============================================================

library(sparklyr)
library(dplyr)
library(data.table)

options(sparklyr.simple.errors = FALSE)

if (Sys.getenv("SPARK_HOME") == "") {
  Sys.setenv(SPARK_HOME = "/opt/cloudera/parcels/CDH-6.3.2-1.cdh6.3.2.p0.1605554/lib/spark")
}
if (Sys.getenv("YARN_CONF_DIR") == "") {
  Sys.setenv(YARN_CONF_DIR = "/opt/cloudera/parcels/CDH-6.3.2-1.cdh6.3.2.p0.1605554/lib/spark/conf/yarn-conf")
}
if (Sys.getenv("HADOOP_CONF_DIR") == "") {
  Sys.setenv(HADOOP_CONF_DIR = "/opt/cloudera/parcels/CDH-6.3.2-1.cdh6.3.2.p0.1605554/etc/hadoop")
}

args <- commandArgs(trailingOnly = TRUE)
DATE_VAL <- if (length(args) >= 1) args[1] else "20260716"
DSP_ID   <- if (length(args) >= 2) args[2] else "616"

OUTPUT_DIR <- file.path("output_all/online_effect", paste0("postfix_eval_", DATE_VAL, "_dsp", DSP_ID))
dir.create(OUTPUT_DIR, showWarnings = FALSE, recursive = TRUE)

conf <- spark_config()
conf$spark.master <- "yarn"
local_ips <- tryCatch(system("hostname -I", intern = TRUE), error = function(e) NULL)
if (is.null(local_ips) || length(local_ips) == 0) {
  local_ips <- tryCatch(system("ifconfig | grep -oE 'inet [0-9]+\\.[0-9]+\\.[0-9]+\\.[0-9]+' | awk '{print $2}' | grep -v '127\\.0\\.0\\.1'", intern = TRUE), error = function(e) NULL)
}
if (length(local_ips) > 0 && nchar(trimws(local_ips[1])) > 0) {
  conf$spark.driver.host <- strsplit(trimws(local_ips[1]), "\\s+")[[1]][1]
}
conf$spark.driver.bindAddress <- "0.0.0.0"
conf$spark.submit.deployMode <- "client"
conf$spark.driver.memory <- "4g"
conf$spark.driver.maxResultSize <- "1g"
conf$spark.executor.memory   <- "8g"
conf$spark.executor.cores    <- 4L
conf$spark.executor.instances <- 10L
conf$spark.sql.shuffle.partitions <- "100"
conf$spark.sql.catalogImplementation <- "hive"
conf$spark.serializer <- "org.apache.spark.serializer.KryoSerializer"
conf$spark.kryo.registrationRequired <- "false"
conf$spark.sql.adaptive.enabled <- "true"

sc <- spark_connect(master = conf$spark.master, config = conf)

# ── 1. 按 group 汇总（修复后：-1 与 control 同样使用 ssp_bid）
summary_sql <- sprintf("
  SELECT
    CAST(r.predict_fallback_reason AS STRING) AS fallback_reason,
    COUNT(*) AS requests,
    SUM(CASE WHEN i.logtype IS NULL THEN 0 ELSE 1 END) AS wins,
    AVG(CASE WHEN i.logtype IS NULL THEN 0 ELSE 1 END) AS win_rate,
    AVG(CAST(r.dsp_bid AS DOUBLE)) AS avg_dsp_bid,
    AVG(CAST(r.ssp_bid AS DOUBLE)) AS avg_ssp_bid,
    AVG(CAST(r.fandian_ratio AS DOUBLE)) AS avg_fandian_ratio,
    AVG(CAST(r.ssp_bid AS DOUBLE) / CAST(r.dsp_bid AS DOUBLE)) AS avg_ssp_dsp_ratio,
    AVG(CASE WHEN CAST(r.predict_fallback_reason AS INT) = 1 THEN CAST(r.predict_price AS DOUBLE)
             ELSE CAST(r.ssp_bid AS DOUBLE) END) AS avg_applied_ssp_bid,
    SUM((CASE WHEN i.logtype IS NULL THEN 0 ELSE 1 END) *
        (CAST(r.dsp_bid AS DOUBLE) * (1 - CAST(r.fandian_ratio AS DOUBLE)) -
         CASE WHEN CAST(r.predict_fallback_reason AS INT) = 1 THEN CAST(r.predict_price AS DOUBLE)
              ELSE CAST(r.ssp_bid AS DOUBLE) END)
    ) AS profit_bid_bid,
    SUM(
      CASE WHEN i.logtype IS NULL THEN 0
           ELSE CAST(i.dsp_final_price AS DOUBLE) * (1 - CAST(r.fandian_ratio AS DOUBLE)) - CAST(i.ssp_final_price AS DOUBLE)
      END
    ) AS profit_final_final
  FROM ods_tmp.adx_media_resp_hi r
  LEFT JOIN ods.adx_imp_hi i
    ON r.request_id = i.request_id AND i.data_date = '%s'
  WHERE r.data_date = '%s'
    AND r.real_dsp_id = 136
    AND CAST(r.dsp_id AS INT) = %s
    AND r.logtype IS NOT NULL
  GROUP BY CAST(r.predict_fallback_reason AS STRING)
  ORDER BY fallback_reason
", DATE_VAL, DATE_VAL, DSP_ID)

summary_dt <- sdf_sql(sc, summary_sql) |> collect() |> as.data.table()
for (col in setdiff(names(summary_dt), "fallback_reason")) summary_dt[, (col) := as.numeric(get(col))]
summary_dt[, group_name := fcase(
  fallback_reason == "1", "treatment",
  fallback_reason == "0", "control",
  fallback_reason %in% c("-1","-2","-3","-4","-5"), "fallback",
  default = "unknown"
)]

out_summary <- file.path(OUTPUT_DIR, "postfix_summary.csv")
fwrite(summary_dt, out_summary)

# ── 2. 关键对比：-1 的 ssp_bid/dsp_bid 分布是否已变成 ~0.79
ratio_sql <- sprintf("
  SELECT
    CAST(r.predict_fallback_reason AS STRING) AS fallback_reason,
    PERCENTILE_APPROX(CAST(r.ssp_bid AS DOUBLE) / CAST(r.dsp_bid AS DOUBLE), 0.50) AS ratio_p50,
    PERCENTILE_APPROX(CAST(r.ssp_bid AS DOUBLE) / CAST(r.dsp_bid AS DOUBLE), 0.75) AS ratio_p75,
    PERCENTILE_APPROX(CAST(r.ssp_bid AS DOUBLE) / CAST(r.dsp_bid AS DOUBLE), 0.95) AS ratio_p95,
    PERCENTILE_APPROX(CAST(r.ssp_bid AS DOUBLE) / CAST(r.dsp_bid AS DOUBLE), 0.99) AS ratio_p99
  FROM ods_tmp.adx_media_resp_hi r
  WHERE r.data_date = '%s'
    AND r.real_dsp_id = 136
    AND CAST(r.dsp_id AS INT) = %s
    AND r.logtype IS NOT NULL
    AND CAST(r.dsp_bid AS DOUBLE) > 0
  GROUP BY CAST(r.predict_fallback_reason AS STRING)
  ORDER BY fallback_reason
", DATE_VAL, DSP_ID)

ratio_dt <- sdf_sql(sc, ratio_sql) |> collect() |> as.data.table()
for (col in setdiff(names(ratio_dt), "fallback_reason")) ratio_dt[, (col) := as.numeric(get(col))]

out_ratio <- file.path(OUTPUT_DIR, "postfix_ratio_distribution.csv")
fwrite(ratio_dt, out_ratio)

# ── 3. 计算实验组 / 对照组汇总（修复后口径）
agg_sql <- sprintf("
  SELECT
    CASE
      WHEN CAST(r.predict_fallback_reason AS INT) = 0 THEN 'control'
      ELSE 'experiment'
    END AS group_name,
    COUNT(*) AS requests,
    SUM(CASE WHEN i.logtype IS NULL THEN 0 ELSE 1 END) AS wins,
    SUM((CASE WHEN i.logtype IS NULL THEN 0 ELSE 1 END) *
        (CAST(r.dsp_bid AS DOUBLE) * (1 - CAST(r.fandian_ratio AS DOUBLE)) -
         CASE WHEN CAST(r.predict_fallback_reason AS INT) = 1 THEN CAST(r.predict_price AS DOUBLE)
              ELSE CAST(r.ssp_bid AS DOUBLE) END)
    ) AS profit_bid_bid,
    SUM(
      CASE WHEN i.logtype IS NULL THEN 0
           ELSE CAST(i.dsp_final_price AS DOUBLE) * (1 - CAST(r.fandian_ratio AS DOUBLE)) - CAST(i.ssp_final_price AS DOUBLE)
      END
    ) AS profit_final_final
  FROM ods_tmp.adx_media_resp_hi r
  LEFT JOIN ods.adx_imp_hi i
    ON r.request_id = i.request_id AND i.data_date = '%s'
  WHERE r.data_date = '%s'
    AND r.real_dsp_id = 136
    AND CAST(r.dsp_id AS INT) = %s
    AND r.logtype IS NOT NULL
  GROUP BY CASE
             WHEN CAST(r.predict_fallback_reason AS INT) = 0 THEN 'control'
             ELSE 'experiment'
           END
", DATE_VAL, DATE_VAL, DSP_ID)

agg_dt <- sdf_sql(sc, agg_sql) |> collect() |> as.data.table()
for (col in setdiff(names(agg_dt), "group_name")) agg_dt[, (col) := as.numeric(get(col))]

out_agg <- file.path(OUTPUT_DIR, "postfix_experiment_control.csv")
fwrite(agg_dt, out_agg)

# ── 输出 ──
message(sprintf("\n=== %s dsp_id=%s 修复后效果评估 ===", DATE_VAL, DSP_ID))
message("\n── 分组汇总（修复后口径）──")
print(summary_dt[, .(fallback_reason, group_name, requests, wins,
                     avg_dsp_bid = round(avg_dsp_bid,2),
                     avg_ssp_bid = round(avg_ssp_bid,2),
                     avg_ssp_dsp_ratio = round(avg_ssp_dsp_ratio,4),
                     avg_applied_ssp_bid = round(avg_applied_ssp_bid,2),
                     profit_bid_bid = round(profit_bid_bid,2),
                     profit_final_final = round(profit_final_final,2))], row.names = FALSE)

message("\n── ssp_bid/dsp_bid 分位数 ──")
print(ratio_dt[, .(fallback_reason, ratio_p50 = round(ratio_p50,4),
                   ratio_p75 = round(ratio_p75,4),
                   ratio_p95 = round(ratio_p95,4),
                   ratio_p99 = round(ratio_p99,4))], row.names = FALSE)

message("\n── 实验组 vs 对照组（修复后口径）──")
print(agg_dt[, .(group_name, requests, wins,
                 profit_bid_bid = round(profit_bid_bid,2),
                 profit_final_final = round(profit_final_final,2))], row.names = FALSE)

message(sprintf("\n结果保存目录：%s", OUTPUT_DIR))

spark_disconnect(sc)
message("\n✅ 完成")
