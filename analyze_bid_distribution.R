# ============================================================
#  分析各 group 的出价分布与 ssp_bid/dsp_bid 比例
# ============================================================
#
#  用法：
#    Rscript analyze_bid_distribution.R [date] [dsp_id]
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
DATE_VAL <- if (length(args) >= 1) args[1] else "20260715"
DSP_ID   <- if (length(args) >= 2) args[2] else "616"

OUTPUT_DIR <- file.path("output_all/online_effect", paste0("bid_distribution_", DATE_VAL, "_dsp", DSP_ID))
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

sql_str <- sprintf("
  SELECT
    CAST(r.predict_fallback_reason AS STRING) AS fallback_reason,
    COUNT(*) AS n,
    AVG(CAST(r.dsp_bid AS DOUBLE)) AS avg_dsp_bid,
    AVG(CAST(r.ssp_bid AS DOUBLE)) AS avg_ssp_bid,
    AVG(CAST(r.ssp_bid AS DOUBLE) / CAST(r.dsp_bid AS DOUBLE)) AS avg_ratio,
    STDDEV(CAST(r.ssp_bid AS DOUBLE) / CAST(r.dsp_bid AS DOUBLE)) AS std_ratio,
    PERCENTILE_APPROX(CAST(r.dsp_bid AS DOUBLE), 0.01) AS dsp_p01,
    PERCENTILE_APPROX(CAST(r.dsp_bid AS DOUBLE), 0.05) AS dsp_p05,
    PERCENTILE_APPROX(CAST(r.dsp_bid AS DOUBLE), 0.10) AS dsp_p10,
    PERCENTILE_APPROX(CAST(r.dsp_bid AS DOUBLE), 0.25) AS dsp_p25,
    PERCENTILE_APPROX(CAST(r.dsp_bid AS DOUBLE), 0.50) AS dsp_p50,
    PERCENTILE_APPROX(CAST(r.dsp_bid AS DOUBLE), 0.75) AS dsp_p75,
    PERCENTILE_APPROX(CAST(r.dsp_bid AS DOUBLE), 0.90) AS dsp_p90,
    PERCENTILE_APPROX(CAST(r.dsp_bid AS DOUBLE), 0.95) AS dsp_p95,
    PERCENTILE_APPROX(CAST(r.dsp_bid AS DOUBLE), 0.99) AS dsp_p99,
    PERCENTILE_APPROX(CAST(r.ssp_bid AS DOUBLE) / CAST(r.dsp_bid AS DOUBLE), 0.01) AS ratio_p01,
    PERCENTILE_APPROX(CAST(r.ssp_bid AS DOUBLE) / CAST(r.dsp_bid AS DOUBLE), 0.05) AS ratio_p05,
    PERCENTILE_APPROX(CAST(r.ssp_bid AS DOUBLE) / CAST(r.dsp_bid AS DOUBLE), 0.10) AS ratio_p10,
    PERCENTILE_APPROX(CAST(r.ssp_bid AS DOUBLE) / CAST(r.dsp_bid AS DOUBLE), 0.25) AS ratio_p25,
    PERCENTILE_APPROX(CAST(r.ssp_bid AS DOUBLE) / CAST(r.dsp_bid AS DOUBLE), 0.50) AS ratio_p50,
    PERCENTILE_APPROX(CAST(r.ssp_bid AS DOUBLE) / CAST(r.dsp_bid AS DOUBLE), 0.75) AS ratio_p75,
    PERCENTILE_APPROX(CAST(r.ssp_bid AS DOUBLE) / CAST(r.dsp_bid AS DOUBLE), 0.90) AS ratio_p90,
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

res_sdf <- sdf_sql(sc, sql_str)
res_dt <- res_sdf |> collect() |> as.data.table()
num_cols <- setdiff(names(res_dt), "fallback_reason")
for (col in num_cols) res_dt[, (col) := as.numeric(get(col))]

res_dt[, group_name := fcase(
  fallback_reason == "1", "treatment",
  fallback_reason == "0", "control",
  fallback_reason %in% c("-1","-2","-3","-4","-5"), "fallback",
  default = "unknown"
)]

out_path <- file.path(OUTPUT_DIR, "bid_distribution.csv")
fwrite(res_dt, out_path)

message("\n── 各 group 出价分布 ──")
print(res_dt[, .(fallback_reason, group_name, n,
                 avg_dsp_bid = round(avg_dsp_bid,2),
                 avg_ssp_bid = round(avg_ssp_bid,2),
                 avg_ratio = round(avg_ratio,4),
                 std_ratio = round(std_ratio,4),
                 ratio_p50 = round(ratio_p50,4),
                 ratio_p75 = round(ratio_p75,4),
                 ratio_p95 = round(ratio_p95,4))], row.names = FALSE)

message(sprintf("\n结果已保存：%s", out_path))

spark_disconnect(sc)
message("\n✅ 完成")
