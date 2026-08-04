# ============================================================
#  分析 -1 fallback 中仍按 1.03 baseline 出价的小时分布
# ============================================================
#
#  用法：
#    Rscript analyze_minus1_103_by_hour.R [date]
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

OUTPUT_DIR <- file.path("output_all/online_effect", paste0("minus1_103_by_hour_", DATE_VAL, "_dsp", DSP_ID))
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
    CAST(r.data_hour AS INT) AS data_hour,
    COUNT(*) AS n_minus1,
    AVG(CAST(r.ssp_bid AS DOUBLE) / CAST(r.dsp_bid AS DOUBLE)) AS avg_ratio,
    PERCENTILE_APPROX(CAST(r.ssp_bid AS DOUBLE) / CAST(r.dsp_bid AS DOUBLE), 0.50) AS ratio_p50,
    PERCENTILE_APPROX(CAST(r.ssp_bid AS DOUBLE) / CAST(r.dsp_bid AS DOUBLE), 0.75) AS ratio_p75,
    PERCENTILE_APPROX(CAST(r.ssp_bid AS DOUBLE) / CAST(r.dsp_bid AS DOUBLE), 0.90) AS ratio_p90,
    PERCENTILE_APPROX(CAST(r.ssp_bid AS DOUBLE) / CAST(r.dsp_bid AS DOUBLE), 0.95) AS ratio_p95,
    PERCENTILE_APPROX(CAST(r.ssp_bid AS DOUBLE) / CAST(r.dsp_bid AS DOUBLE), 0.99) AS ratio_p99,
    SUM(CASE WHEN CAST(r.ssp_bid AS DOUBLE) / CAST(r.dsp_bid AS DOUBLE) >= 1.02 THEN 1 ELSE 0 END) AS n_ratio_ge_102,
    SUM(CASE WHEN CAST(r.ssp_bid AS DOUBLE) / CAST(r.dsp_bid AS DOUBLE) >= 1.0 THEN 1 ELSE 0 END) AS n_ratio_ge_100,
    SUM(CASE WHEN CAST(r.ssp_bid AS DOUBLE) / CAST(r.dsp_bid AS DOUBLE) <= 0.85 THEN 1 ELSE 0 END) AS n_ratio_le_85,
    SUM(CASE WHEN i.logtype IS NULL THEN 0 ELSE 1 END) AS wins,
    SUM((CASE WHEN i.logtype IS NULL THEN 0 ELSE 1 END) *
        (CAST(r.dsp_bid AS DOUBLE) * (1 - CAST(r.fandian_ratio AS DOUBLE)) - CAST(r.ssp_bid AS DOUBLE))
    ) AS profit_bid_bid
  FROM ods_tmp.adx_media_resp_hi r
  LEFT JOIN ods.adx_imp_hi i
    ON r.request_id = i.request_id AND i.data_date = '%s'
  WHERE r.data_date = '%s'
    AND r.real_dsp_id = 136
    AND CAST(r.dsp_id AS INT) = %s
    AND r.logtype IS NOT NULL
    AND CAST(r.predict_fallback_reason AS INT) = -1
    AND CAST(r.dsp_bid AS DOUBLE) > 0
  GROUP BY CAST(r.data_hour AS INT)
  ORDER BY CAST(r.data_hour AS INT)
", DATE_VAL, DATE_VAL, DSP_ID)

res_dt <- sdf_sql(sc, sql_str) |> collect() |> as.data.table()
num_cols <- setdiff(names(res_dt), "data_hour")
for (col in num_cols) res_dt[, (col) := as.numeric(get(col))]

res_dt[, pct_ratio_ge_102 := n_ratio_ge_102 / n_minus1]
res_dt[, pct_ratio_ge_100 := n_ratio_ge_100 / n_minus1]
res_dt[, pct_ratio_le_85 := n_ratio_le_85 / n_minus1]
res_dt[, hour_group := fcase(
  data_hour >= 0 & data_hour <= 6, "夜间(0-6)",
  data_hour >= 7 & data_hour <= 12, "上午(7-12)",
  data_hour >= 13 & data_hour <= 18, "下午(13-18)",
  data_hour >= 19 & data_hour <= 23, "晚间(19-23)",
  default = "未知"
)]

out_path <- file.path(OUTPUT_DIR, "minus1_103_by_hour.csv")
fwrite(res_dt, out_path)

message(sprintf("\n=== %s -1 fallback 按小时分布 ===", DATE_VAL))
print(res_dt[, .(data_hour, hour_group, n_minus1,
                 avg_ratio = round(avg_ratio,4),
                 ratio_p50 = round(ratio_p50,4),
                 ratio_p75 = round(ratio_p75,4),
                 ratio_p95 = round(ratio_p95,4),
                 pct_ge_102 = round(pct_ratio_ge_102,3),
                 pct_ge_100 = round(pct_ratio_ge_100,3),
                 pct_le_85 = round(pct_ratio_le_85,3),
                 profit_bid_bid = round(profit_bid_bid,2))], row.names = FALSE)

message(sprintf("\n结果保存：%s", out_path))

spark_disconnect(sc)
message("\n✅ 完成")
