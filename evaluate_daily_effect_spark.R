# ============================================================
#  今天（20260802）线上真实效果回收（Spark 版）
#
#  用法：
#    Rscript evaluate_daily_effect_spark.R [dsp_id]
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
DSP_ID <- if (length(args) >= 1) args[1] else "616"
TARGET_DATE <- if (length(args) >= 2) args[2] else "20260803"

OUTPUT_DIR <- file.path("output_all", "online_effect", paste0("daily_effect_", TARGET_DATE, "_dsp", DSP_ID))
dir.create(OUTPUT_DIR, showWarnings = FALSE, recursive = TRUE)

MONEY_DIVISOR <- 1000 * 100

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

sql_daily <- sprintf("
  SELECT
    r.data_date,
    COUNT(*) AS requests,
    SUM(CASE WHEN i.logtype IS NULL THEN 0 ELSE 1 END) AS wins,
    AVG(CAST(r.dsp_bid AS DOUBLE)) AS avg_dsp_bid,
    AVG(CAST(r.ssp_bid AS DOUBLE)) AS avg_ssp_bid,
    AVG(CAST(r.ssp_bid AS DOUBLE) / CAST(r.dsp_bid AS DOUBLE)) AS avg_ssp_dsp_ratio,
    SUM((CASE WHEN i.logtype IS NULL THEN 0 ELSE 1 END) *
        (CAST(r.dsp_bid AS DOUBLE) * (1 - CAST(r.fandian_ratio AS DOUBLE)) -
         CAST(r.ssp_bid AS DOUBLE))
    ) AS profit_bid_bid,
    SUM(
      CASE WHEN i.logtype IS NULL THEN 0
           ELSE CAST(i.dsp_final_price AS DOUBLE) * (1 - CAST(r.fandian_ratio AS DOUBLE)) - CAST(i.ssp_final_price AS DOUBLE)
      END
    ) AS profit_final_final,
    SUM((CASE WHEN i.logtype IS NULL THEN 0 ELSE 1 END) *
        CAST(r.dsp_bid AS DOUBLE) * (1 - CAST(r.fandian_ratio AS DOUBLE))
    ) AS revenue_bid_bid,
    SUM(
      CASE WHEN i.logtype IS NULL THEN 0
           ELSE CAST(i.dsp_final_price AS DOUBLE) * (1 - CAST(r.fandian_ratio AS DOUBLE))
      END
    ) AS revenue_final_final
  FROM ods_tmp.adx_media_resp_hi r
  LEFT JOIN ods.adx_imp_hi i
    ON r.request_id = i.request_id AND i.data_date = r.data_date
  WHERE r.data_date = '%s'
    AND r.real_dsp_id = 136
    AND CAST(r.dsp_id AS INT) = %s
    AND r.logtype IS NOT NULL
  GROUP BY r.data_date
", TARGET_DATE, DSP_ID)

sql_hourly <- sprintf("
  SELECT
    CAST(r.data_hour AS INT) AS data_hour,
    COUNT(*) AS requests,
    SUM(CASE WHEN i.logtype IS NULL THEN 0 ELSE 1 END) AS wins,
    AVG(CAST(r.dsp_bid AS DOUBLE)) AS avg_dsp_bid,
    AVG(CAST(r.ssp_bid AS DOUBLE)) AS avg_ssp_bid,
    SUM((CASE WHEN i.logtype IS NULL THEN 0 ELSE 1 END) *
        (CAST(r.dsp_bid AS DOUBLE) * (1 - CAST(r.fandian_ratio AS DOUBLE)) -
         CAST(r.ssp_bid AS DOUBLE))
    ) AS profit_bid_bid,
    SUM((CASE WHEN i.logtype IS NULL THEN 0 ELSE 1 END) *
        CAST(r.dsp_bid AS DOUBLE) * (1 - CAST(r.fandian_ratio AS DOUBLE))
    ) AS revenue_bid_bid
  FROM ods_tmp.adx_media_resp_hi r
  LEFT JOIN ods.adx_imp_hi i
    ON r.request_id = i.request_id AND i.data_date = r.data_date
  WHERE r.data_date = '%s'
    AND r.real_dsp_id = 136
    AND CAST(r.dsp_id AS INT) = %s
    AND r.logtype IS NOT NULL
  GROUP BY CAST(r.data_hour AS INT)
  ORDER BY CAST(r.data_hour AS INT)
", TARGET_DATE, DSP_ID)

res_daily <- sdf_sql(sc, sql_daily) |> collect() |> as.data.table()
res_hourly <- sdf_sql(sc, sql_hourly) |> collect() |> as.data.table()

num_cols_daily <- setdiff(names(res_daily), "data_date")
for (col in num_cols_daily) res_daily[, (col) := as.numeric(get(col))]
num_cols_hourly <- setdiff(names(res_hourly), "data_hour")
for (col in num_cols_hourly) res_hourly[, (col) := as.numeric(get(col))]

money_cols <- c("avg_dsp_bid", "avg_ssp_bid", "profit_bid_bid", "profit_final_final",
                "revenue_bid_bid", "revenue_final_final")
for (col in intersect(money_cols, names(res_daily))) {
  res_daily[, (col) := get(col) / MONEY_DIVISOR]
}
money_cols_h <- c("avg_dsp_bid", "avg_ssp_bid", "profit_bid_bid", "revenue_bid_bid")
for (col in intersect(money_cols_h, names(res_hourly))) {
  res_hourly[, (col) := get(col) / MONEY_DIVISOR]
}

res_daily[, win_rate := ifelse(requests > 0, wins / requests, 0)]
res_hourly[, win_rate := ifelse(requests > 0, wins / requests, 0)]
res_hourly[, profit_per_req := profit_bid_bid / requests]
res_hourly[, revenue_per_req := revenue_bid_bid / requests]

fwrite(res_daily, file.path(OUTPUT_DIR, "daily_effect.csv"))
fwrite(res_hourly, file.path(OUTPUT_DIR, "hourly_effect.csv"))

message("\n=== 20260802 真实效果汇总 ===")
print(res_daily, row.names = FALSE)
message("\n=== 20260802 按小时效果 ===")
print(res_hourly, row.names = FALSE)
message(sprintf("\n结果保存：%s", OUTPUT_DIR))

spark_disconnect(sc)
message("\n✅ 完成")
