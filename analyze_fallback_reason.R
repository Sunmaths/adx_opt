# ============================================================
#  ADX V6 SSP 出价优化 — 按 predict_fallback_reason 拆分分析
#
#  分析 dsp_id=616 某一天线上数据，按 predict_fallback_reason 分组，
#  查看 control / treatment / fallback 各原因下的曝光、赢价、利润。
#
#  用法：
#    Rscript analyze_fallback_reason.R [date] [dsp_id]
#    Rscript analyze_fallback_reason.R 20260715 616
# ============================================================

library(sparklyr)
library(dplyr)
library(dbplyr)
library(scales)
library(data.table)

options(sparklyr.simple.errors = FALSE)

# 集群路径默认值（可通过同名环境变量覆盖）
if (Sys.getenv("SPARK_HOME") == "") {
  Sys.setenv(SPARK_HOME = "/opt/cloudera/parcels/CDH-6.3.2-1.cdh6.3.2.p0.1605554/lib/spark")
}
if (Sys.getenv("YARN_CONF_DIR") == "") {
  Sys.setenv(YARN_CONF_DIR = "/opt/cloudera/parcels/CDH-6.3.2-1.cdh6.3.2.p0.1605554/lib/spark/conf/yarn-conf")
}
if (Sys.getenv("HADOOP_CONF_DIR") == "") {
  Sys.setenv(HADOOP_CONF_DIR = "/opt/cloudera/parcels/CDH-6.3.2-1.cdh6.3.2.p0.1605554/etc/hadoop")
}

# ── 参数 ───────────────────────────────────────────────────
args <- commandArgs(trailingOnly = TRUE)
DATE_VAL   <- if (length(args) >= 1) args[1] else stop("必须提供 date（yyyyMMdd）")
DSP_ID     <- if (length(args) >= 2) args[2] else "616"

OUTPUT_DIR <- file.path("output_all/online_effect", paste0("fallback_reason_", DATE_VAL, "_dsp", DSP_ID))
dir.create(OUTPUT_DIR, showWarnings = FALSE, recursive = TRUE)

HIVE_RESP_TABLE    <- Sys.getenv("ADX_HIVE_RESP_TABLE",    "ods_tmp.adx_media_resp_hi")
HIVE_IMP_TABLE     <- Sys.getenv("ADX_HIVE_IMP_TABLE",     "ods.adx_imp_hi")
HIVE_PARTITION_COL <- Sys.getenv("ADX_HIVE_PARTITION_COL", "data_date")
HIVE_REAL_DSP_ID   <- Sys.getenv("ADX_HIVE_REAL_DSP_ID",   "136")

message(sprintf("分析日期：%s，dsp_id：%s", DATE_VAL, DSP_ID))
message(sprintf("输出目录：%s", OUTPUT_DIR))

# ── Spark 连接 ─────────────────────────────────────────────
message("\n── 启动 Spark ─────────────────────────────────────")
conf <- spark_config()
conf$spark.master <- "yarn"

local_ips <- tryCatch(system("hostname -I", intern = TRUE), error = function(e) NULL)
if (length(local_ips) > 0 && nchar(trimws(local_ips[1])) > 0) {
  driver_ip <- strsplit(trimws(local_ips[1]), "\\s+")[[1]][1]
  conf$spark.driver.host <- driver_ip
  message(sprintf("  设置 spark.driver.host = %s", driver_ip))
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
conf$spark.sql.adaptive.coalescePartitions.enabled <- "true"

sc <- spark_connect(master = conf$spark.master, config = conf)

# ── 按 predict_fallback_reason 分组聚合 ────────────────────
sql_str <- sprintf("
  SELECT
    CAST(r.predict_fallback_reason AS STRING) AS fallback_reason,
    COUNT(*) AS requests,
    SUM(CASE WHEN i.logtype IS NULL THEN 0 ELSE 1 END) AS wins,
    AVG(CASE WHEN i.logtype IS NULL THEN 0 ELSE 1 END) AS win_rate,
    SUM(
      (CASE WHEN i.logtype IS NULL THEN 0 ELSE 1 END) *
      (CAST(r.dsp_bid AS DOUBLE) * (1 - CAST(r.fandian_ratio AS DOUBLE)) -
       CASE WHEN CAST(r.predict_fallback_reason AS INT) = 1 THEN CAST(r.predict_price AS DOUBLE)
            ELSE CAST(r.ssp_bid AS DOUBLE) END)
    ) AS total_profit,
    AVG(
      (CASE WHEN i.logtype IS NULL THEN 0 ELSE 1 END) *
      (CAST(r.dsp_bid AS DOUBLE) * (1 - CAST(r.fandian_ratio AS DOUBLE)) -
       CASE WHEN CAST(r.predict_fallback_reason AS INT) = 1 THEN CAST(r.predict_price AS DOUBLE)
            ELSE CAST(r.ssp_bid AS DOUBLE) END)
    ) AS profit_per_request,
    AVG(CAST(r.dsp_bid AS DOUBLE)) AS avg_dsp_bid,
    AVG(CASE WHEN CAST(r.predict_fallback_reason AS INT) = 1 THEN CAST(r.predict_price AS DOUBLE)
             ELSE CAST(r.ssp_bid AS DOUBLE) END) AS avg_applied_ssp_bid,
    AVG(CAST(r.ssp_bid AS DOUBLE)) AS avg_original_ssp_bid
  FROM %s r
  LEFT JOIN %s i
    ON r.request_id = i.request_id AND i.%s = '%s'
  WHERE r.%s = '%s'
    AND r.real_dsp_id = %s
    AND CAST(r.dsp_id AS INT) = %s
    AND r.logtype IS NOT NULL
  GROUP BY CAST(r.predict_fallback_reason AS STRING)
  ORDER BY fallback_reason
", HIVE_RESP_TABLE, HIVE_IMP_TABLE,
   HIVE_PARTITION_COL, DATE_VAL,
   HIVE_PARTITION_COL, DATE_VAL,
   HIVE_REAL_DSP_ID, DSP_ID)

res_sdf <- sdf_sql(sc, sql_str)
res_dt <- res_sdf |> collect() |> as.data.table()

# 数值处理
num_cols <- c("requests", "wins", "win_rate", "total_profit", "profit_per_request",
              "avg_dsp_bid", "avg_applied_ssp_bid", "avg_original_ssp_bid")
for (col in num_cols) {
  if (col %in% names(res_dt)) {
    res_dt[, (col) := as.numeric(get(col))]
  }
}

# 加 group_name 列便于理解
res_dt[, group_name := fcase(
  fallback_reason == "1", "treatment",
  fallback_reason == "0", "control",
  fallback_reason %in% c("-1", "-2", "-3", "-4", "-5"), "fallback",
  default = "unknown"
)]

setorder(res_dt, group_name, fallback_reason)

# ── 输出 ───────────────────────────────────────────────────
message("\n── 按 predict_fallback_reason 拆分结果 ───────────")
print(res_dt[, .(fallback_reason, group_name, requests, wins, win_rate = round(win_rate, 6),
                 total_profit = round(total_profit, 2),
                 profit_per_request = round(profit_per_request, 6),
                 avg_dsp_bid = round(avg_dsp_bid, 2),
                 avg_applied_ssp_bid = round(avg_applied_ssp_bid, 2))], row.names = FALSE)

fwrite(res_dt, file.path(OUTPUT_DIR, "fallback_reason_breakdown.csv"))
message(sprintf("\n结果已保存：%s", file.path(OUTPUT_DIR, "fallback_reason_breakdown.csv")))

spark_disconnect(sc)
message("\n✅ 分析完成")
