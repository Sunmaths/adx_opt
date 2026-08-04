# ============================================================
#  检查实验组 / 对照组在 bidfloor_ratio 等字段上的分布差异
# ============================================================
#
#  用法：
#    Rscript analyze_diversion_bias.R [date] [dsp_id]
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

OUTPUT_DIR <- file.path("output_all/online_effect", paste0("diversion_bias_", DATE_VAL, "_dsp", DSP_ID))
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

# 1. bidfloor_ratio 分布
sql_bfr <- sprintf("
  SELECT
    CAST(r.predict_fallback_reason AS STRING) AS fallback_reason,
    CAST(r.bidfloor_ratio AS STRING) AS bidfloor_ratio,
    COUNT(*) AS n,
    AVG(CAST(r.ssp_bid AS DOUBLE) / CAST(r.dsp_bid AS DOUBLE)) AS avg_ratio
  FROM ods_tmp.adx_media_resp_hi r
  WHERE r.data_date = '%s'
    AND r.real_dsp_id = 136
    AND CAST(r.dsp_id AS INT) = %s
    AND r.logtype IS NOT NULL
    AND CAST(r.dsp_bid AS DOUBLE) > 0
  GROUP BY CAST(r.predict_fallback_reason AS STRING), CAST(r.bidfloor_ratio AS STRING)
  ORDER BY fallback_reason, n DESC
", DATE_VAL, DSP_ID)

bfr_dt <- sdf_sql(sc, sql_bfr) |> collect() |> as.data.table()
for (col in c("n","avg_ratio")) bfr_dt[, (col) := as.numeric(get(col))]
bfr_dt[, group_name := fcase(
  fallback_reason == "1", "treatment",
  fallback_reason == "0", "control",
  fallback_reason %in% c("-1","-2","-3","-4","-5"), "fallback",
  default = "unknown"
)]

fwrite(bfr_dt, file.path(OUTPUT_DIR, "bidfloor_ratio_by_group.csv"))

message("\n── bidfloor_ratio 分布 ──")
print(bfr_dt[group_name %in% c("control","fallback") & n >= 1000,
  .(fallback_reason, bidfloor_ratio, n, avg_ratio = round(avg_ratio,4))]
  [order(-n)], row.names = FALSE)

# 2. 同一 (pkg, os, hour, fandian, bidfloor_ratio) 下的 -1 vs control 比例
sql_seg <- sprintf("
  SELECT
    CAST(r.predict_fallback_reason AS INT) AS fallback_reason,
    r.pkg_name,
    CAST(r.os AS INT) AS os,
    CAST(r.data_hour AS INT) AS data_hour,
    CAST(r.fandian_ratio AS DOUBLE) AS fandian_ratio,
    CAST(r.bidfloor_ratio AS STRING) AS bidfloor_ratio,
    COUNT(*) AS n,
    AVG(CAST(r.ssp_bid AS DOUBLE) / CAST(r.dsp_bid AS DOUBLE)) AS avg_ratio
  FROM ods_tmp.adx_media_resp_hi r
  WHERE r.data_date = '%s'
    AND r.real_dsp_id = 136
    AND CAST(r.dsp_id AS INT) = %s
    AND r.logtype IS NOT NULL
    AND CAST(r.dsp_bid AS DOUBLE) > 0
    AND CAST(r.predict_fallback_reason AS INT) IN (0, -1)
  GROUP BY CAST(r.predict_fallback_reason AS INT), r.pkg_name, CAST(r.os AS INT), CAST(r.data_hour AS INT),
           CAST(r.fandian_ratio AS DOUBLE), CAST(r.bidfloor_ratio AS STRING)
", DATE_VAL, DSP_ID)

seg_dt <- sdf_sql(sc, sql_seg) |> collect() |> as.data.table()
for (col in c("os","data_hour","fandian_ratio","n","avg_ratio")) seg_dt[, (col) := as.numeric(get(col))]

fwrite(seg_dt, file.path(OUTPUT_DIR, "minus1_control_by_bidfloor.csv"))

# 找出 -1 高频但 control 低频 / 没有的 (pkg, bidfloor_ratio) 组合
seg_wide <- dcast(seg_dt, pkg_name + os + data_hour + fandian_ratio + bidfloor_ratio ~ fallback_reason,
                   value.var = c("n","avg_ratio"), fill = 0)
setnames(seg_wide, old = c("n_0","n_-1","avg_ratio_0","avg_ratio_-1"),
         new = c("n_ctrl","n_minus1","ratio_ctrl","ratio_minus1"), skip_absent = TRUE)
seg_wide[, total := n_ctrl + n_minus1]
seg_wide[, minus1_share := n_minus1 / total]

message("\n── Top 20 -1 占比高且 control 占比低的 (pkg, bidfloor_ratio) 组合 ──")
print(seg_wide[order(-minus1_share)][1:20,
  .(pkg_name, os, data_hour, bidfloor_ratio, n_minus1, n_ctrl,
    minus1_share = round(minus1_share,3),
    ratio_minus1 = round(ratio_minus1,3),
    ratio_ctrl = round(ratio_ctrl,3))], row.names = FALSE)

fwrite(seg_wide, file.path(OUTPUT_DIR, "minus1_control_share_by_bidfloor.csv"))

message(sprintf("\n结果已保存到：%s", OUTPUT_DIR))

spark_disconnect(sc)
message("\n✅ 完成")
