# ============================================================
#  分析 -1 fallback 未命中 segment 的构成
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

OUTPUT_DIR <- file.path("output_all/online_effect", paste0("missing_segments_", DATE_VAL, "_dsp", DSP_ID))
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

# 按 segment 聚合 -1 流量
sql_str <- sprintf("
  SELECT
    r.pkg_name,
    CAST(r.os AS INT) AS os,
    CAST(r.data_hour AS INT) AS data_hour,
    CAST(r.fandian_ratio AS DOUBLE) AS fandian_ratio,
    COUNT(*) AS requests,
    SUM(CASE WHEN i.logtype IS NULL THEN 0 ELSE 1 END) AS wins,
    AVG(CAST(r.dsp_bid AS DOUBLE)) AS avg_dsp_bid,
    AVG(CAST(r.ssp_bid AS DOUBLE)) AS avg_ssp_bid,
    AVG(CAST(r.dsp_bid AS DOUBLE) * (1 - CAST(r.fandian_ratio AS DOUBLE))) AS avg_eff_rev,
    SUM((CASE WHEN i.logtype IS NULL THEN 0 ELSE 1 END) *
        (CAST(r.dsp_bid AS DOUBLE) * (1 - CAST(r.fandian_ratio AS DOUBLE)) - CAST(r.ssp_bid AS DOUBLE))
    ) AS total_profit_bid
  FROM ods_tmp.adx_media_resp_hi r
  LEFT JOIN ods.adx_imp_hi i
    ON r.request_id = i.request_id AND i.data_date = '%s'
  WHERE r.data_date = '%s'
    AND r.real_dsp_id = 136
    AND CAST(r.dsp_id AS INT) = %s
    AND r.logtype IS NOT NULL
    AND CAST(r.predict_fallback_reason AS INT) = -1
  GROUP BY r.pkg_name, CAST(r.os AS INT), CAST(r.data_hour AS INT), CAST(r.fandian_ratio AS DOUBLE)
  ORDER BY requests DESC
", DATE_VAL, DATE_VAL, DSP_ID)

seg_sdf <- sdf_sql(sc, sql_str)
seg_dt <- seg_sdf |> collect() |> as.data.table()

num_cols <- c("requests","wins","avg_dsp_bid","avg_ssp_bid","avg_eff_rev","total_profit_bid")
for (col in num_cols) seg_dt[, (col) := as.numeric(get(col))]

# 生成 os_label / hour_group
seg_dt[, os_label := fcase(
  os == 1, "Android",
  os == 2, "iOS",
  default = "Other"
)]
seg_dt[, hour_group := fcase(
  data_hour >= 0 & data_hour <= 6, "夜间(0-6)",
  data_hour >= 7 & data_hour <= 12, "上午(7-12)",
  data_hour >= 13 & data_hour <= 18, "下午(13-18)",
  data_hour >= 19 & data_hour <= 23, "晚间(19-23)",
  default = "未知"
)]

out_path <- file.path(OUTPUT_DIR, "fallback_minus1_segments.csv")
fwrite(seg_dt, out_path)

message(sprintf("日期：%s，dsp_id：%s，-1 segment 数：%d", DATE_VAL, DSP_ID, nrow(seg_dt)))
message(sprintf("保存路径：%s", out_path))
print(seg_dt[1:min(20, nrow(seg_dt)), .(pkg_name, os_label, hour_group, fandian_ratio, requests, wins,
                                       avg_dsp_bid = round(avg_dsp_bid,2),
                                       avg_ssp_bid = round(avg_ssp_bid,2),
                                       avg_eff_rev = round(avg_eff_rev,2),
                                       total_profit_bid = round(total_profit_bid,2))], row.names = FALSE)

spark_disconnect(sc)
message("\n✅ 完成")
