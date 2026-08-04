# ============================================================
#  比较 -1 fallback 与对照组在相同 segment 上的利润（v2 含 bid 均价）
# ============================================================
#
#  用法：
#    Rscript compare_control_minus1_segments_v2.R [date] [dsp_id] [top_n]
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
TOP_N    <- if (length(args) >= 3) as.integer(args[3]) else 100L

OUTPUT_DIR <- file.path("output_all/online_effect", paste0("control_vs_minus1_v2_", DATE_VAL, "_dsp", DSP_ID))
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

minus1_sql <- sprintf("
  SELECT
    r.pkg_name,
    CAST(r.os AS INT) AS os,
    CAST(r.data_hour AS INT) AS data_hour,
    CAST(r.fandian_ratio AS DOUBLE) AS fandian_ratio,
    COUNT(*) AS minus1_requests,
    SUM(CASE WHEN i.logtype IS NULL THEN 0 ELSE 1 END) AS minus1_wins,
    AVG(CAST(r.dsp_bid AS DOUBLE)) AS minus1_avg_dsp_bid,
    AVG(CAST(r.ssp_bid AS DOUBLE)) AS minus1_avg_ssp_bid,
    AVG(CAST(r.dsp_bid AS DOUBLE) * (1 - CAST(r.fandian_ratio AS DOUBLE))) AS minus1_avg_eff_rev,
    SUM((CASE WHEN i.logtype IS NULL THEN 0 ELSE 1 END) *
        (CAST(r.dsp_bid AS DOUBLE) * (1 - CAST(r.fandian_ratio AS DOUBLE)) - CAST(r.ssp_bid AS DOUBLE))
    ) AS minus1_profit
  FROM ods_tmp.adx_media_resp_hi r
  LEFT JOIN ods.adx_imp_hi i
    ON r.request_id = i.request_id AND i.data_date = '%s'
  WHERE r.data_date = '%s'
    AND r.real_dsp_id = 136
    AND CAST(r.dsp_id AS INT) = %s
    AND r.logtype IS NOT NULL
    AND CAST(r.predict_fallback_reason AS INT) = -1
  GROUP BY r.pkg_name, CAST(r.os AS INT), CAST(r.data_hour AS INT), CAST(r.fandian_ratio AS DOUBLE)
  ORDER BY minus1_requests DESC
  LIMIT %d
", DATE_VAL, DATE_VAL, DSP_ID, TOP_N)

minus1_sdf <- sdf_sql(sc, minus1_sql)
minus1_dt <- minus1_sdf |> collect() |> as.data.table()
num_cols <- c("os","data_hour","fandian_ratio","minus1_requests","minus1_wins","minus1_avg_dsp_bid",
              "minus1_avg_ssp_bid","minus1_avg_eff_rev","minus1_profit")
for (col in intersect(num_cols, names(minus1_dt))) minus1_dt[, (col) := as.numeric(get(col))]

seg_tbl_name <- "tmp_minus1_segments_v2"
seg_sdf <- copy_to(sc, minus1_dt, seg_tbl_name, overwrite = TRUE)

control_sql <- sprintf("
  SELECT
    s.pkg_name,
    s.os,
    s.data_hour,
    s.fandian_ratio,
    COUNT(*) AS control_requests,
    SUM(CASE WHEN i.logtype IS NULL THEN 0 ELSE 1 END) AS control_wins,
    AVG(CAST(r.dsp_bid AS DOUBLE)) AS control_avg_dsp_bid,
    AVG(CAST(r.ssp_bid AS DOUBLE)) AS control_avg_ssp_bid,
    AVG(CAST(r.dsp_bid AS DOUBLE) * (1 - CAST(r.fandian_ratio AS DOUBLE))) AS control_avg_eff_rev,
    SUM((CASE WHEN i.logtype IS NULL THEN 0 ELSE 1 END) *
        (CAST(r.dsp_bid AS DOUBLE) * (1 - CAST(r.fandian_ratio AS DOUBLE)) - CAST(r.ssp_bid AS DOUBLE))
    ) AS control_profit
  FROM ods_tmp.adx_media_resp_hi r
  LEFT JOIN ods.adx_imp_hi i
    ON r.request_id = i.request_id AND i.data_date = '%s'
  INNER JOIN %s s
    ON r.pkg_name = s.pkg_name
   AND CAST(r.os AS INT) = s.os
   AND CAST(r.data_hour AS INT) = s.data_hour
   AND CAST(r.fandian_ratio AS DOUBLE) = s.fandian_ratio
  WHERE r.data_date = '%s'
    AND r.real_dsp_id = 136
    AND CAST(r.dsp_id AS INT) = %s
    AND r.logtype IS NOT NULL
    AND CAST(r.predict_fallback_reason AS INT) = 0
  GROUP BY s.pkg_name, s.os, s.data_hour, s.fandian_ratio
", DATE_VAL, seg_tbl_name, DATE_VAL, DSP_ID)

control_sdf <- sdf_sql(sc, control_sql)
control_dt <- control_sdf |> collect() |> as.data.table()
num_cols2 <- c("os","data_hour","fandian_ratio","control_requests","control_wins","control_avg_dsp_bid",
               "control_avg_ssp_bid","control_avg_eff_rev","control_profit")
for (col in intersect(num_cols2, names(control_dt))) control_dt[, (col) := as.numeric(get(col))]

merged_dt <- merge(minus1_dt, control_dt, by = c("pkg_name","os","data_hour","fandian_ratio"), all.x = TRUE)
merged_dt[, os_label := fcase(os == 1, "Android", os == 2, "iOS", default = "Other")]
merged_dt[, hour_group := fcase(
  data_hour >= 0 & data_hour <= 6, "夜间(0-6)",
  data_hour >= 7 & data_hour <= 12, "上午(7-12)",
  data_hour >= 13 & data_hour <= 18, "下午(13-18)",
  data_hour >= 19 & data_hour <= 23, "晚间(19-23)",
  default = "未知"
)]
merged_dt[, minus1_ratio := minus1_avg_ssp_bid / minus1_avg_dsp_bid]
merged_dt[, control_ratio := control_avg_ssp_bid / control_avg_dsp_bid]
merged_dt[, minus1_profit_per_req := minus1_profit / minus1_requests]
merged_dt[, control_profit_per_req := control_profit / control_requests]
merged_dt[, minus1_win_rate := minus1_wins / minus1_requests]
merged_dt[, control_win_rate := control_wins / control_requests]

out_path <- file.path(OUTPUT_DIR, "control_vs_minus1_segments_v2.csv")
fwrite(merged_dt, out_path)

summary_row <- merged_dt[, .(
  minus1_requests = sum(minus1_requests, na.rm = TRUE),
  minus1_wins = sum(minus1_wins, na.rm = TRUE),
  minus1_profit = sum(minus1_profit, na.rm = TRUE),
  control_requests = sum(control_requests, na.rm = TRUE),
  control_wins = sum(control_wins, na.rm = TRUE),
  control_profit = sum(control_profit, na.rm = TRUE),
  n_segments = .N,
  n_control_negative = sum(control_profit < 0, na.rm = TRUE),
  n_control_positive = sum(control_profit > 0, na.rm = TRUE),
  avg_minus1_ratio = weighted.mean(minus1_ratio, minus1_requests, na.rm = TRUE),
  avg_control_ratio = weighted.mean(control_ratio, control_requests, na.rm = TRUE),
  avg_minus1_win_rate = sum(minus1_wins, na.rm = TRUE) / sum(minus1_requests, na.rm = TRUE),
  avg_control_win_rate = sum(control_wins, na.rm = TRUE) / sum(control_requests, na.rm = TRUE)
)]

message("\n── 汇总 ──")
print(summary_row, row.names = FALSE)
message("\n── 前 20 条 segment 明细 ──")
print(merged_dt[order(-minus1_requests)][1:min(20,.N),
  .(pkg_name, os_label, hour_group,
    minus1_requests, minus1_win_rate = round(minus1_win_rate,4),
    minus1_ratio = round(minus1_ratio,3), control_ratio = round(control_ratio,3),
    minus1_profit_per_req = round(minus1_profit_per_req,2),
    control_profit_per_req = round(control_profit_per_req,2),
    control_requests)], row.names = FALSE)

fwrite(summary_row, file.path(OUTPUT_DIR, "control_vs_minus1_summary_v2.csv"))
message(sprintf("\n明细：%s", out_path))
message(sprintf("汇总：%s", file.path(OUTPUT_DIR, "control_vs_minus1_summary_v2.csv")))

spark_disconnect(sc)
message("\n✅ 完成")
