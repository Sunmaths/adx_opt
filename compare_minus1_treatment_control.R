# ============================================================
#  比较 -1 / treatment / control 在相同 segment 上的利润（v3）
# ============================================================
#
#  用法：
#    Rscript compare_minus1_treatment_control.R [date] [dsp_id] [top_n]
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

OUTPUT_DIR <- file.path("output_all/online_effect", paste0("minus1_treatment_control_", DATE_VAL, "_dsp", DSP_ID))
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

# 1. top -1 segments
minus1_sql <- sprintf("
  SELECT
    r.pkg_name,
    CAST(r.os AS INT) AS os,
    CAST(r.data_hour AS INT) AS data_hour,
    CAST(r.fandian_ratio AS DOUBLE) AS fandian_ratio,
    COUNT(*) AS requests,
    SUM(CASE WHEN i.logtype IS NULL THEN 0 ELSE 1 END) AS wins,
    AVG(CAST(r.dsp_bid AS DOUBLE)) AS avg_dsp_bid,
    AVG(CAST(r.ssp_bid AS DOUBLE)) AS avg_ssp_bid,
    SUM((CASE WHEN i.logtype IS NULL THEN 0 ELSE 1 END) *
        (CAST(r.dsp_bid AS DOUBLE) * (1 - CAST(r.fandian_ratio AS DOUBLE)) - CAST(r.ssp_bid AS DOUBLE))
    ) AS profit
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
  LIMIT %d
", DATE_VAL, DATE_VAL, DSP_ID, TOP_N)

minus1_dt <- sdf_sql(sc, minus1_sql) |> collect() |> as.data.table()
num_cols <- c("os","data_hour","fandian_ratio","requests","wins","avg_dsp_bid","avg_ssp_bid","profit")
for (col in num_cols) minus1_dt[, (col) := as.numeric(get(col))]
setnames(minus1_dt, old = c("requests","wins","avg_dsp_bid","avg_ssp_bid","profit"),
         new = c("minus1_requests","minus1_wins","minus1_avg_dsp_bid","minus1_avg_ssp_bid","minus1_profit"))

seg_tbl_name <- "tmp_top_minus1_segments"
copy_to(sc, minus1_dt, seg_tbl_name, overwrite = TRUE)

# 2. 对同一批 segment 计算 treatment / control
compare_sql <- sprintf("
  SELECT
    s.pkg_name,
    s.os,
    s.data_hour,
    s.fandian_ratio,
    CAST(r.predict_fallback_reason AS INT) AS fallback_reason,
    COUNT(*) AS requests,
    SUM(CASE WHEN i.logtype IS NULL THEN 0 ELSE 1 END) AS wins,
    AVG(CAST(r.dsp_bid AS DOUBLE)) AS avg_dsp_bid,
    AVG(CASE WHEN CAST(r.predict_fallback_reason AS INT) = 1 THEN CAST(r.predict_price AS DOUBLE)
             ELSE CAST(r.ssp_bid AS DOUBLE) END) AS avg_applied_ssp_bid,
    SUM((CASE WHEN i.logtype IS NULL THEN 0 ELSE 1 END) *
        (CAST(r.dsp_bid AS DOUBLE) * (1 - CAST(r.fandian_ratio AS DOUBLE)) -
         CASE WHEN CAST(r.predict_fallback_reason AS INT) = 1 THEN CAST(r.predict_price AS DOUBLE)
              ELSE CAST(r.ssp_bid AS DOUBLE) END)
    ) AS profit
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
    AND CAST(r.predict_fallback_reason AS INT) IN (0, 1)
  GROUP BY s.pkg_name, s.os, s.data_hour, s.fandian_ratio, CAST(r.predict_fallback_reason AS INT)
", DATE_VAL, seg_tbl_name, DATE_VAL, DSP_ID)

compare_dt <- sdf_sql(sc, compare_sql) |> collect() |> as.data.table()
for (col in c("os","data_hour","fandian_ratio","fallback_reason","requests","wins","avg_dsp_bid","avg_applied_ssp_bid","profit")) {
  compare_dt[, (col) := as.numeric(get(col))]
}

# reshape wide
treat_dt <- compare_dt[fallback_reason == 1, .(pkg_name, os, data_hour, fandian_ratio,
                                              treat_requests = requests, treat_wins = wins,
                                              treat_avg_dsp_bid = avg_dsp_bid, treat_avg_ssp_bid = avg_applied_ssp_bid,
                                              treat_profit = profit)]
ctrl_dt <- compare_dt[fallback_reason == 0, .(pkg_name, os, data_hour, fandian_ratio,
                                             ctrl_requests = requests, ctrl_wins = wins,
                                             ctrl_avg_dsp_bid = avg_dsp_bid, ctrl_avg_ssp_bid = avg_applied_ssp_bid,
                                             ctrl_profit = profit)]

merged_dt <- merge(minus1_dt, treat_dt, by = c("pkg_name","os","data_hour","fandian_ratio"), all.x = TRUE)
merged_dt <- merge(merged_dt, ctrl_dt, by = c("pkg_name","os","data_hour","fandian_ratio"), all.x = TRUE)

merged_dt[, os_label := fcase(os == 1, "Android", os == 2, "iOS", default = "Other")]
merged_dt[, hour_group := fcase(
  data_hour >= 0 & data_hour <= 6, "夜间(0-6)",
  data_hour >= 7 & data_hour <= 12, "上午(7-12)",
  data_hour >= 13 & data_hour <= 18, "下午(13-18)",
  data_hour >= 19 & data_hour <= 23, "晚间(19-23)",
  default = "未知"
)]
merged_dt[, minus1_ratio := minus1_avg_ssp_bid / minus1_avg_dsp_bid]
merged_dt[, treat_ratio := treat_avg_ssp_bid / treat_avg_dsp_bid]
merged_dt[, ctrl_ratio := ctrl_avg_ssp_bid / ctrl_avg_dsp_bid]

out_path <- file.path(OUTPUT_DIR, "minus1_treatment_control_segments.csv")
fwrite(merged_dt, out_path)

summary_row <- merged_dt[, .(
  minus1_requests = sum(minus1_requests, na.rm = TRUE),
  minus1_profit = sum(minus1_profit, na.rm = TRUE),
  treat_requests = sum(treat_requests, na.rm = TRUE),
  treat_profit = sum(treat_profit, na.rm = TRUE),
  ctrl_requests = sum(ctrl_requests, na.rm = TRUE),
  ctrl_profit = sum(ctrl_profit, na.rm = TRUE),
  n_segments = .N,
  avg_minus1_ratio = weighted.mean(minus1_ratio, minus1_requests, na.rm = TRUE),
  avg_treat_ratio = weighted.mean(treat_ratio, treat_requests, na.rm = TRUE),
  avg_ctrl_ratio = weighted.mean(ctrl_ratio, ctrl_requests, na.rm = TRUE)
)]

message("\n── 三_group 同 segment 汇总 ──")
print(summary_row, row.names = FALSE)

message("\n── 前 15 条 segment 明细 ──")
print(merged_dt[order(-minus1_requests)][1:min(15,.N),
  .(pkg_name, os_label, hour_group,
    minus1_requests, minus1_ratio = round(minus1_ratio,3),
    treat_requests, treat_ratio = round(treat_ratio,3),
    ctrl_requests, ctrl_ratio = round(ctrl_ratio,3),
    minus1_ppr = round(minus1_profit/minus1_requests,2),
    treat_ppr = round(treat_profit/treat_requests,2),
    ctrl_ppr = round(ctrl_profit/ctrl_requests,2))], row.names = FALSE)

fwrite(summary_row, file.path(OUTPUT_DIR, "minus1_treatment_control_summary.csv"))
message(sprintf("\n明细：%s", out_path))
message(sprintf("汇总：%s", file.path(OUTPUT_DIR, "minus1_treatment_control_summary.csv")))

spark_disconnect(sc)
message("\n✅ 完成")
