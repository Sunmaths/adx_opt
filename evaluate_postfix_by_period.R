# ============================================================
#  按修复前后时段评估 2026-07-16 线上效果
# ============================================================
#
#  用法：
#    Rscript evaluate_postfix_by_period.R [date] [dsp_id]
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

OUTPUT_DIR <- file.path("output_all/online_effect", paste0("postfix_by_period_", DATE_VAL, "_dsp", DSP_ID))
dir.create(OUTPUT_DIR, showWarnings = FALSE, recursive = TRUE)

# 金额字段换算：原始单位为 1/(1000*100)，需除回去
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

# 按时段 + group 汇总
sql_str <- sprintf("
  SELECT
    CASE WHEN CAST(r.data_hour AS INT) <= 14 THEN '00-14'
         ELSE '15-23' END AS period,
    CASE WHEN CAST(r.predict_fallback_reason AS INT) = 0 THEN 'control'
         ELSE 'experiment' END AS bucket,
    CAST(r.predict_fallback_reason AS STRING) AS fallback_reason,
    COUNT(*) AS requests,
    SUM(CASE WHEN i.logtype IS NULL THEN 0 ELSE 1 END) AS wins,
    AVG(CAST(r.dsp_bid AS DOUBLE)) AS avg_dsp_bid,
    AVG(CAST(r.ssp_bid AS DOUBLE)) AS avg_ssp_bid,
    AVG(CAST(r.ssp_bid AS DOUBLE) / CAST(r.dsp_bid AS DOUBLE)) AS avg_ssp_dsp_ratio,
    SUM((CASE WHEN i.logtype IS NULL THEN 0 ELSE 1 END) *
        (CAST(r.dsp_bid AS DOUBLE) * (1 - CAST(r.fandian_ratio AS DOUBLE)) -
         CASE WHEN CAST(r.predict_fallback_reason AS INT) = 1 THEN CAST(r.predict_price AS DOUBLE)
              ELSE CAST(r.ssp_bid AS DOUBLE) END)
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
    ON r.request_id = i.request_id AND i.data_date = '%s'
  WHERE r.data_date = '%s'
    AND r.real_dsp_id = 136
    AND CAST(r.dsp_id AS INT) = %s
    AND r.logtype IS NOT NULL
  GROUP BY CASE WHEN CAST(r.data_hour AS INT) <= 14 THEN '00-14' ELSE '15-23' END,
           CASE WHEN CAST(r.predict_fallback_reason AS INT) = 0 THEN 'control' ELSE 'experiment' END,
           CAST(r.predict_fallback_reason AS STRING)
", DATE_VAL, DATE_VAL, DSP_ID)

res_dt <- sdf_sql(sc, sql_str) |> collect() |> as.data.table()
num_cols <- setdiff(names(res_dt), c("period","bucket","fallback_reason"))
for (col in num_cols) res_dt[, (col) := as.numeric(get(col))]

# 金额字段换算为真实货币单位
money_cols <- c("avg_dsp_bid", "avg_ssp_bid", "profit_bid_bid", "profit_final_final",
                "revenue_bid_bid", "revenue_final_final")
for (col in intersect(money_cols, names(res_dt))) {
  res_dt[, (col) := get(col) / MONEY_DIVISOR]
}

res_dt[, win_rate := ifelse(requests > 0, wins / requests, 0)]

res_dt[, group_name := fcase(
  fallback_reason == "1", "treatment",
  fallback_reason == "0", "control",
  fallback_reason %in% c("-1","-2","-3","-4","-5"), "fallback",
  default = "unknown"
)]

out_path <- file.path(OUTPUT_DIR, "postfix_by_period.csv")
fwrite(res_dt, out_path)

# 汇总表：control vs experiment by period
agg_dt <- res_dt[, .(
  requests = sum(requests),
  wins = sum(wins),
  win_rate = sum(wins) / sum(requests),
  avg_dsp_bid = weighted.mean(avg_dsp_bid, requests),
  avg_ssp_bid = weighted.mean(avg_ssp_bid, requests),
  avg_ratio = weighted.mean(avg_ssp_dsp_ratio, requests),
  profit_bid_bid = sum(profit_bid_bid),
  profit_final_final = sum(profit_final_final),
  revenue_bid_bid = sum(revenue_bid_bid),
  revenue_final_final = sum(revenue_final_final)
), by = .(period, bucket)]

out_agg <- file.path(OUTPUT_DIR, "postfix_by_period_agg.csv")
fwrite(agg_dt, out_agg)

message(sprintf("\n=== %s 按修复时段拆分评估 ===", DATE_VAL))
message("\n── 各 group 明细 ──")
print(res_dt[, .(period, bucket, fallback_reason, requests, wins,
                 win_rate = round(win_rate, 6),
                 avg_ratio = round(avg_ssp_dsp_ratio,4),
                 revenue_bid_bid = round(revenue_bid_bid,2),
                 profit_bid_bid = round(profit_bid_bid,2),
                 revenue_final_final = round(revenue_final_final,2),
                 profit_final_final = round(profit_final_final,2))]
      [order(period, bucket, fallback_reason)], row.names = FALSE)

message("\n── control vs experiment 汇总 ──")
print(agg_dt[, .(period, bucket, requests, wins,
                 win_rate = round(win_rate, 6),
                 avg_ratio = round(avg_ratio,4),
                 revenue_bid_bid = round(revenue_bid_bid,2),
                 profit_bid_bid = round(profit_bid_bid,2),
                 revenue_final_final = round(revenue_final_final,2),
                 profit_final_final = round(profit_final_final,2))]
      [order(period, bucket)], row.names = FALSE)

message(sprintf("\n结果保存：%s", OUTPUT_DIR))

spark_disconnect(sc)
message("\n✅ 完成")
