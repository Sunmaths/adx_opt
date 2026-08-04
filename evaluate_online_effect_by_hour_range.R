# ============================================================
#  线上真实效果回收：按日期 + 小时区间
#
#  输出两类对比：
#    1. 实验组整体（predict_fallback_reason != 0） vs 对照组（=0）
#    2. 仅算法出价（predict_fallback_reason = 1） vs 对照组（=0）
#
#  用法：
#    Rscript evaluate_online_effect_by_hour_range.R [date] [start_hour] [end_hour] [dsp_id]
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
DATE_VAL    <- if (length(args) >= 1) args[1] else "20260804"
START_HOUR  <- if (length(args) >= 2) as.integer(args[2]) else 10L
END_HOUR    <- if (length(args) >= 3) as.integer(args[3]) else 23L
DSP_ID      <- if (length(args) >= 4) args[4] else "616"

OUTPUT_DIR <- file.path("output_all/online_effect",
                       sprintf("online_effect_%s_h%02d_%02d_dsp%s", DATE_VAL, START_HOUR, END_HOUR, DSP_ID))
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

message(sprintf("\n=== 处理 %s %02d:00~%02d:59 ===", DATE_VAL, START_HOUR, END_HOUR))

sql_str <- sprintf("
  SELECT
    '%s' AS data_date,
    CAST(r.data_hour AS INT) AS data_hour,
    CAST(r.predict_fallback_reason AS STRING) AS fallback_reason,
    COUNT(*) AS requests,
    SUM(CASE WHEN i.logtype IS NULL THEN 0 ELSE 1 END) AS wins,
    AVG(CAST(r.dsp_bid AS DOUBLE)) AS avg_dsp_bid,
    AVG(CAST(r.ssp_bid AS DOUBLE)) AS avg_ssp_bid,
    AVG(CAST(r.ssp_bid AS DOUBLE) / CAST(r.dsp_bid AS DOUBLE)) AS avg_ssp_dsp_ratio,
    SUM(CASE WHEN i.logtype IS NULL THEN 0
             ELSE CAST(i.dsp_final_price AS DOUBLE) * (1 - CAST(r.fandian_ratio AS DOUBLE)) - CAST(i.ssp_final_price AS DOUBLE)
        END
    ) AS profit_final_final,
    SUM(CASE WHEN i.logtype IS NULL THEN 0
             ELSE CAST(i.dsp_final_price AS DOUBLE) * (1 - CAST(r.fandian_ratio AS DOUBLE))
        END
    ) AS revenue_final_final
  FROM ods_tmp.adx_media_resp_hi r
  LEFT JOIN ods.adx_imp_hi i
    ON r.request_id = i.request_id AND i.data_date = '%s'
  WHERE r.data_date = '%s'
    AND r.real_dsp_id = 136
    AND CAST(r.dsp_id AS INT) = %s
    AND CAST(r.data_hour AS INT) BETWEEN %d AND %d
    AND r.logtype IS NOT NULL
  GROUP BY CAST(r.data_hour AS INT), CAST(r.predict_fallback_reason AS STRING)
", DATE_VAL, DATE_VAL, DATE_VAL, DSP_ID, START_HOUR, END_HOUR)

raw_dt <- sdf_sql(sc, sql_str) |> collect() |> as.data.table()
num_cols <- setdiff(names(raw_dt), c("data_date", "data_hour", "fallback_reason"))
for (col in num_cols) raw_dt[, (col) := as.numeric(get(col))]

money_cols <- c("avg_dsp_bid", "avg_ssp_bid", "profit_final_final", "revenue_final_final")
for (col in intersect(money_cols, names(raw_dt))) {
  raw_dt[, (col) := get(col) / MONEY_DIVISOR]
}
raw_dt[, win_rate := ifelse(requests > 0, wins / requests, 0)]
fwrite(raw_dt, file.path(OUTPUT_DIR, "raw_by_hour_reason.csv"))

# 1) 实验组整体
overall_dt <- raw_dt[, .(
  requests = sum(requests),
  wins = sum(wins),
  avg_dsp_bid = weighted.mean(avg_dsp_bid, requests),
  avg_ssp_bid = weighted.mean(avg_ssp_bid, requests),
  avg_ssp_dsp_ratio = weighted.mean(avg_ssp_dsp_ratio, requests),
  profit_final_final = sum(profit_final_final),
  revenue_final_final = sum(revenue_final_final)
), by = .(data_date, bucket = ifelse(fallback_reason == "0", "control", "experiment"))]
overall_dt[, win_rate := ifelse(requests > 0, wins / requests, 0)]
overall_dt[, profit_per_req := ifelse(requests > 0, profit_final_final / requests, 0)]
overall_dt[, revenue_per_req := ifelse(requests > 0, revenue_final_final / requests, 0)]

# 2) 仅算法出价
algo_dt <- raw_dt[fallback_reason %in% c("0", "1"), .(
  requests = sum(requests),
  wins = sum(wins),
  avg_dsp_bid = weighted.mean(avg_dsp_bid, requests),
  avg_ssp_bid = weighted.mean(avg_ssp_bid, requests),
  avg_ssp_dsp_ratio = weighted.mean(avg_ssp_dsp_ratio, requests),
  profit_final_final = sum(profit_final_final),
  revenue_final_final = sum(revenue_final_final)
), by = .(data_date, bucket = ifelse(fallback_reason == "0", "control", "treatment"))]
algo_dt[, win_rate := ifelse(requests > 0, wins / requests, 0)]
algo_dt[, profit_per_req := ifelse(requests > 0, profit_final_final / requests, 0)]
algo_dt[, revenue_per_req := ifelse(requests > 0, revenue_final_final / requests, 0)]

fwrite(overall_dt, file.path(OUTPUT_DIR, "overall.csv"))
fwrite(algo_dt, file.path(OUTPUT_DIR, "algo.csv"))

calc_lift <- function(agg) {
  ctl <- agg[bucket == "control"]
  if (nrow(ctl) == 0) return(NULL)
  agg[, control_requests := ctl$requests]
  agg[, control_win_rate := ctl$win_rate]
  agg[, control_avg_ssp_bid := ctl$avg_ssp_bid]
  agg[, control_avg_ssp_dsp_ratio := ctl$avg_ssp_dsp_ratio]
  agg[, control_profit_per_req := ctl$profit_per_req]
  agg[, control_revenue_per_req := ctl$revenue_per_req]
  agg[, win_rate_lift := (win_rate - control_win_rate) / control_win_rate]
  agg[, ssp_bid_lift := (avg_ssp_bid - control_avg_ssp_bid) / control_avg_ssp_bid]
  agg[, ratio_lift := (avg_ssp_dsp_ratio - control_avg_ssp_dsp_ratio) / control_avg_ssp_dsp_ratio]
  agg[, profit_per_req_lift := (profit_per_req - control_profit_per_req) / abs(control_profit_per_req)]
  agg[, revenue_per_req_lift := (revenue_per_req - control_revenue_per_req) / control_revenue_per_req]
  agg[, profit_total_diff := profit_final_final - ctl$profit_final_final]
  agg[, revenue_total_diff := revenue_final_final - ctl$revenue_final_final]
  agg
}

overall_total <- calc_lift(overall_dt)
algo_total    <- calc_lift(algo_dt)

fwrite(overall_total, file.path(OUTPUT_DIR, "overall_with_lift.csv"))
fwrite(algo_total,    file.path(OUTPUT_DIR, "algo_with_lift.csv"))

message("\n── 实验组整体 vs 对照组 ──")
print(overall_total[, .(bucket, requests, wins,
                       win_rate = round(win_rate, 6),
                       avg_ssp_bid = round(avg_ssp_bid, 4),
                       avg_ssp_dsp_ratio = round(avg_ssp_dsp_ratio, 4),
                       profit_final_final = round(profit_final_final, 2),
                       revenue_final_final = round(revenue_final_final, 2),
                       profit_per_req = round(profit_per_req, 6),
                       revenue_per_req = round(revenue_per_req, 6))]
      [order(bucket)], row.names = FALSE)

message("\n── 仅算法出价 vs 对照组 ──")
print(algo_total[, .(bucket, requests, wins,
                    win_rate = round(win_rate, 6),
                    avg_ssp_bid = round(avg_ssp_bid, 4),
                    avg_ssp_dsp_ratio = round(avg_ssp_dsp_ratio, 4),
                    profit_final_final = round(profit_final_final, 2),
                    revenue_final_final = round(revenue_final_final, 2),
                    profit_per_req = round(profit_per_req, 6),
                    revenue_per_req = round(revenue_per_req, 6))]
      [order(bucket)], row.names = FALSE)

message("\n── 相对对照组的 lift ──")
print(overall_total[bucket != "control", .(
  bucket,
  win_rate_lift = round(win_rate_lift, 4),
  ssp_bid_lift = round(ssp_bid_lift, 4),
  profit_per_req_lift = round(profit_per_req_lift, 4),
  revenue_per_req_lift = round(revenue_per_req_lift, 4),
  profit_total_diff = round(profit_total_diff, 2),
  revenue_total_diff = round(revenue_total_diff, 2)
)], row.names = FALSE)

print(algo_total[bucket != "control", .(
  bucket,
  win_rate_lift = round(win_rate_lift, 4),
  ssp_bid_lift = round(ssp_bid_lift, 4),
  profit_per_req_lift = round(profit_per_req_lift, 4),
  revenue_per_req_lift = round(revenue_per_req_lift, 4),
  profit_total_diff = round(profit_total_diff, 2),
  revenue_total_diff = round(revenue_total_diff, 2)
)], row.names = FALSE)

message(sprintf("\n结果保存：%s", OUTPUT_DIR))
spark_disconnect(sc)
message("\n✅ 完成")
