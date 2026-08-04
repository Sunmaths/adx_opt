# ============================================================
#  线上真实效果回收：2026-07-28 ~ 2026-08-01
#
#  输出两类对比：
#    1. 实验组整体（predict_fallback_reason != 0） vs 对照组（=0）
#    2. 仅算法出价（predict_fallback_reason = 1） vs 对照组（=0）
#
#  用法：
#    Rscript evaluate_online_effect_0728_0801.R [dsp_id]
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
DSP_ID   <- if (length(args) >= 1) args[1] else "616"
DATE_SEQ <- c("20260728", "20260729", "20260730", "20260731", "20260801")

OUTPUT_DIR <- file.path("output_all/online_effect", paste0("online_effect_0728_0801_dsp", DSP_ID))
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

# ── 按天拉取 control / treatment / fallback 汇总 ─────────────
all_day_list <- list()

for (DATE_VAL in DATE_SEQ) {
  message(sprintf("\n=== 处理 %s ===", DATE_VAL))

  sql_str <- sprintf("
    SELECT
      '%s' AS data_date,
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
      AND r.logtype IS NOT NULL
    GROUP BY CAST(r.predict_fallback_reason AS STRING)
  ", DATE_VAL, DATE_VAL, DATE_VAL, DSP_ID)

  day_dt <- sdf_sql(sc, sql_str) |> collect() |> as.data.table()
  num_cols <- setdiff(names(day_dt), c("data_date", "fallback_reason"))
  for (col in num_cols) day_dt[, (col) := as.numeric(get(col))]

  money_cols <- c("avg_dsp_bid", "avg_ssp_bid", "profit_final_final", "revenue_final_final")
  for (col in intersect(money_cols, names(day_dt))) {
    day_dt[, (col) := get(col) / MONEY_DIVISOR]
  }

  day_dt[, win_rate := ifelse(requests > 0, wins / requests, 0)]
  all_day_list[[DATE_VAL]] <- day_dt
}

raw_dt <- rbindlist(all_day_list, use.names = TRUE, fill = TRUE)
fwrite(raw_dt, file.path(OUTPUT_DIR, "raw_by_reason_by_date.csv"))

# ── 构造两类实验组 ──────────────────────────────────────────
# 1) 整体实验组：reason != 0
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

# 2) 仅算法出价：reason == 1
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

fwrite(overall_dt, file.path(OUTPUT_DIR, "overall_by_date.csv"))
fwrite(algo_dt, file.path(OUTPUT_DIR, "algo_by_date.csv"))

# ── 跨天总计 ────────────────────────────────────────────────
summarize_total <- function(dt) {
  agg <- dt[, .(
    requests = sum(requests),
    wins = sum(wins),
    avg_dsp_bid = weighted.mean(avg_dsp_bid, requests),
    avg_ssp_bid = weighted.mean(avg_ssp_bid, requests),
    avg_ssp_dsp_ratio = weighted.mean(avg_ssp_dsp_ratio, requests),
    profit_final_final = sum(profit_final_final),
    revenue_final_final = sum(revenue_final_final)
  ), by = bucket]
  agg[, win_rate := ifelse(requests > 0, wins / requests, 0)]
  agg[, profit_per_req := ifelse(requests > 0, profit_final_final / requests, 0)]
  agg[, revenue_per_req := ifelse(requests > 0, revenue_final_final / requests, 0)]
  agg
}

overall_total <- summarize_total(overall_dt)
algo_total    <- summarize_total(algo_dt)

fwrite(overall_total, file.path(OUTPUT_DIR, "overall_total.csv"))
fwrite(algo_total,    file.path(OUTPUT_DIR, "algo_total.csv"))

# ── 计算 lift（相对 control） ─────────────────────────────────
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

overall_total <- calc_lift(overall_total)
algo_total    <- calc_lift(algo_total)

fwrite(overall_total, file.path(OUTPUT_DIR, "overall_total_with_lift.csv"))
fwrite(algo_total,    file.path(OUTPUT_DIR, "algo_total_with_lift.csv"))

# ── 打印汇总 ────────────────────────────────────────────────
message("\n=== 2026-07-28 ~ 2026-08-01 线上真实效果汇总 ===")
message("\n── 实验组整体 vs 对照组 ──")
print(overall_total[, .(bucket, requests, wins,
                       win_rate = round(win_rate, 6),
                       avg_ssp_bid = round(avg_ssp_bid, 2),
                       avg_ssp_dsp_ratio = round(avg_ssp_dsp_ratio, 4),
                       profit_final_final = round(profit_final_final, 2),
                       revenue_final_final = round(revenue_final_final, 2),
                       profit_per_req = round(profit_per_req, 4),
                       revenue_per_req = round(revenue_per_req, 4))]
      [order(bucket)], row.names = FALSE)

message("\n── 仅算法出价 vs 对照组 ──")
print(algo_total[, .(bucket, requests, wins,
                    win_rate = round(win_rate, 6),
                    avg_ssp_bid = round(avg_ssp_bid, 2),
                    avg_ssp_dsp_ratio = round(avg_ssp_dsp_ratio, 4),
                    profit_final_final = round(profit_final_final, 2),
                    revenue_final_final = round(revenue_final_final, 2),
                    profit_per_req = round(profit_per_req, 4),
                    revenue_per_req = round(revenue_per_req, 4))]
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
