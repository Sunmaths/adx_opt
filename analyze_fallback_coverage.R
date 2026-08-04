# ============================================================
#  分析 fallback 覆盖率及多天数据能否提升覆盖
# ============================================================
#
#  用法：
#    Rscript analyze_fallback_coverage.R [eval_date] [train_start] [train_end] [dsp_id]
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
EVAL_DATE   <- if (length(args) >= 1) args[1] else "20260716"
TRAIN_START <- if (length(args) >= 2) args[2] else "20260709"
TRAIN_END   <- if (length(args) >= 3) args[3] else "20260715"
DSP_ID      <- if (length(args) >= 4) args[4] else "616"

OUTPUT_DIR <- file.path("output_all/online_effect", paste0("fallback_coverage_", EVAL_DATE, "_dsp", DSP_ID))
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

# ── 1. fallback reason 分布 ───────────────────────────────
dist_sql <- sprintf("
  SELECT
    CAST(r.predict_fallback_reason AS STRING) AS fallback_reason,
    COUNT(*) AS requests,
    SUM(CASE WHEN i.logtype IS NULL THEN 0 ELSE 1 END) AS wins
  FROM ods_tmp.adx_media_resp_hi r
  LEFT JOIN ods.adx_imp_hi i
    ON r.request_id = i.request_id AND i.data_date = '%s'
  WHERE r.data_date = '%s'
    AND r.real_dsp_id = 136
    AND CAST(r.dsp_id AS INT) = %s
    AND r.logtype IS NOT NULL
  GROUP BY CAST(r.predict_fallback_reason AS STRING)
  ORDER BY fallback_reason
", EVAL_DATE, EVAL_DATE, DSP_ID)

dist_dt <- sdf_sql(sc, dist_sql) |> collect() |> as.data.table()
dist_dt[, requests := as.numeric(requests)]
dist_dt[, wins := as.numeric(wins)]
dist_dt[, group_name := fcase(
  fallback_reason == "1", "treatment",
  fallback_reason == "0", "control",
  fallback_reason %in% c("-1","-2","-3","-4","-5"), "fallback",
  default = "unknown"
)]

fwrite(dist_dt, file.path(OUTPUT_DIR, "fallback_reason_distribution.csv"))

# ── 2. 评估日 -1 segment 在训练期累计样本 ──────────────────
# 先提取评估日的 -1 segment
seg_sql <- sprintf("
  SELECT
    r.pkg_name,
    CAST(r.os AS INT) AS os,
    CAST(r.data_hour AS INT) AS data_hour,
    CAST(r.fandian_ratio AS DOUBLE) AS fandian_ratio,
    CAST(r.bidfloor_ratio AS STRING) AS bidfloor_ratio,
    COUNT(*) AS eval_requests
  FROM ods_tmp.adx_media_resp_hi r
  WHERE r.data_date = '%s'
    AND r.real_dsp_id = 136
    AND CAST(r.dsp_id AS INT) = %s
    AND r.logtype IS NOT NULL
    AND CAST(r.predict_fallback_reason AS INT) = -1
  GROUP BY r.pkg_name, CAST(r.os AS INT), CAST(r.data_hour AS INT),
           CAST(r.fandian_ratio AS DOUBLE), CAST(r.bidfloor_ratio AS STRING)
", EVAL_DATE, DSP_ID)

eval_seg_dt <- sdf_sql(sc, seg_sql) |> collect() |> as.data.table()
for (col in c("os","data_hour","fandian_ratio","eval_requests")) eval_seg_dt[, (col) := as.numeric(get(col))]

seg_tbl_name <- "tmp_eval_minus1_segments"
copy_to(sc, eval_seg_dt, seg_tbl_name, overwrite = TRUE)

# 计算这些 segment 在训练期的累计请求
train_sql <- sprintf("
  SELECT
    s.pkg_name,
    s.os,
    s.data_hour,
    s.fandian_ratio,
    s.bidfloor_ratio,
    COUNT(*) AS train_requests,
    SUM(CASE WHEN i.logtype IS NULL THEN 0 ELSE 1 END) AS train_wins
  FROM ods_tmp.adx_media_resp_hi r
  INNER JOIN %s s
    ON r.pkg_name = s.pkg_name
   AND CAST(r.os AS INT) = s.os
   AND CAST(r.data_hour AS INT) = s.data_hour
   AND CAST(r.fandian_ratio AS DOUBLE) = s.fandian_ratio
   AND CAST(r.bidfloor_ratio AS STRING) = s.bidfloor_ratio
  LEFT JOIN ods.adx_imp_hi i
    ON r.request_id = i.request_id AND i.data_date BETWEEN '%s' AND '%s'
  WHERE r.data_date BETWEEN '%s' AND '%s'
    AND r.real_dsp_id = 136
    AND CAST(r.dsp_id AS INT) = %s
    AND r.logtype IS NOT NULL
  GROUP BY s.pkg_name, s.os, s.data_hour, s.fandian_ratio, s.bidfloor_ratio
", seg_tbl_name, TRAIN_START, TRAIN_END, TRAIN_START, TRAIN_END, DSP_ID)

train_dt <- sdf_sql(sc, train_sql) |> collect() |> as.data.table()
for (col in c("os","data_hour","fandian_ratio","train_requests","train_wins")) train_dt[, (col) := as.numeric(get(col))]

merged_dt <- merge(eval_seg_dt, train_dt, by = c("pkg_name","os","data_hour","fandian_ratio","bidfloor_ratio"), all.x = TRUE)
merged_dt[is.na(train_requests), train_requests := 0]
merged_dt[is.na(train_wins), train_wins := 0]

# 看不同 min sample threshold 下能覆盖多少 -1 请求
thresholds <- c(50, 100, 200, 500, 1000)
coverage_dt <- rbindlist(lapply(thresholds, function(th) {
  covered <- merged_dt[train_requests >= th, sum(eval_requests)]
  total <- sum(merged_dt$eval_requests)
  data.table(
    min_train_samples = th,
    covered_minus1_requests = covered,
    total_minus1_requests = total,
    coverage_rate = round(covered / total, 4)
  )
}))

fwrite(merged_dt, file.path(OUTPUT_DIR, "minus1_segments_train_samples.csv"))
fwrite(coverage_dt, file.path(OUTPUT_DIR, "minus1_coverage_by_threshold.csv"))

# ── 3. -2 / -3 的 dsp_bid 分布（与 treatment 对比）────────────
tier_sql <- sprintf("
  SELECT
    CAST(r.predict_fallback_reason AS STRING) AS fallback_reason,
    PERCENTILE_APPROX(CAST(r.dsp_bid AS DOUBLE), 0.01) AS p01,
    PERCENTILE_APPROX(CAST(r.dsp_bid AS DOUBLE), 0.05) AS p05,
    PERCENTILE_APPROX(CAST(r.dsp_bid AS DOUBLE), 0.10) AS p10,
    PERCENTILE_APPROX(CAST(r.dsp_bid AS DOUBLE), 0.25) AS p25,
    PERCENTILE_APPROX(CAST(r.dsp_bid AS DOUBLE), 0.50) AS p50,
    PERCENTILE_APPROX(CAST(r.dsp_bid AS DOUBLE), 0.75) AS p75,
    PERCENTILE_APPROX(CAST(r.dsp_bid AS DOUBLE), 0.90) AS p90,
    PERCENTILE_APPROX(CAST(r.dsp_bid AS DOUBLE), 0.95) AS p95,
    PERCENTILE_APPROX(CAST(r.dsp_bid AS DOUBLE), 0.99) AS p99
  FROM ods_tmp.adx_media_resp_hi r
  WHERE r.data_date = '%s'
    AND r.real_dsp_id = 136
    AND CAST(r.dsp_id AS INT) = %s
    AND r.logtype IS NOT NULL
    AND CAST(r.predict_fallback_reason AS INT) IN (1, -2, -3)
  GROUP BY CAST(r.predict_fallback_reason AS STRING)
  ORDER BY fallback_reason
", EVAL_DATE, DSP_ID)

tier_dt <- sdf_sql(sc, tier_sql) |> collect() |> as.data.table()
for (col in setdiff(names(tier_dt), "fallback_reason")) tier_dt[, (col) := as.numeric(get(col))]

fwrite(tier_dt, file.path(OUTPUT_DIR, "dsp_bid_distribution_by_reason.csv"))

# ── 输出 ──
message(sprintf("\n=== %s fallback 覆盖率分析 ===", EVAL_DATE))
message("\n── fallback reason 分布 ──")
print(dist_dt[, .(fallback_reason, group_name, requests, wins,
                  pct_of_eval = round(requests / sum(requests[group_name != 'control']), 4))]
      [order(fallback_reason)], row.names = FALSE)

message("\n── 用 %s~%s 训练期样本覆盖评估日 -1 segment ──", TRAIN_START, TRAIN_END)
print(coverage_dt, row.names = FALSE)

message("\n── -2 / -3 / treatment 的 dsp_bid 分位数 ──")
print(tier_dt[, .(fallback_reason, p10 = round(p10,0), p25 = round(p25,0),
                  p50 = round(p50,0), p75 = round(p75,0), p90 = round(p90,0),
                  p95 = round(p95,0), p99 = round(p99,0))], row.names = FALSE)

message(sprintf("\n结果保存：%s", OUTPUT_DIR))

spark_disconnect(sc)
message("\n✅ 完成")
