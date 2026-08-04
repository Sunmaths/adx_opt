# ============================================================
#  Scheme 4d 线上效果 — 按生产表覆盖范围匹配后的 control vs treatment 评估
#
#  目的：解决 control vs experiment 汇总时的选择偏误。
#        只比较命中生产表的请求：control（命中但走老价） vs treatment（命中且走新价）。
#        这才是线上版本的离线 OOS 真实对应。
#
#  用法：
#    Rscript evaluate_postfix_matched.R [online_date] [prod_date] [dsp_id]
#
#  示例：
#    Rscript evaluate_postfix_matched.R 20260801 20260731 616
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
ONLINE_DATE <- if (length(args) >= 1) args[1] else "20260801"
PROD_DATE   <- if (length(args) >= 2) args[2] else "20260731"
DSP_ID      <- if (length(args) >= 3) args[3] else "616"

OUTPUT_DIR <- file.path("output_all/online_effect", paste0("postfix_matched_", ONLINE_DATE, "_dsp", DSP_ID))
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

# ── 读取生产表 ─────────────────────────────────────────────
prod_path <- file.path(
  "output_all",
  paste0("optimization_v6_scheme4d_dsp", DSP_ID, "_sf100"),
  "prod", PROD_DATE,
  "lookup_table_v6_spark_cluster_prod.csv"
)

if (!file.exists(prod_path)) {
  stop(sprintf("生产表不存在: %s", prod_path))
}

prod_dt <- fread(prod_path, encoding = "UTF-8")
prod_dt <- prod_dt[, .(dsp_id, os_label, pkg_name, hour_group, fandian_ratio, dsp_lo, dsp_hi, recommended_ssp_bid)]
prod_sdf <- sdf_copy_to(sc, as.data.frame(prod_dt), name = "prod_table", overwrite = TRUE)

# ── 线上请求 + 生产表匹配 ──────────────────────────────────
# Hive 原始表只有 os / data_hour，需要在这里转成 os_label / hour_group 再匹配
sql_str <- sprintf("
  SELECT /*+ BROADCAST(p) */
    CASE WHEN CAST(r.data_hour AS INT) <= 14 THEN '00-14' ELSE '15-23' END AS period,
    CASE WHEN CAST(r.predict_fallback_reason AS INT) = 0 THEN 'control'
         WHEN CAST(r.predict_fallback_reason AS INT) = 1 THEN 'treatment'
         ELSE 'fallback' END AS bucket,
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
  INNER JOIN prod_table p
    ON CAST(r.dsp_id AS INT) = p.dsp_id
   AND CASE WHEN r.os = 1 THEN 'Android' WHEN r.os = 2 THEN 'iOS' ELSE 'Other' END = p.os_label
   AND r.pkg_name = p.pkg_name
   AND CASE WHEN CAST(r.data_hour AS INT) BETWEEN 0 AND 6 THEN '夜间(0-6)'
            WHEN CAST(r.data_hour AS INT) BETWEEN 7 AND 12 THEN '上午(7-12)'
            WHEN CAST(r.data_hour AS INT) BETWEEN 13 AND 18 THEN '下午(13-18)'
            ELSE '晚间(19-23)' END = p.hour_group
   AND CAST(r.fandian_ratio AS DOUBLE) = p.fandian_ratio
   AND CAST(r.dsp_bid AS DOUBLE) >= p.dsp_lo
   AND CAST(r.dsp_bid AS DOUBLE) <= p.dsp_hi
  WHERE r.data_date = '%s'
    AND r.real_dsp_id = 136
    AND CAST(r.dsp_id AS INT) = %s
    AND r.logtype IS NOT NULL
  GROUP BY CASE WHEN CAST(r.data_hour AS INT) <= 14 THEN '00-14' ELSE '15-23' END,
           CASE WHEN CAST(r.predict_fallback_reason AS INT) = 0 THEN 'control'
                WHEN CAST(r.predict_fallback_reason AS INT) = 1 THEN 'treatment'
                ELSE 'fallback' END
", ONLINE_DATE, ONLINE_DATE, DSP_ID)

res_dt <- sdf_sql(sc, sql_str) |> collect() |> as.data.table()
num_cols <- setdiff(names(res_dt), c("period", "bucket"))
for (col in num_cols) res_dt[, (col) := as.numeric(get(col))]

money_cols <- c("avg_dsp_bid", "avg_ssp_bid", "profit_bid_bid", "profit_final_final",
                "revenue_bid_bid", "revenue_final_final")
for (col in intersect(money_cols, names(res_dt))) {
  res_dt[, (col) := get(col) / MONEY_DIVISOR]
}
res_dt[, win_rate := ifelse(requests > 0, wins / requests, 0)]

fwrite(res_dt, file.path(OUTPUT_DIR, "postfix_matched_by_period.csv"))

# ── 汇总 ───────────────────────────────────────────────────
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

fwrite(agg_dt, file.path(OUTPUT_DIR, "postfix_matched_by_period_agg.csv"))

# ── 跨时段总计 ─────────────────────────────────────────────
total_dt <- agg_dt[, .(
  requests = sum(requests),
  wins = sum(wins),
  win_rate = sum(wins) / sum(requests),
  avg_dsp_bid = weighted.mean(avg_dsp_bid, requests),
  avg_ssp_bid = weighted.mean(avg_ssp_bid, requests),
  avg_ratio = weighted.mean(avg_ratio, requests),
  profit_bid_bid = sum(profit_bid_bid),
  profit_final_final = sum(profit_final_final),
  revenue_bid_bid = sum(revenue_bid_bid),
  revenue_final_final = sum(revenue_final_final)
), by = bucket]

fwrite(total_dt, file.path(OUTPUT_DIR, "postfix_matched_total.csv"))

message(sprintf("\n=== Scheme 4d 匹配后线上效果（%s online vs prod %s）===", ONLINE_DATE, PROD_DATE))
message("\n── 分时段 ──")
print(agg_dt[, .(period, bucket, requests, wins,
                 win_rate = round(win_rate, 6),
                 avg_ratio = round(avg_ratio, 4),
                 revenue_final_final = round(revenue_final_final, 2),
                 profit_final_final = round(profit_final_final, 2))]
      [order(period, bucket)], row.names = FALSE)

message("\n── 总计 ──")
print(total_dt[, .(bucket, requests, wins,
                   win_rate = round(win_rate, 6),
                   avg_ratio = round(avg_ratio, 4),
                   revenue_final_final = round(revenue_final_final, 2),
                   profit_final_final = round(profit_final_final, 2))]
      [order(bucket)], row.names = FALSE)

spark_disconnect(sc)
message(sprintf("\n结果保存：%s", OUTPUT_DIR))
message("\n✅ 完成")
