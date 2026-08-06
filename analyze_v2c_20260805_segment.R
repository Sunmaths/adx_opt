# ============================================================
#  v2c 2026-08-05 线上 segment-level 效果分析（只读）
#
#  按 (SEG, dsp_tier) 对比 control / treatment / fallback，
#  用于诊断 v2c 离线预测与真实效果的差距。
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
DSP_ID <- if (length(args) >= 1) args[1] else "616"
ONLINE_DATE <- if (length(args) >= 2) args[2] else "20260805"
PROD_DATE <- if (length(args) >= 3) args[3] else "20260805"

OUTPUT_DIR <- file.path("output_all/online_effect", paste0("segment_effect_v2c_", ONLINE_DATE, "_dsp", DSP_ID))
dir.create(OUTPUT_DIR, showWarnings = FALSE, recursive = TRUE)

MONEY_DIVISOR <- 1000 * 100
seg_cols <- c("dsp_id", "os_label", "pkg_name", "hour_group", "fandian_ratio", "dsp_lo", "dsp_hi")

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
conf$spark.sql.shuffle.partitions <- "200"
conf$spark.sql.catalogImplementation <- "hive"
conf$spark.serializer <- "org.apache.spark.serializer.KryoSerializer"
conf$spark.kryo.registrationRequired <- "false"
conf$spark.sql.adaptive.enabled <- "true"

sc <- spark_connect(master = conf$spark.master, config = conf)

prod_path_csv <- file.path(
  "output_all",
  paste0("optimization_v6_portfolio_v2c_dsp", DSP_ID),
  "prod", PROD_DATE,
  "lookup_table_v6_spark_cluster_prod.csv"
)
prod_path_full <- file.path(
  "output_all",
  paste0("optimization_v6_portfolio_v2c_dsp", DSP_ID),
  "prod", PROD_DATE,
  "lookup_table_v6_spark_cluster_prod_full.csv"
)

prod_path <- ifelse(file.exists(prod_path_csv), prod_path_csv, prod_path_full)

if (!file.exists(prod_path)) {
  stop(sprintf("生产表不存在: %s / %s", prod_path_csv, prod_path_full))
}

prod_dt <- fread(prod_path, encoding = "UTF-8")
prod_dt <- prod_dt[, ..seg_cols]
prod_sdf <- sdf_copy_to(sc, as.data.frame(prod_dt), name = "v2c_prod_table", overwrite = TRUE)

sql_str <- sprintf("
  SELECT /*+ BROADCAST(p) */
    p.dsp_id,
    p.os_label,
    p.pkg_name,
    p.hour_group,
    p.fandian_ratio,
    p.dsp_lo,
    p.dsp_hi,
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
  INNER JOIN v2c_prod_table p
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
  GROUP BY p.dsp_id, p.os_label, p.pkg_name, p.hour_group, p.fandian_ratio,
           p.dsp_lo, p.dsp_hi,
           CASE WHEN CAST(r.predict_fallback_reason AS INT) = 0 THEN 'control'
                WHEN CAST(r.predict_fallback_reason AS INT) = 1 THEN 'treatment'
                ELSE 'fallback' END
", ONLINE_DATE, ONLINE_DATE, DSP_ID)

res_dt <- sdf_sql(sc, sql_str) |> collect() |> as.data.table()
num_cols <- setdiff(names(res_dt), c(seg_cols, "bucket"))
for (col in num_cols) res_dt[, (col) := as.numeric(get(col))]

money_cols <- c("avg_dsp_bid", "avg_ssp_bid", "profit_bid_bid", "profit_final_final",
                "revenue_bid_bid", "revenue_final_final")
for (col in intersect(money_cols, names(res_dt))) {
  res_dt[, (col) := get(col) / MONEY_DIVISOR]
}
res_dt[, win_rate := ifelse(requests > 0, wins / requests, 0)]

fwrite(res_dt, file.path(OUTPUT_DIR, paste0("segment_level_", ONLINE_DATE, ".csv")))

# 聚合 overall
overall_dt <- res_dt[, .(
  requests = sum(requests),
  wins = sum(wins),
  avg_dsp_bid = weighted.mean(avg_dsp_bid, requests),
  avg_ssp_bid = weighted.mean(avg_ssp_bid, requests),
  avg_ssp_dsp_ratio = weighted.mean(avg_ssp_dsp_ratio, requests),
  profit_final_final = sum(profit_final_final),
  revenue_final_final = sum(revenue_final_final),
  profit_bid_bid = sum(profit_bid_bid),
  revenue_bid_bid = sum(revenue_bid_bid)
), by = bucket]
overall_dt[, win_rate := ifelse(requests > 0, wins / requests, 0)]
overall_dt[, profit_per_req := profit_final_final / requests]
overall_dt[, revenue_per_req := revenue_final_final / requests]
fwrite(overall_dt, file.path(OUTPUT_DIR, "overall_summary.csv"))

spark_disconnect(sc)
message(sprintf("\n结果保存：%s", OUTPUT_DIR))
message("✅ 完成")
