# ============================================================
#  验证利润公式：比较 dsp_bid/ssp_bid vs final_price 口径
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

OUTPUT_DIR <- file.path("output_all/online_effect", paste0("verify_profit_", DATE_VAL, "_dsp", DSP_ID))
dir.create(OUTPUT_DIR, showWarnings = FALSE, recursive = TRUE)

message(sprintf("验证日期：%s，dsp_id：%s", DATE_VAL, DSP_ID))

conf <- spark_config()
conf$spark.master <- "yarn"
local_ips <- tryCatch(system("hostname -I", intern = TRUE), error = function(e) NULL)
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

sql_str <- sprintf("
  SELECT
    CAST(r.predict_fallback_reason AS STRING) AS fallback_reason,
    COUNT(*) AS requests,
    SUM(CASE WHEN i.logtype IS NULL THEN 0 ELSE 1 END) AS wins,
    AVG(CASE WHEN i.logtype IS NULL THEN 0 ELSE 1 END) AS win_rate,
    AVG(CAST(r.dsp_bid AS DOUBLE)) AS avg_dsp_bid,
    AVG(CASE WHEN i.logtype IS NULL THEN NULL ELSE CAST(i.dsp_final_price AS DOUBLE) END) AS avg_dsp_final_price,
    AVG(CAST(r.ssp_bid AS DOUBLE)) AS avg_ssp_bid,
    AVG(CASE WHEN i.logtype IS NULL THEN NULL ELSE CAST(i.ssp_final_price AS DOUBLE) END) AS avg_ssp_final_price,
    AVG(CAST(r.fandian_ratio AS DOUBLE)) AS avg_fandian_ratio,
    AVG(CAST(r.dsp_bid AS DOUBLE) * (1 - CAST(r.fandian_ratio AS DOUBLE))) AS avg_eff_rev_bid,
    AVG(CASE WHEN i.logtype IS NULL THEN NULL ELSE CAST(i.dsp_final_price AS DOUBLE) * (1 - CAST(r.fandian_ratio AS DOUBLE)) END) AS avg_eff_rev_final,
    AVG(CASE WHEN CAST(r.predict_fallback_reason AS INT) = 1 THEN CAST(r.predict_price AS DOUBLE) ELSE CAST(r.ssp_bid AS DOUBLE) END) AS avg_applied_ssp_bid,
    SUM(
      (CASE WHEN i.logtype IS NULL THEN 0 ELSE 1 END) *
      (CAST(r.dsp_bid AS DOUBLE) * (1 - CAST(r.fandian_ratio AS DOUBLE)) -
       CASE WHEN CAST(r.predict_fallback_reason AS INT) = 1 THEN CAST(r.predict_price AS DOUBLE)
            ELSE CAST(r.ssp_bid AS DOUBLE) END)
    ) AS profit_bid_bid,
    SUM(
      CASE WHEN i.logtype IS NULL THEN 0
           ELSE CAST(i.dsp_final_price AS DOUBLE) * (1 - CAST(r.fandian_ratio AS DOUBLE)) - CAST(i.ssp_final_price AS DOUBLE)
      END
    ) AS profit_final_final,
    SUM(CASE WHEN (CASE WHEN i.logtype IS NULL THEN 0 ELSE 1 END) = 1
              AND CAST(r.ssp_bid AS DOUBLE) > CAST(r.dsp_bid AS DOUBLE) * (1 - CAST(r.fandian_ratio AS DOUBLE))
             THEN 1 ELSE 0 END) AS n_bad_wins_bid,
    SUM(CASE WHEN (CASE WHEN i.logtype IS NULL THEN 0 ELSE 1 END) = 1
              AND CAST(i.ssp_final_price AS DOUBLE) > CAST(i.dsp_final_price AS DOUBLE) * (1 - CAST(r.fandian_ratio AS DOUBLE))
             THEN 1 ELSE 0 END) AS n_bad_wins_final
  FROM ods_tmp.adx_media_resp_hi r
  LEFT JOIN ods.adx_imp_hi i
    ON r.request_id = i.request_id AND i.data_date = '%s'
  WHERE r.data_date = '%s'
    AND r.real_dsp_id = 136
    AND CAST(r.dsp_id AS INT) = %s
    AND r.logtype IS NOT NULL
  GROUP BY CAST(r.predict_fallback_reason AS STRING)
  ORDER BY fallback_reason
", DATE_VAL, DATE_VAL, DSP_ID)

res_sdf <- sdf_sql(sc, sql_str)
res_dt <- res_sdf |> collect() |> as.data.table()

num_cols <- setdiff(names(res_dt), "fallback_reason")
for (col in num_cols) res_dt[, (col) := as.numeric(get(col))]

res_dt[, group_name := fcase(
  fallback_reason == "1", "treatment",
  fallback_reason == "0", "control",
  fallback_reason %in% c("-1","-2","-3","-4","-5"), "fallback",
  default = "unknown"
)]

setorder(res_dt, group_name, fallback_reason)

message("\n── 利润公式验证（多口径）──")
print(res_dt[, .(fallback_reason, group_name, requests, wins, win_rate = round(win_rate, 6),
                 avg_dsp_bid = round(avg_dsp_bid, 2),
                 avg_dsp_final_price = round(avg_dsp_final_price, 2),
                 avg_ssp_bid = round(avg_ssp_bid, 2),
                 avg_ssp_final_price = round(avg_ssp_final_price, 2),
                 avg_fandian_ratio = round(avg_fandian_ratio, 4),
                 avg_eff_rev_bid = round(avg_eff_rev_bid, 2),
                 avg_eff_rev_final = round(avg_eff_rev_final, 2),
                 avg_applied_ssp_bid = round(avg_applied_ssp_bid, 2),
                 profit_bid_bid = round(profit_bid_bid, 2),
                 profit_final_final = round(profit_final_final, 2),
                 n_bad_wins_bid, n_bad_wins_final)], row.names = FALSE)

fwrite(res_dt, file.path(OUTPUT_DIR, "profit_formula_verify.csv"))
message(sprintf("\n结果已保存：%s", file.path(OUTPUT_DIR, "profit_formula_verify.csv")))

spark_disconnect(sc)
message("\n✅ 验证完成")
