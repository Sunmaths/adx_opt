# ============================================================
#  多日期利润公式验证：bid vs final_price 口径
# ============================================================
#
#  用法：
#    Rscript verify_profit_formula_multiday.R [start_date] [end_date] [dsp_id]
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
START_DATE <- if (length(args) >= 1) args[1] else "20260712"
END_DATE   <- if (length(args) >= 2) args[2] else "20260715"
DSP_ID     <- if (length(args) >= 3) args[3] else "616"

OUTPUT_DIR <- file.path("output_all/online_effect", paste0("verify_profit_", START_DATE, "_", END_DATE, "_dsp", DSP_ID))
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

date_seq <- format(seq(as.Date(START_DATE, "%Y%m%d"), as.Date(END_DATE, "%Y%m%d"), by = "day"), "%Y%m%d")

all_dt <- rbindlist(lapply(date_seq, function(date_val) {
  message(sprintf("处理日期：%s", date_val))
  sql_str <- sprintf("
    SELECT
      '%s' AS data_date,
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
  ", date_val, date_val, date_val, DSP_ID)

  res_sdf <- sdf_sql(sc, sql_str)
  res_dt <- res_sdf |> collect() |> as.data.table()
  num_cols <- setdiff(names(res_dt), c("data_date", "fallback_reason"))
  for (col in num_cols) res_dt[, (col) := as.numeric(get(col))]
  res_dt
}), fill = TRUE)

all_dt[, group_name := fcase(
  fallback_reason == "1", "treatment",
  fallback_reason == "0", "control",
  fallback_reason %in% c("-1","-2","-3","-4","-5"), "fallback",
  default = "unknown"
)]

setorder(all_dt, data_date, group_name, fallback_reason)

out_path <- file.path(OUTPUT_DIR, "profit_formula_verify_multiday.csv")
fwrite(all_dt, out_path)

message("\n── 多日期利润公式验证 ──")
print(all_dt[, .(data_date, fallback_reason, group_name, requests, wins,
                 avg_dsp_bid = round(avg_dsp_bid,2),
                 avg_ssp_bid = round(avg_ssp_bid,2),
                 avg_eff_rev_bid = round(avg_eff_rev_bid,2),
                 avg_applied_ssp_bid = round(avg_applied_ssp_bid,2),
                 profit_bid_bid = round(profit_bid_bid,2),
                 profit_final_final = round(profit_final_final,2),
                 n_bad_wins_bid, n_bad_wins_final)], row.names = FALSE)

message(sprintf("\n结果已保存：%s", out_path))

spark_disconnect(sc)
message("\n✅ 完成")
