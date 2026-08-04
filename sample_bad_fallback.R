# ============================================================
#  抽样 -1 fallback 的亏损记录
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
SAMPLE_N <- if (length(args) >= 3) as.integer(args[3]) else 50L

OUTPUT_DIR <- file.path("output_all/online_effect", paste0("bad_fallback_samples_", DATE_VAL, "_dsp", DSP_ID))
dir.create(OUTPUT_DIR, showWarnings = FALSE, recursive = TRUE)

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
    r.request_id,
    CAST(r.data_hour AS INT) AS data_hour,
    CAST(r.dsp_id AS INT) AS dsp_id,
    r.pkg_name,
    CAST(r.os AS INT) AS os,
    CAST(r.dsp_bid AS DOUBLE) AS dsp_bid,
    CAST(r.ssp_bid AS DOUBLE) AS ssp_bid,
    CAST(r.predict_price AS DOUBLE) AS predict_price,
    CAST(r.fandian_ratio AS DOUBLE) AS fandian_ratio,
    CAST(i.dsp_final_price AS DOUBLE) AS dsp_final_price,
    CAST(i.ssp_final_price AS DOUBLE) AS ssp_final_price,
    CAST(r.dsp_bid AS DOUBLE) * (1 - CAST(r.fandian_ratio AS DOUBLE)) AS eff_rev_bid,
    CAST(i.dsp_final_price AS DOUBLE) * (1 - CAST(r.fandian_ratio AS DOUBLE)) AS eff_rev_final,
    CAST(r.ssp_bid AS DOUBLE) - CAST(r.dsp_bid AS DOUBLE) * (1 - CAST(r.fandian_ratio AS DOUBLE)) AS loss_bid,
    CAST(i.ssp_final_price AS DOUBLE) - CAST(i.dsp_final_price AS DOUBLE) * (1 - CAST(r.fandian_ratio AS DOUBLE)) AS loss_final
  FROM ods_tmp.adx_media_resp_hi r
  LEFT JOIN ods.adx_imp_hi i
    ON r.request_id = i.request_id AND i.data_date = '%s'
  WHERE r.data_date = '%s'
    AND r.real_dsp_id = 136
    AND CAST(r.dsp_id AS INT) = %s
    AND r.logtype IS NOT NULL
    AND CAST(r.predict_fallback_reason AS INT) = -1
    AND i.logtype IS NOT NULL
    AND CAST(i.ssp_final_price AS DOUBLE) > CAST(i.dsp_final_price AS DOUBLE) * (1 - CAST(r.fandian_ratio AS DOUBLE))
  ORDER BY r.request_id
  LIMIT %s
", DATE_VAL, DATE_VAL, DSP_ID, SAMPLE_N)

sample_sdf <- sdf_sql(sc, sql_str)
sample_dt <- sample_sdf |> collect() |> as.data.table()

num_cols <- c("data_hour", "dsp_id", "os", "dsp_bid", "ssp_bid", "predict_price",
              "fandian_ratio", "dsp_final_price", "ssp_final_price", "eff_rev_bid",
              "eff_rev_final", "loss_bid", "loss_final")
for (col in intersect(num_cols, names(sample_dt))) {
  sample_dt[, (col) := as.numeric(get(col))]
}

# pkg_name 保持字符
sample_dt[, pkg_name := as.character(pkg_name)]

out_path <- file.path(OUTPUT_DIR, "bad_fallback_samples.csv")
fwrite(sample_dt, out_path)

message(sprintf("抽样 %d 条 -1 fallback 亏损记录", nrow(sample_dt)))
message(sprintf("保存路径：%s", out_path))
print(sample_dt[1:min(10, nrow(sample_dt))], row.names = FALSE)

spark_disconnect(sc)
message("\n✅ 完成")
