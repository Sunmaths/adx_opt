# ============================================================
#  线上效果深排：分流随机性 / 价格效应 / cap 绑定 / 同价位赢价率
#
#  用法：Rscript diag_effect_deep.R [dsp_id] [real_dsp_id] [dates]
# ============================================================

library(sparklyr)
library(dplyr)
library(dbplyr)
library(data.table)

args <- commandArgs(trailingOnly = TRUE)
DSP_ID   <- args[1]; REAL_DSP <- args[2]; DATES <- args[3]

conf <- spark_config()
conf$spark.sql.catalogImplementation <- "hive"
conf$spark.driver.host <- Sys.getenv("SPARK_DRIVER_HOST", "192.168.62.178")
conf$spark.driver.bindAddress <- "0.0.0.0"
conf$spark.submit.deployMode <- "client"
conf[["sparklyr.shell.driver-memory"]] <- "8g"
conf$spark.executor.memory <- "4g"
conf$spark.executor.instances <- 4L
sc <- spark_connect(master = "yarn", config = conf)

# 分组口径：control=0 / treatment=1（其余排除）
sql <- sprintf("
WITH base AS (
  SELECT CAST(r.data_date AS INT) AS dd,
         CAST(r.predict_fallback_reason AS INT) AS reason,
         CAST(r.dsp_bid AS DOUBLE) AS dsp_bid,
         CAST(r.fandian_ratio AS DOUBLE) AS fandian,
         CASE WHEN CAST(r.predict_fallback_reason AS INT) = 1
              THEN CAST(r.predict_price AS DOUBLE) ELSE CAST(r.ssp_bid AS DOUBLE) END AS applied_ssp,
         CASE WHEN i.logtype IS NULL THEN 0 ELSE 1 END AS win
  FROM ods_tmp.adx_media_resp_hi r
  LEFT JOIN ods.adx_imp_hi i
    ON r.request_id = i.request_id AND i.data_date = r.data_date
  WHERE r.data_date IN (%s)
    AND r.logtype IS NOT NULL
    AND CAST(r.dsp_id AS INT) = %s AND r.real_dsp_id = '%s'
    AND CAST(r.predict_fallback_reason AS INT) IN (0, 1)
),
grouped AS (
  SELECT dd, reason,
         COUNT(1) AS n,
         AVG(dsp_bid) AS avg_dsp_bid,
         percentile_approx(dsp_bid, 0.5) AS med_dsp_bid,
         AVG(applied_ssp) AS avg_ssp,
         AVG(applied_ssp / dsp_bid) AS avg_ratio,
         AVG(win) AS wr,
         SUM(CASE WHEN ABS(applied_ssp - dsp_bid * (1 - fandian) * 0.99) < 0.01 THEN 1 ELSE 0 END) AS n_capped,
         SUM(CASE WHEN applied_ssp = dsp_bid THEN 1 ELSE 0 END) AS n_price_eq_dsp
  FROM base
  GROUP BY dd, reason
),
priceband AS (
  SELECT dd, reason, CAST(ROUND(applied_ssp / 1000.0) AS INT) AS pband,
         COUNT(1) AS n, AVG(win) AS wr
  FROM base
  WHERE win IS NOT NULL
  GROUP BY dd, reason, CAST(ROUND(applied_ssp / 1000.0) AS INT)
)
SELECT * FROM grouped ORDER BY dd, reason
", DATES, DSP_ID, REAL_DSP)

res <- sdf_sql(sc, sql) |> collect() |> as.data.table()
print(res)
fwrite(res, sprintf("/tmp/deep_effect_dsp%s.csv", DSP_ID))

# 同价位赢价率对比（treatment vs control 在同一价格带）
sql2 <- sprintf("
WITH base AS (
  SELECT CAST(r.predict_fallback_reason AS INT) AS reason,
         CAST(r.dsp_bid AS DOUBLE) AS dsp_bid,
         CASE WHEN CAST(r.predict_fallback_reason AS INT) = 1
              THEN CAST(r.predict_price AS DOUBLE) ELSE CAST(r.ssp_bid AS DOUBLE) END AS applied_ssp,
         CASE WHEN i.logtype IS NULL THEN 0 ELSE 1 END AS win
  FROM ods_tmp.adx_media_resp_hi r
  LEFT JOIN ods.adx_imp_hi i
    ON r.request_id = i.request_id AND i.data_date = r.data_date
  WHERE r.data_date IN (%s)
    AND r.logtype IS NOT NULL
    AND CAST(r.dsp_id AS INT) = %s AND r.real_dsp_id = '%s'
    AND CAST(r.predict_fallback_reason AS INT) IN (0, 1)
)
SELECT CAST(ROUND(applied_ssp / 1000.0) AS INT) AS pband, reason,
       COUNT(1) AS n, AVG(win) AS wr, AVG(dsp_bid) AS avg_dsp_bid
FROM base GROUP BY CAST(ROUND(applied_ssp / 1000.0) AS INT), reason
ORDER BY pband, reason
", DATES, DSP_ID, REAL_DSP)

res2 <- sdf_sql(sc, sql2) |> collect() |> as.data.table()
print(res2)
fwrite(res2, sprintf("/tmp/deep_priceband_dsp%s.csv", DSP_ID))
spark_disconnect(sc)
message("✅ 完成")
