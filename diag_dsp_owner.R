# ============================================================
#  诊断：dsp_id 与 real_dsp_id 的归属关系（一次性排查脚本）
#
#  用法：Rscript diag_dsp_owner.R [date] [dsp_ids]
# ============================================================

library(sparklyr)
library(dplyr)
library(dbplyr)
library(data.table)

args <- commandArgs(trailingOnly = TRUE)
DATE_VAL <- if (length(args) >= 1) args[1] else "20260828"
DSP_IDS  <- if (length(args) >= 2) args[2] else "767,439,616"

conf <- spark_config()
conf$spark.sql.catalogImplementation <- "hive"
conf$spark.driver.host <- Sys.getenv("SPARK_DRIVER_HOST", "192.168.62.178")
conf$spark.driver.bindAddress <- "0.0.0.0"
conf$spark.submit.deployMode <- "client"
conf[["sparklyr.shell.driver-memory"]] <- "8g"
conf$spark.executor.memory <- "4g"
conf$spark.executor.instances <- 4L

sc <- spark_connect(master = "yarn", config = conf)

sql <- sprintf("
SELECT CAST(dsp_id AS INT) AS d, real_dsp_id, count(1) AS n
FROM ods_tmp.adx_media_resp_hi
WHERE data_date = %s
  AND logtype IS NOT NULL
  AND CAST(dsp_id AS INT) IN (%s)
GROUP BY CAST(dsp_id AS INT), real_dsp_id
ORDER BY n DESC
", DATE_VAL, DSP_IDS)

res <- sdf_sql(sc, sql) |> collect() |> as.data.table()
print(res)
fwrite(res, sprintf("/tmp/dsp_owner_%s.csv", DATE_VAL))
spark_disconnect(sc)
message("✅ 完成")
