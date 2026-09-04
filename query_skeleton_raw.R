# ============================================================
#  从 Hive 拉取 dsp616 逐请求窄表，用于构建 serving 骨架（segment × dsp_bid tier）
#
#  与 query_hive_coverage.R 的区别：
#    - coverage 表聚合到 (segment × ssp_bid_round)，丢失了 dsp_bid 分布；
#    - 本脚本输出逐请求窄表（含 dsp_bid），供 build_segment_keys_bid_shading.R
#      做 ntile(15) tier 切分、tier 统计与 key 覆盖率报告。
#
#  用法：
#    Rscript query_skeleton_raw.R [start_date] [end_date] [output_path] [sample_pct]
#
#  默认：
#    start_date = 20260824, end_date = 20260828
#    output_path = output_all/optimization_v6_bid_shading_dsp616/cache/skeleton_raw.csv
#    sample_pct  = 100（全量）
# ============================================================

options("sparklyr.simple.errors" = FALSE)

# cron 环境无 Spark 环境变量，自身默认设置（与 opt_v6_bid_shading.R 一致）
if (Sys.getenv("SPARK_HOME") == "") {
  Sys.setenv(SPARK_HOME = "/opt/cloudera/parcels/CDH-6.3.2-1.cdh6.3.2.p0.1605554/lib/spark")
}
if (Sys.getenv("YARN_CONF_DIR") == "") {
  Sys.setenv(YARN_CONF_DIR = "/opt/cloudera/parcels/CDH-6.3.2-1.cdh6.3.2.p0.1605554/lib/spark/conf/yarn-conf")
}
if (Sys.getenv("HADOOP_CONF_DIR") == "") {
  Sys.setenv(HADOOP_CONF_DIR = "/opt/cloudera/parcels/CDH-6.3.2-1.cdh6.3.2.p0.1605554/etc/hadoop")
}

library(sparklyr)
library(dplyr)
library(dbplyr)
library(data.table)

args <- commandArgs(trailingOnly = TRUE)
START_DATE  <- if (length(args) >= 1) args[1] else "20260824"
END_DATE    <- if (length(args) >= 2) args[2] else "20260828"
OUTPUT_PATH <- if (length(args) >= 3) args[3] else "output_all/optimization_v6_bid_shading_dsp616/cache/skeleton_raw.csv"
SAMPLE_PCT  <- as.numeric(if (length(args) >= 4) args[4] else Sys.getenv("SKELETON_SAMPLE_PCT", "100"))
if (is.na(SAMPLE_PCT) || SAMPLE_PCT <= 0 || SAMPLE_PCT > 100) SAMPLE_PCT <- 100

HIVE_RESP_TABLE    <- Sys.getenv("ADX_HIVE_RESP_TABLE",    "ods_tmp.adx_media_resp_hi")
HIVE_IMP_TABLE     <- Sys.getenv("ADX_HIVE_IMP_TABLE",     "ods.adx_imp_hi")
HIVE_PARTITION_COL <- Sys.getenv("ADX_HIVE_PARTITION_COL", "data_date")
REAL_DSP_ID        <- Sys.getenv("ADX_HIVE_REAL_DSP_ID", "136")
DSP_ID             <- Sys.getenv("ADX_HIVE_DSP_ID",      "616")

HDFS_TMP <- sprintf("hdfs:///tmp/adx_opt_skeleton_raw_%s_%s_%d", START_DATE, END_DATE, as.integer(Sys.time()))

date_seq  <- format(seq(as.Date(START_DATE, "%Y%m%d"), as.Date(END_DATE, "%Y%m%d"), by = "day"), "%Y%m%d")
date_list <- paste(date_seq, collapse = ", ")

dir.create(dirname(OUTPUT_PATH), showWarnings = FALSE, recursive = TRUE)

message(sprintf("连接 Spark ... sample_pct=%.0f%%", SAMPLE_PCT))
conf <- spark_config()
conf$spark.sql.catalogImplementation <- "hive"
conf$spark.sql.adaptive.enabled <- "false"
conf$spark.serializer <- "org.apache.spark.serializer.KryoSerializer"
conf$spark.kryo.registrationRequired <- "false"
conf$spark.sql.shuffle.partitions <- "400"
conf$spark.sql.files.maxPartitionBytes <- "134217728"
conf$spark.sql.files.openCostInBytes <- "4194304"
# 让 executor 能用 IP 连回 driver（集群 DNS 不能解析 head 节点 hostname）
conf$spark.driver.host <- Sys.getenv("SPARK_DRIVER_HOST", "192.168.62.178")
conf$spark.driver.bindAddress <- "0.0.0.0"
conf$spark.driver.memory <- "4g"
conf$spark.executor.memory <- "2g"
conf$spark.executor.instances <- "4"
conf$spark.executor.cores <- "2"

sc <- spark_connect(master = "yarn", config = conf)
app_id <- invoke(spark_context(sc), "applicationId")
message(sprintf("Spark application id: %s", app_id))

sql <- sprintf("
SELECT
  dsp_id,
  pkg_name,
  os,
  data_hour,
  fandian_ratio,
  dsp_bid,
  ssp_bid,
  bidfloor_ratio,
  city_id,
  brand,
  label,
  data_date
FROM (
  SELECT
    CAST(r.dsp_id AS INT) AS dsp_id,
    r.pkg_name,
    CAST(r.ssp_bid AS DOUBLE) AS ssp_bid,
    CAST(r.dsp_bid AS DOUBLE) AS dsp_bid,
    CAST(r.fandian_ratio AS DOUBLE) AS fandian_ratio,
    CAST(r.bidfloor_ratio AS DOUBLE) AS bidfloor_ratio,
    CAST(r.city_id AS STRING) AS city_id,
    CAST(r.brand AS STRING) AS brand,
    CAST(r.os AS INT) AS os,
    CAST(r.data_hour AS INT) AS data_hour,
    CASE WHEN i.request_id IS NULL THEN 0 ELSE 1 END AS label,
    r.%s AS data_date
  FROM %s r
  LEFT JOIN (
    SELECT DISTINCT request_id
    FROM %s
    WHERE %s IN (%s)
  ) i
    ON r.request_id = i.request_id
  WHERE r.%s IN (%s)
    AND CAST(r.dsp_id AS INT) = %s
    AND r.real_dsp_id = '%s'
    AND r.logtype IS NOT NULL
    AND CAST(r.ssp_bid AS DOUBLE) > 0
    AND CAST(r.dsp_bid AS DOUBLE) > 0
    AND r.fandian_ratio IS NOT NULL
    AND (abs(hash(r.request_id)) %% 100) < %d
) t
",
HIVE_PARTITION_COL,
HIVE_RESP_TABLE, HIVE_IMP_TABLE, HIVE_PARTITION_COL, date_list,
HIVE_PARTITION_COL, date_list, DSP_ID, REAL_DSP_ID,
as.integer(SAMPLE_PCT))

message("执行 Hive 查询并写入 HDFS ...")
message(sprintf("日期范围: %s 至 %s", START_DATE, END_DATE))

skeleton_sdf <- sdf_sql(sc, sql)
tryCatch({
  spark_write_csv(skeleton_sdf, path = HDFS_TMP, header = FALSE, mode = "overwrite")
}, error = function(e) {
  message("Spark write error details:")
  tryCatch({
    message(spark_last_error())
  }, error = function(e2) message("Could not fetch last error"))
  stop(e)
})

spark_disconnect(sc)

message("合并 HDFS 分区到本地 CSV ...")
if (file.exists(OUTPUT_PATH)) file.remove(OUTPUT_PATH)
tmp_noheader <- paste0(OUTPUT_PATH, ".noheader")
system(sprintf("hdfs dfs -getmerge %s %s", HDFS_TMP, tmp_noheader))
# 写入单列头并合并
header <- "dsp_id,pkg_name,os,data_hour,fandian_ratio,dsp_bid,ssp_bid,bidfloor_ratio,city_id,brand,label,data_date"
writeLines(header, paste0(OUTPUT_PATH, ".header"))
system(sprintf("cat %s.header %s > %s && rm %s.header %s",
              OUTPUT_PATH, tmp_noheader, OUTPUT_PATH, OUTPUT_PATH, tmp_noheader))
# 删除临时 HDFS 目录
system(sprintf("hdfs dfs -rm -r %s", HDFS_TMP))

skeleton_dt <- fread(OUTPUT_PATH, encoding = "UTF-8")
skeleton_dt[, sample_rate := SAMPLE_PCT / 100]
# 标签在 R 侧生成（SQL 中文 literal 经 sparklyr 传参会被 HTML 转义成 <e6>... 形式，
# 而 serving 只认原始 UTF-8，与 v2f 表格式一致）
skeleton_dt[, os_label := fcase(os == 1L, "Android", os == 2L, "iOS", default = "Other")]
skeleton_dt[, hour_group := fcase(data_hour <= 6, "夜间(0-6)", data_hour <= 12, "上午(7-12)",
                                  data_hour <= 18, "下午(13-18)", default = "晚间(19-23)")]
skeleton_dt[, c("os", "data_hour") := NULL]
setcolorder(skeleton_dt, c("dsp_id", "os_label", "pkg_name", "hour_group", "fandian_ratio",
                           "dsp_bid", "ssp_bid", "bidfloor_ratio", "city_id", "brand",
                           "label", "data_date", "sample_rate"))
fwrite(skeleton_dt, OUTPUT_PATH, row.names = FALSE)
message(sprintf("已写入 %s，共 %d 行", OUTPUT_PATH, nrow(skeleton_dt)))
message("✅ 完成")
