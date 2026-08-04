# ============================================================
#  查询跨 dsp_id 的 segment-level A/B 效果
#
#  用途：为 Portfolio v2c 的跨 dsp 响应曲线提供数据。
#  输入：dsp_id=616 训练期的 segment key（去掉 dsp_id 后作为流量 segment）。
#  输出：每个日期两个文件
#    - segment_level_cross_dsp_YYYYMMDD.csv : 该 segment 下所有 dsp_id 的聚合
#    - segment_level_dsp616_YYYYMMDD.csv    : 仅 dsp_id=616 的聚合（用于评估）
#
#  用法：
#    Rscript query_cross_dsp_segment_effect.R [dates_csv] [seg_keys_csv] [target_dsp_id]
#
#  示例：
#    Rscript query_cross_dsp_segment_effect.R \
#      20260728,20260731,20260801,20260803 \
#      output_all/online_effect/segment_tradeoff_train_20260728_20260731_test_20260801_dsp616/segment_tradeoff_train.csv \
#      616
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
DATES_STR <- if (length(args) >= 1) args[1] else "20260728,20260731,20260801,20260803"
SEG_KEYS_PATH <- if (length(args) >= 2) args[2] else {
  "output_all/online_effect/segment_tradeoff_train_20260728_20260731_test_20260801_dsp616/segment_tradeoff_train.csv"
}
TARGET_DSP_ID <- if (length(args) >= 3) as.integer(args[3]) else 616L

DATES <- trimws(strsplit(DATES_STR, ",")[[1]])

OUTPUT_DIR <- file.path(
  "output_all/online_effect",
  paste0("segment_cross_dsp_", paste(DATES, collapse = "_"), "_dsp", TARGET_DSP_ID)
)
dir.create(OUTPUT_DIR, showWarnings = FALSE, recursive = TRUE)

MONEY_DIVISOR <- 1000 * 100

seg_cols_with_dsp <- c("dsp_id", "os_label", "pkg_name", "hour_group", "fandian_ratio", "dsp_lo", "dsp_hi")
seg_cols <- c("os_label", "pkg_name", "hour_group", "fandian_ratio", "dsp_lo", "dsp_hi")

# ── 读取 segment key 列表（基于 616），去掉 dsp_id 后作为流量 segment ──
seg_dt <- fread(SEG_KEYS_PATH, encoding = "UTF-8")[, ..seg_cols_with_dsp]
seg_dt <- unique(seg_dt)
seg_dt[, dsp_id := as.integer(dsp_id)]
seg_dt[, fandian_ratio := as.numeric(fandian_ratio)]
seg_dt[, dsp_lo := as.numeric(dsp_lo)]
seg_dt[, dsp_hi := as.numeric(dsp_hi)]

# 去掉 dsp_id 后取唯一 segment
cross_seg_dt <- unique(seg_dt[, ..seg_cols])
message(sprintf("目标 dsp=%d 的 segment key 数: %d，去重后跨 dsp segment 数: %d",
                TARGET_DSP_ID, nrow(seg_dt), nrow(cross_seg_dt)))

# ── Spark 连接 ──────────────────────────────────────────────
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

# 上传 segment key 表
seg_sdf <- sdf_copy_to(sc, as.data.frame(cross_seg_dt), name = "seg_keys", overwrite = TRUE)

# ── 基础 SQL 模板（不含 dsp_id 过滤）──────────────────────────
base_sql_template <- "
  SELECT /*+ BROADCAST(s) */
    s.os_label,
    s.pkg_name,
    s.hour_group,
    s.fandian_ratio,
    s.dsp_lo,
    s.dsp_hi,
    CASE WHEN CAST(r.predict_fallback_reason AS INT) = 0 THEN 'control'
         WHEN CAST(r.predict_fallback_reason AS INT) = 1 THEN 'treatment'
         ELSE 'fallback' END AS bucket,
    %s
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
  INNER JOIN seg_keys s
    ON CASE WHEN r.os = 1 THEN 'Android' WHEN r.os = 2 THEN 'iOS' ELSE 'Other' END = s.os_label
   AND r.pkg_name = s.pkg_name
   AND CASE WHEN CAST(r.data_hour AS INT) BETWEEN 0 AND 6 THEN '夜间(0-6)'
            WHEN CAST(r.data_hour AS INT) BETWEEN 7 AND 12 THEN '上午(7-12)'
            WHEN CAST(r.data_hour AS INT) BETWEEN 13 AND 18 THEN '下午(13-18)'
            ELSE '晚间(19-23)' END = s.hour_group
   AND CAST(r.fandian_ratio AS DOUBLE) = s.fandian_ratio
   AND CAST(r.dsp_bid AS DOUBLE) >= s.dsp_lo
   AND CAST(r.dsp_bid AS DOUBLE) <= s.dsp_hi
  WHERE r.data_date = '%s'
    AND r.real_dsp_id = 136
    AND r.logtype IS NOT NULL
    %s
  GROUP BY s.os_label, s.pkg_name, s.hour_group, s.fandian_ratio,
           s.dsp_lo, s.dsp_hi,
           CASE WHEN CAST(r.predict_fallback_reason AS INT) = 0 THEN 'control'
                WHEN CAST(r.predict_fallback_reason AS INT) = 1 THEN 'treatment'
                ELSE 'fallback' END
    %s
"

# ── 循环逐天查询 ─────────────────────────────────────────────
for (ONLINE_DATE in DATES) {
  message(sprintf("\n=== 查询日期 %s ===", ONLINE_DATE))

  # 1) 跨 dsp 聚合
  sql_cross <- sprintf(base_sql_template,
                       "",  # 不 select dsp_id
                       ONLINE_DATE, ONLINE_DATE,
                       "",  # 无 dsp_id 过滤
                       "")  # 无额外 group by
  message("执行跨 dsp 查询...")
  res_cross <- sdf_sql(sc, sql_cross) |> collect() |> as.data.table()

  if (nrow(res_cross) > 0) {
    num_cols <- setdiff(names(res_cross), c(seg_cols, "bucket"))
    for (col in num_cols) res_cross[, (col) := as.numeric(get(col))]
    money_cols <- c("avg_dsp_bid", "avg_ssp_bid", "profit_bid_bid", "profit_final_final",
                    "revenue_bid_bid", "revenue_final_final")
    for (col in intersect(money_cols, names(res_cross))) {
      res_cross[, (col) := get(col) / MONEY_DIVISOR]
    }
    res_cross[, win_rate := ifelse(requests > 0, wins / requests, 0)]
    fwrite(res_cross, file.path(OUTPUT_DIR, paste0("segment_level_cross_dsp_", ONLINE_DATE, ".csv")))
    message(sprintf("跨 dsp 结果：%d 行", nrow(res_cross)))
  } else {
    message("跨 dsp 查询无结果")
  }

  # 2) 仅 target dsp_id=616
  sql_616 <- sprintf(base_sql_template,
                      "CAST(r.dsp_id AS INT) AS dsp_id,",
                      ONLINE_DATE, ONLINE_DATE,
                      sprintf("AND CAST(r.dsp_id AS INT) = %d", TARGET_DSP_ID),
                      ", CAST(r.dsp_id AS INT)")
  message(sprintf("执行 dsp=%d 查询...", TARGET_DSP_ID))
  res_616 <- sdf_sql(sc, sql_616) |> collect() |> as.data.table()

  if (nrow(res_616) > 0) {
    num_cols <- setdiff(names(res_616), c(seg_cols_with_dsp, "bucket"))
    for (col in num_cols) res_616[, (col) := as.numeric(get(col))]
    money_cols <- c("avg_dsp_bid", "avg_ssp_bid", "profit_bid_bid", "profit_final_final",
                    "revenue_bid_bid", "revenue_final_final")
    for (col in intersect(money_cols, names(res_616))) {
      res_616[, (col) := get(col) / MONEY_DIVISOR]
    }
    res_616[, win_rate := ifelse(requests > 0, wins / requests, 0)]
    fwrite(res_616, file.path(OUTPUT_DIR, paste0("segment_level_dsp", TARGET_DSP_ID, "_", ONLINE_DATE, ".csv")))
    message(sprintf("dsp=%d 结果：%d 行", TARGET_DSP_ID, nrow(res_616)))
  } else {
    message(sprintf("dsp=%d 查询无结果", TARGET_DSP_ID))
  }
}

spark_disconnect(sc)

message(sprintf("\n=== 跨 dsp segment-level 查询完成 ==="))
message(sprintf("结果保存：%s", OUTPUT_DIR))
message("\n✅ 完成")
