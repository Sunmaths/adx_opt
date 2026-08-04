# ============================================================
#  诊断训练数据里 ssp_bid 的分布是否被现有算法高度控制
#
#  对指定训练日，按 (SEG, dsp_tier) 聚合：
#    - ssp_bid 的样本量、唯一值数、均值、标准差、CV
#    - ssp_bid 与 effective_revenue 的关系
#    - 当前 price 分布是否足够覆盖推荐价可能区间
#
#  用法：
#    Rscript diagnose_ssp_distribution.R [dsp_id] [date]
# ============================================================

library(sparklyr)
library(dplyr)
library(dbplyr)
library(scales)
library(data.table)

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
DSP_ID <- if (length(args) >= 1) as.integer(args[1]) else 616L
DATE_STR <- if (length(args) >= 2) args[2] else format(Sys.Date() - 3, "%Y%m%d")

HIVE_RESP_TABLE <- Sys.getenv("ADX_HIVE_RESP_TABLE", "ods_tmp.adx_media_resp_hi")
HIVE_IMP_TABLE  <- Sys.getenv("ADX_HIVE_IMP_TABLE", "ods.adx_imp_hi")
HIVE_PARTITION_COL <- Sys.getenv("ADX_HIVE_PARTITION_COL", "data_date")
HIVE_REAL_DSP_ID <- Sys.getenv("ADX_HIVE_REAL_DSP_ID", "136")

N_DSP_BINS <- 15L
SEG <- c("dsp_id", "os_label", "pkg_name", "hour_group", "fandian_ratio")

conf <- spark_config()
conf$spark.master <- "yarn"
conf$spark.submit.deployMode <- "client"
conf$spark.driver.memory <- "8g"
conf$spark.driver.maxResultSize <- "2g"
conf$spark.executor.memory <- "8g"
conf$spark.executor.cores <- 4L
conf$spark.executor.instances <- 20L
conf$spark.sql.catalogImplementation <- "hive"
conf$spark.sql.shuffle.partitions <- "200"
conf$spark.serializer <- "org.apache.spark.serializer.KryoSerializer"
conf$spark.kryo.registrationRequired <- "false"

local_ips <- tryCatch(system("hostname -I", intern = TRUE), error = function(e) NULL)
if (length(local_ips) > 0 && nchar(trimws(local_ips[1])) > 0) {
  conf$spark.driver.host <- strsplit(trimws(local_ips[1]), "\\s+")[[1]][1]
}
conf$spark.driver.bindAddress <- "0.0.0.0"

sc <- spark_connect(master = "yarn", config = conf)

query <- sprintf("
  SELECT r.request_id,
         CAST(r.data_hour AS INT)  AS data_hour,
         CAST(r.dsp_id AS INT)     AS dsp_id,
         r.pkg_name,
         CAST(r.os AS INT)         AS os,
         CAST(r.ssp_bid AS DOUBLE) AS ssp_bid,
         CAST(r.dsp_bid AS DOUBLE) AS dsp_bid,
         CAST(r.fandian_ratio AS DOUBLE) AS fandian_ratio,
         CASE WHEN i.logtype IS NULL THEN 0 ELSE 1 END AS label
  FROM %s r
  LEFT JOIN %s i
    ON r.request_id = i.request_id AND i.%s = '%s'
  WHERE r.%s = '%s'
    AND r.real_dsp_id = %s
    AND CAST(r.dsp_id AS INT) = %s
    AND r.logtype IS NOT NULL
", HIVE_RESP_TABLE, HIVE_IMP_TABLE, HIVE_PARTITION_COL, DATE_STR,
   HIVE_PARTITION_COL, DATE_STR, HIVE_REAL_DSP_ID, DSP_ID)

sdf_raw <- sdf_sql(sc, query) |>
  mutate(
    win = (label == 1L),
    effective_revenue = dsp_bid * (1 - fandian_ratio),
    os_label = case_when(os == 1L ~ "Android", os == 2L ~ "iOS", TRUE ~ "Other"),
    hour_group = case_when(data_hour <= 6 ~ "夜间(0-6)",
                           data_hour <= 12 ~ "上午(7-12)",
                           data_hour <= 18 ~ "下午(13-18)",
                           TRUE ~ "晚间(19-23)")
  ) |>
  select(dsp_id, os_label, pkg_name, hour_group, fandian_ratio,
         ssp_bid, dsp_bid, win, effective_revenue)

sdf_binned <- sdf_raw |>
  group_by(dsp_id, os_label, pkg_name, hour_group, fandian_ratio) |>
  mutate(dsp_bin = ntile(dsp_bid, N_DSP_BINS)) |>
  ungroup()

seg_cols <- paste(SEG, collapse = ", ")
stats_sdf <- sdf_binned |>
  group_by(across(all_of(c(SEG, "dsp_bin")))) |>
  summarise(
    n                    = n(),
    n_unique_ssp         = n_distinct(ssp_bid),
    ssp_mean             = mean(ssp_bid),
    ssp_sd               = sd(ssp_bid),
    ssp_min              = min(ssp_bid),
    ssp_max              = max(ssp_bid),
    ssp_median           = percentile(ssp_bid, 0.5),
    ssp_p10              = percentile(ssp_bid, 0.1),
    ssp_p90              = percentile(ssp_bid, 0.9),
    eff_rev_mean         = mean(effective_revenue),
    eff_rev_min          = min(effective_revenue),
    eff_rev_max          = max(effective_revenue),
    pct_ssp_above_effrev = mean(as.double(ssp_bid > effective_revenue)),
    win_rate             = mean(as.double(win)),
    .groups = "drop"
  ) |>
  mutate(cv = ssp_sd / pmax(ssp_mean, 1)) |>
  filter(n >= 200)

stats_dt <- as.data.table(collect(stats_sdf))

OUT_DIR <- file.path("output_all", "diagnose_ssp_distribution")
dir.create(OUT_DIR, showWarnings = FALSE, recursive = TRUE)
OUT_CSV <- file.path(OUT_DIR, sprintf("dsp%s_%s_ssp_distribution.csv", DSP_ID, DATE_STR))
fwrite(stats_dt, OUT_CSV)

message(sprintf("Per-segment ssp distribution written to %s", OUT_CSV))
message(sprintf("Rows: %d", nrow(stats_dt)))

# 汇总打印
message("\n=== 整体分布集中度 ===")
print(stats_dt[, .(
  median_n_unique   = median(n_unique_ssp),
  median_cv         = median(cv, na.rm = TRUE),
  pct_cv_below_0.05 = mean(cv < 0.05, na.rm = TRUE),
  pct_cv_below_0.10 = mean(cv < 0.10, na.rm = TRUE),
  pct_ssp_above_effrev = mean(pct_ssp_above_effrev),
  median_win_rate   = median(win_rate)
)], row.names = FALSE)

spark_disconnect(sc)
