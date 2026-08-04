# ============================================================
#  Portfolio 实验效果评估
#
#  在实验日线上 A/B 数据回流后，按 segment 对比 control（基线）
#  和 treatment（Portfolio 0.03）的真实效果。
#
#  用法：
#    Rscript evaluate_portfolio_experiment.R [dsp_id] [online_date]
#
#  示例：
#    Rscript evaluate_portfolio_experiment.R 616 20260802
#
#  依赖：
#    - 集群已配置 Spark/Hive；
#    - 线上 treatment 使用 Portfolio 实验表，control 走 Scheme 3。
# ============================================================

library(sparklyr)
library(dplyr)
library(data.table)
library(ggplot2)
library(scales)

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
ONLINE_DATE <- if (length(args) >= 2) args[2] else "20260802"

OUTPUT_DIR <- file.path("output_all", "online_effect",
                       paste0("portfolio_experiment_", ONLINE_DATE, "_dsp", DSP_ID))
dir.create(OUTPUT_DIR, showWarnings = FALSE, recursive = TRUE)

MONEY_DIVISOR <- 1000 * 100
seg_cols <- c("dsp_id", "os_label", "pkg_name", "hour_group", "fandian_ratio", "dsp_lo", "dsp_hi")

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

# ── 读取实验生产表（可选，用于限定分析范围） ─────────────────
EXP_PROD_PATH <- file.path(
  "output_all",
  paste0("optimization_v6_portfolio_experiment_dsp", DSP_ID),
  "prod", ONLINE_DATE,
  "lookup_table_v6_spark_cluster_prod_minimal.csv"
)

if (file.exists(EXP_PROD_PATH)) {
  exp_dt <- fread(EXP_PROD_PATH, encoding = "UTF-8")
  exp_dt <- exp_dt[, ..seg_cols]
  exp_sdf <- sdf_copy_to(sc, as.data.frame(exp_dt), name = "exp_table", overwrite = TRUE)
  use_exp_filter <- TRUE
} else {
  message(sprintf("未找到实验生产表 %s，将分析全量 control/treatment", EXP_PROD_PATH))
  use_exp_filter <- FALSE
}

# ── 跑 segment-level 统计 ────────────────────────────────────
if (use_exp_filter) {
  sql_str <- sprintf("
    SELECT
      CASE WHEN CAST(r.predict_fallback_reason AS INT) = 1 THEN 'treatment' ELSE 'control' END AS bucket,
      COUNT(*) AS requests,
      SUM(CASE WHEN i.logtype IS NULL THEN 0 ELSE 1 END) AS wins,
      AVG(CAST(r.ssp_bid AS DOUBLE)) AS avg_ssp_bid,
      AVG(CAST(r.dsp_bid AS DOUBLE)) AS avg_dsp_bid,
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
    INNER JOIN exp_table p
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
    GROUP BY CASE WHEN CAST(r.predict_fallback_reason AS INT) = 1 THEN 'treatment' ELSE 'control' END
  ", ONLINE_DATE, ONLINE_DATE, DSP_ID)
} else {
  sql_str <- sprintf("
    SELECT
      CASE WHEN CAST(r.predict_fallback_reason AS INT) = 1 THEN 'treatment' ELSE 'control' END AS bucket,
      COUNT(*) AS requests,
      SUM(CASE WHEN i.logtype IS NULL THEN 0 ELSE 1 END) AS wins,
      AVG(CAST(r.ssp_bid AS DOUBLE)) AS avg_ssp_bid,
      AVG(CAST(r.dsp_bid AS DOUBLE)) AS avg_dsp_bid,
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
    WHERE r.data_date = '%s'
      AND r.real_dsp_id = 136
      AND CAST(r.dsp_id AS INT) = %s
      AND r.logtype IS NOT NULL
    GROUP BY CASE WHEN CAST(r.predict_fallback_reason AS INT) = 1 THEN 'treatment' ELSE 'control' END
  ", ONLINE_DATE, ONLINE_DATE, DSP_ID)
}

res_dt <- sdf_sql(sc, sql_str) |> collect() |> as.data.table()
num_cols <- setdiff(names(res_dt), "bucket")
for (col in num_cols) res_dt[, (col) := as.numeric(get(col))]

money_cols <- c("avg_ssp_bid", "avg_dsp_bid", "profit_bid_bid", "profit_final_final",
                "revenue_bid_bid", "revenue_final_final")
for (col in intersect(money_cols, names(res_dt))) {
  res_dt[, (col) := get(col) / MONEY_DIVISOR]
}
res_dt[, win_rate := ifelse(requests > 0, wins / requests, 0)]
res_dt[, online_date := ONLINE_DATE]

fwrite(res_dt, file.path(OUTPUT_DIR, paste0("experiment_overall_", ONLINE_DATE, ".csv")))

# ── 汇总输出 ─────────────────────────────────────────────────
control <- res_dt[bucket == "control"]
treat   <- res_dt[bucket == "treatment"]

summary_dt <- data.table(
  metric = c("requests", "avg_ssp_bid", "win_rate",
             "revenue_bid_bid", "revenue_final_final",
             "profit_bid_bid", "profit_final_final"),
  control = c(
    control$requests, control$avg_ssp_bid, control$win_rate,
    control$revenue_bid_bid, control$revenue_final_final,
    control$profit_bid_bid, control$profit_final_final
  ),
  treatment = c(
    treat$requests, treat$avg_ssp_bid, treat$win_rate,
    treat$revenue_bid_bid, treat$revenue_final_final,
    treat$profit_bid_bid, treat$profit_final_final
  )
)
summary_dt[, treatment_vs_control := treatment / control - 1]
summary_dt[, abs_diff := treatment - control]

fwrite(summary_dt, file.path(OUTPUT_DIR, paste0("experiment_summary_", ONLINE_DATE, ".csv")))

spark_disconnect(sc)

message("\n=== Portfolio 实验整体效果 ===")
print(summary_dt, row.names = FALSE)
message(sprintf("\n结果保存：%s", OUTPUT_DIR))
message("\n✅ 完成")
