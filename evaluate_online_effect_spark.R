# ============================================================
#  ADX V6 SSP 出价优化 — 线上真实效果评估（sparklyr 集群版）
#
#  根据线上 Hive 表 ods_tmp.adx_media_resp_hi + ods.adx_imp_hi，
#  评估 7.1~7.3 模型对总利润、曝光量、赢价率的影响。
#
#  用法：
#    Rscript evaluate_online_effect_spark.R [master] [output_dir] [start_date] [end_date]
#    Rscript evaluate_online_effect_spark.R yarn output_all/online_effect 20260701 20260703
# ============================================================

library(sparklyr)
library(dplyr)
library(dbplyr)
library(scales)
library(data.table)

options(sparklyr.simple.errors = FALSE)

# 集群路径默认值（可通过同名环境变量覆盖）
if (Sys.getenv("SPARK_HOME") == "") {
  Sys.setenv(SPARK_HOME = "/opt/cloudera/parcels/CDH-6.3.2-1.cdh6.3.2.p0.1605554/lib/spark")
}
if (Sys.getenv("YARN_CONF_DIR") == "") {
  Sys.setenv(YARN_CONF_DIR = "/opt/cloudera/parcels/CDH-6.3.2-1.cdh6.3.2.p0.1605554/lib/spark/conf/yarn-conf")
}
if (Sys.getenv("HADOOP_CONF_DIR") == "") {
  Sys.setenv(HADOOP_CONF_DIR = "/opt/cloudera/parcels/CDH-6.3.2-1.cdh6.3.2.p0.1605554/etc/hadoop")
}

sdf_unpersist <- function(x) {
  try(sdf_persist(x, storage.level = "NONE"), silent = TRUE)
}

# ── 命令行参数 ─────────────────────────────────────────────
args <- commandArgs(trailingOnly = TRUE)
SPARK_MASTER <- if (length(args) >= 1) args[1] else "yarn"
OUTPUT_BASE  <- if (length(args) >= 2) args[2] else "output_all/online_effect"
START_DATE   <- if (length(args) >= 3) args[3] else stop("必须提供 start_date（yyyyMMdd）")
END_DATE     <- if (length(args) >= 4) args[4] else stop("必须提供 end_date（yyyyMMdd）")

parse_yyyymmdd <- function(x) as.Date(x, format = "%Y%m%d")
format_yyyymmdd <- function(x) format(x, "%Y%m%d")

start_dt <- parse_yyyymmdd(START_DATE)
end_dt   <- parse_yyyymmdd(END_DATE)
if (is.na(start_dt) || is.na(end_dt)) stop("日期必须是 yyyyMMdd 格式")
if (end_dt < start_dt) stop("end_date 不能早于 start_date")

date_list <- seq(start_dt, end_dt, by = "day")
DATE_STR  <- format_yyyymmdd(date_list)

OUTPUT_DIR <- file.path(OUTPUT_BASE, paste0(START_DATE, "_", END_DATE))
dir.create(OUTPUT_DIR, showWarnings = FALSE, recursive = TRUE)

message(sprintf("评估日期范围：%s", paste(DATE_STR, collapse = ", ")))
message(sprintf("输出目录：%s", OUTPUT_DIR))

# ── Hive 配置（已内置默认值，可通过同名环境变量覆盖）─────────
HIVE_RESP_TABLE    <- Sys.getenv("ADX_HIVE_RESP_TABLE",    "ods_tmp.adx_media_resp_hi")
HIVE_IMP_TABLE     <- Sys.getenv("ADX_HIVE_IMP_TABLE",     "ods.adx_imp_hi")
HIVE_PARTITION_COL <- Sys.getenv("ADX_HIVE_PARTITION_COL", "data_date")
HIVE_REAL_DSP_ID   <- Sys.getenv("ADX_HIVE_REAL_DSP_ID",   "136")
HIVE_DSP_ID        <- Sys.getenv("ADX_DSP_ID",             "")  # 指定具体 dsp_id，如 616

# 如果指定了 dsp_id，在输出目录上加后缀，避免覆盖
if (HIVE_DSP_ID != "") {
  OUTPUT_DIR <- paste0(OUTPUT_DIR, "_dsp", HIVE_DSP_ID)
  dir.create(OUTPUT_DIR, showWarnings = FALSE, recursive = TRUE)
}

dsp_id_where <- if (HIVE_DSP_ID != "") sprintf("AND CAST(r.dsp_id AS INT) = %s", HIVE_DSP_ID) else ""

# ── Spark 连接 ─────────────────────────────────────────────
message("\n── 启动 Spark ─────────────────────────────────────")
conf <- spark_config()
conf$spark.master <- SPARK_MASTER

# 解决 executor 无法解析 driver 主机名的问题
local_ips <- tryCatch(system("hostname -I", intern = TRUE), error = function(e) NULL)
if (length(local_ips) > 0 && nchar(trimws(local_ips[1])) > 0) {
  driver_ip <- strsplit(trimws(local_ips[1]), "\\s+")[[1]][1]
  conf$spark.driver.host <- driver_ip
  message(sprintf("  设置 spark.driver.host = %s", driver_ip))
}
conf$spark.driver.bindAddress <- "0.0.0.0"

if (SPARK_MASTER == "local[*]") {
  conf$spark.driver.memory <- "40g"
  conf$spark.driver.maxResultSize <- "4g"
} else if (grepl("yarn-cluster", SPARK_MASTER)) {
  conf$spark.submit.deployMode <- "cluster"
  conf$spark.driver.memory <- "8g"
  conf$spark.driver.maxResultSize <- "2g"
  conf$spark.executor.memory   <- "10g"
  conf$spark.executor.cores    <- 2L
  conf$spark.executor.instances <- 4L
  conf$spark.dynamicAllocation.enabled <- "true"
  conf$spark.executor.memoryOverhead <- "4g"
} else {
  conf$spark.submit.deployMode <- "client"
  conf$spark.driver.memory <- "4g"
  conf$spark.driver.maxResultSize <- "1g"
  conf$spark.executor.memory   <- "8g"
  conf$spark.executor.cores    <- 4L
  conf$spark.executor.instances <- 10L
  conf$spark.sql.shuffle.partitions <- "100"
}

conf$spark.sql.catalogImplementation <- "hive"
conf$spark.serializer <- "org.apache.spark.serializer.KryoSerializer"
conf$spark.kryo.registrationRequired <- "false"
conf$spark.sql.adaptive.enabled <- "true"
conf$spark.sql.adaptive.coalescePartitions.enabled <- "true"
conf$spark.sql.shuffle.partitions <- "200"
conf$spark.sql.files.maxPartitionBytes <- "134217728"
conf$spark.sql.files.openCostInBytes <- "4194304"

sc <- spark_connect(master = conf$spark.master, config = conf)

# ── 单日数据读取 ───────────────────────────────────────────
load_day_online <- function(date_val) {
  sql_str <- sprintf("
    SELECT
      CAST(r.data_date AS STRING) AS data_date,
      r.request_id,
      CAST(r.data_hour AS INT) AS data_hour,
      CAST(r.dsp_id AS INT) AS dsp_id,
      r.pkg_name,
      CAST(r.os AS INT) AS os,
      CAST(r.ssp_bid AS DOUBLE) / 100000.0 AS ssp_bid,
      CAST(r.dsp_bid AS DOUBLE) / 100000.0 AS dsp_bid,
      CAST(r.fandian_ratio AS DOUBLE) AS fandian_ratio,
      CAST(r.predict_price AS DOUBLE) / 100000.0 AS predict_price,
      CAST(r.predict_fallback_reason AS INT) AS predict_fallback_reason,
      CASE
        WHEN CAST(r.predict_fallback_reason AS INT) = 0 THEN 'control'
        WHEN CAST(r.predict_fallback_reason AS INT) = 1 THEN 'treatment'
        ELSE 'fallback'
      END AS group_name,
      CAST(r.predict_fallback_reason AS STRING) AS fallback_reason,
      CASE WHEN i.logtype IS NULL THEN 0 ELSE 1 END AS win,
      CAST(r.dsp_bid AS DOUBLE) / 100000.0 * (1 - CAST(r.fandian_ratio AS DOUBLE)) AS effective_revenue,
      CASE
        WHEN CAST(r.predict_fallback_reason AS INT) = 1 THEN CAST(r.predict_price AS DOUBLE) / 100000.0
        ELSE CAST(r.ssp_bid AS DOUBLE) / 100000.0
      END AS applied_ssp_bid,
      (CASE WHEN i.logtype IS NULL THEN 0 ELSE 1 END) *
        (CAST(r.dsp_bid AS DOUBLE) / 100000.0 * (1 - CAST(r.fandian_ratio AS DOUBLE)) -
         CASE WHEN CAST(r.predict_fallback_reason AS INT) = 1 THEN CAST(r.predict_price AS DOUBLE) / 100000.0
              ELSE CAST(r.ssp_bid AS DOUBLE) / 100000.0 END) AS profit,
      (CASE WHEN i.logtype IS NULL THEN 0 ELSE 1 END) *
        CAST(r.dsp_bid AS DOUBLE) / 100000.0 * (1 - CAST(r.fandian_ratio AS DOUBLE)) AS revenue_bid,
      (CASE WHEN i.logtype IS NULL THEN 0 ELSE 1 END) *
        CAST(i.dsp_final_price AS DOUBLE) / 100000.0 * (1 - CAST(r.fandian_ratio AS DOUBLE)) AS revenue_final
    FROM %s r
    LEFT JOIN %s i
      ON r.request_id = i.request_id AND i.%s = '%s'
    WHERE r.%s = '%s'
      AND r.real_dsp_id = %s
      %s
      AND r.logtype IS NOT NULL
  ",
    HIVE_RESP_TABLE, HIVE_IMP_TABLE,
    HIVE_PARTITION_COL, date_val,
    HIVE_PARTITION_COL, date_val,
    HIVE_REAL_DSP_ID,
    dsp_id_where)

  sdf_sql(sc, sql_str)
}

# ── 汇总函数 ───────────────────────────────────────────────
aggregate_by_group <- function(sdf) {
  sdf |>
    group_by(data_date, group_name) |>
    summarise(
      requests = n(),
      wins     = sum(win, na.rm = TRUE),
      win_rate = mean(win, na.rm = TRUE),
      total_profit       = sum(profit, na.rm = TRUE),
      total_revenue_bid  = sum(revenue_bid, na.rm = TRUE),
      total_revenue_final= sum(revenue_final, na.rm = TRUE),
      profit_per_request = mean(profit, na.rm = TRUE),
      profit_sq_sum      = sum(profit * profit, na.rm = TRUE),
      avg_dsp_bid        = mean(dsp_bid, na.rm = TRUE),
      avg_ssp_bid        = mean(applied_ssp_bid, na.rm = TRUE),
      .groups = "drop"
    )
}

aggregate_by_segment <- function(sdf) {
  sdf |>
    group_by(data_date, group_name, dsp_id, os_label, pkg_name, hour_group, fandian_ratio) |>
    summarise(
      requests = n(),
      wins     = sum(win, na.rm = TRUE),
      win_rate = mean(win, na.rm = TRUE),
      total_profit       = sum(profit, na.rm = TRUE),
      total_revenue_bid  = sum(revenue_bid, na.rm = TRUE),
      total_revenue_final= sum(revenue_final, na.rm = TRUE),
      profit_per_request = mean(profit, na.rm = TRUE),
      avg_dsp_bid        = mean(dsp_bid, na.rm = TRUE),
      avg_ssp_bid        = mean(applied_ssp_bid, na.rm = TRUE),
      .groups = "drop"
    )
}

# ── Welch t 检验（从汇总统计量计算）────────────────────────
welch_t_test <- function(mean_t, var_t, n_t, mean_c, var_c, n_c) {
  se <- sqrt(var_t / n_t + var_c / n_c)
  t_stat <- (mean_t - mean_c) / se
  df <- (var_t / n_t + var_c / n_c)^2 /
    ((var_t / n_t)^2 / (n_t - 1) + (var_c / n_c)^2 / (n_c - 1))
  p_value <- 2 * pt(-abs(t_stat), df)
  list(t_stat = t_stat, df = df, p_value = p_value, se = se)
}

# ── 主循环 ─────────────────────────────────────────────────
message("\n── 读取并汇总线上数据 ─────────────────────────────")

WITH_SEGMENT <- as.logical(Sys.getenv("EVAL_WITH_SEGMENT", "FALSE"))

daily_summary_list <- list()
segment_summary_list <- list()

for (d in DATE_STR) {
  message(sprintf("  处理日期 %s ...", d))
  sdf <- load_day_online(d)

  daily_summary_list[[d]] <- tryCatch({
    aggregate_by_group(sdf) |> collect() |> as.data.table()
  }, error = function(e) {
    message("  Spark 汇总失败，尝试获取完整错误信息...")
    tryCatch(message(sparklyr::spark_last_error(sc)), error = function(ee) message("  无法获取 spark_last_error"))
    stop(e)
  })

  if (WITH_SEGMENT) {
    segment_summary_list[[d]] <- aggregate_by_segment(sdf) |> collect() |> as.data.table()
  }

  sdf_unpersist(sdf)
}

# ── R 中合并 ───────────────────────────────────────────────
summary_dt <- rbindlist(daily_summary_list, use.names = TRUE, fill = TRUE)
if (WITH_SEGMENT) {
  segment_dt <- rbindlist(segment_summary_list, use.names = TRUE, fill = TRUE)
  setorder(segment_dt, data_date, group_name, dsp_id, os_label, pkg_name, hour_group, fandian_ratio)
}

setorder(summary_dt, data_date, group_name)

# 数值列处理 NA
num_cols <- c("requests", "wins", "win_rate", "total_profit", "total_revenue_bid", "total_revenue_final",
              "profit_per_request", "profit_sq_sum", "avg_dsp_bid", "avg_ssp_bid")
for (col in intersect(num_cols, names(summary_dt))) {
  summary_dt[, (col) := as.numeric(get(col))]
}

# 由 sum/sumsq 重新计算样本方差（避免 Spark var_samp 兼容性问题）
summary_dt[, profit_var := ifelse(requests > 1,
                                   (profit_sq_sum - total_profit^2 / requests) / (requests - 1),
                                   NA_real_)]

# 调试：先打印分组分布，并保存原始汇总，便于排查
message("\n── 原始分组汇总（调试） ───────────────────────────")
message(sprintf("summary_dt 列名: %s", paste(names(summary_dt), collapse = ", ")))
message(sprintf("group_name 分布: %s", paste(unique(summary_dt$group_name), collapse = ", ")))
print(summary_dt[, .(data_date, group_name, requests, wins, win_rate = round(win_rate, 6),
                     total_profit = round(total_profit, 2),
                     total_revenue_bid = round(total_revenue_bid, 2),
                     total_revenue_final = round(total_revenue_final, 2))], row.names = FALSE)

# 先保存 summary，即使 uplift 出错也能看到分组结果
fwrite(summary_dt, file.path(OUTPUT_DIR, "online_effect_summary.csv"))
message(sprintf("  summary（预保存）: %s", file.path(OUTPUT_DIR, "online_effect_summary.csv")))

# ── 计算 treatment vs control uplift ───────────────────────
message("\n── 计算 Treatment vs Control Uplift ───────────────")

compute_uplift <- function(dt_sub, date_label) {
  t_row <- dt_sub[group_name == "treatment"]
  c_row <- dt_sub[group_name == "control"]

  if (nrow(t_row) == 0 || nrow(c_row) == 0) {
    message(sprintf("  [%s] 缺少 treatment 或 control 数据，跳过 uplift", date_label))
    return(data.table(
      data_date = date_label,
      metric = c("profit_per_request", "win_rate", "total_profit"),
      treatment_value = NA_real_,
      control_value   = NA_real_,
      t_n = NA_integer_,
      c_n = NA_integer_,
      uplift_absolute = NA_real_,
      uplift_relative_pct = NA_real_,
      t_stat = NA_real_,
      p_value = NA_real_,
      significant_95 = NA
    ))
  }

  res <- data.table(
    data_date = date_label,
    metric = c("total_profit", "total_revenue_bid", "total_revenue_final", "win_rate"),
    treatment_value = c(t_row$total_profit, t_row$total_revenue_bid, t_row$total_revenue_final, t_row$win_rate),
    control_value   = c(c_row$total_profit, c_row$total_revenue_bid, c_row$total_revenue_final, c_row$win_rate),
    t_n = t_row$requests,
    c_n = c_row$requests
  )

  res[, uplift_absolute := treatment_value - control_value]
  res[, uplift_relative_pct := ifelse(control_value == 0, NA_real_, uplift_absolute / abs(control_value) * 100)]

  # t 检验只对人均指标有意义；这里用 profit_per_request 的 t 检验来支撑 total_profit 的显著性
  res[, t_stat := NA_real_]
  res[, p_value := NA_real_]
  res[, significant_95 := NA]

  if (t_row$requests >= 1000 && c_row$requests >= 1000 &&
      !is.na(t_row$profit_var) && !is.na(c_row$profit_var)) {
    tt <- welch_t_test(
      mean_t = t_row$profit_per_request,
      var_t  = t_row$profit_var,
      n_t    = t_row$requests,
      mean_c = c_row$profit_per_request,
      var_c  = c_row$profit_var,
      n_c    = c_row$requests
    )
    res[metric == "total_profit", `:=`(
      t_stat = tt$t_stat,
      p_value = tt$p_value,
      significant_95 = tt$p_value < 0.05
    )]
  }

  res
}

uplift_daily <- rbindlist(lapply(DATE_STR, function(d) compute_uplift(summary_dt[data_date == d], d)), use.names = TRUE, fill = TRUE)

# 整体汇总（跨天）
pool_group <- summary_dt[, .(
  requests = sum(requests, na.rm = TRUE),
  wins     = sum(wins, na.rm = TRUE),
  win_rate = sum(wins, na.rm = TRUE) / sum(requests, na.rm = TRUE),
  total_profit = sum(total_profit, na.rm = TRUE),
  total_revenue_bid = sum(total_revenue_bid, na.rm = TRUE),
  total_revenue_final = sum(total_revenue_final, na.rm = TRUE),
  profit_per_request = sum(total_profit, na.rm = TRUE) / sum(requests, na.rm = TRUE),
  profit_sq_sum = sum(profit_sq_sum, na.rm = TRUE)
), by = group_name]
pool_group[, profit_var := ifelse(requests > 1,
                                   (profit_sq_sum - total_profit^2 / requests) / (requests - 1),
                                   NA_real_)]

uplift_overall <- compute_uplift(pool_group, "overall")

uplift_dt <- rbindlist(list(uplift_daily, uplift_overall), use.names = TRUE, fill = TRUE)
if (nrow(uplift_dt) > 0) {
  setorder(uplift_dt, data_date, metric)
} else {
  message("  没有可用的 treatment/control 对比数据")
}

# ── 输出 CSV ───────────────────────────────────────────────
message("\n── 输出结果 ───────────────────────────────────────")

fwrite(uplift_dt,   file.path(OUTPUT_DIR, "online_effect_uplift.csv"))
if (WITH_SEGMENT) {
  fwrite(segment_dt, file.path(OUTPUT_DIR, "online_effect_by_segment.csv"))
  message(sprintf("  segment : %s", file.path(OUTPUT_DIR, "online_effect_by_segment.csv")))
}

message(sprintf("  summary : %s", file.path(OUTPUT_DIR, "online_effect_summary.csv")))
message(sprintf("  uplift  : %s", file.path(OUTPUT_DIR, "online_effect_uplift.csv")))

# ── 控制台摘要 ─────────────────────────────────────────────
cat("\n============================================================\n")
cat(" ADX V6 线上真实效果评估\n")
cat("============================================================\n")
cat(sprintf("评估周期：%s ~ %s\n", START_DATE, END_DATE))
cat(sprintf("总请求量：%s\n", comma(sum(summary_dt$requests, na.rm = TRUE))))
cat("------------------------------------------------------------\n")
cat("分组汇总（按天）：\n")
print(summary_dt[, .(data_date, group_name, requests, wins, win_rate = round(win_rate, 6),
                     total_profit = round(total_profit, 2),
                     total_revenue_bid = round(total_revenue_bid, 2),
                     total_revenue_final = round(total_revenue_final, 2))], row.names = FALSE)

cat("\n------------------------------------------------------------\n")
cat("Treatment vs Control Uplift：\n")
print(uplift_dt[, .(data_date, metric,
                    treatment_value = round(treatment_value, 6),
                    control_value   = round(control_value, 6),
                    uplift_absolute = round(uplift_absolute, 6),
                    uplift_relative_pct = round(uplift_relative_pct, 3),
                    t_stat = round(t_stat, 3),
                    p_value = formatC(p_value, format = "e", digits = 2),
                    significant_95)], row.names = FALSE)
cat("============================================================\n")

spark_disconnect(sc)
message("\n✅ 线上效果评估完成")
