# ============================================================
#  Scheme 4d 线上 segment-level 因果 trade-off 分析
#
#  目的：利用线上真实 A/B 分流，计算每个 (SEG, dsp_tier) 在
#        control（当前价）vs treatment（4d 推荐价）下的真实响应。
#        用于识别“可降价贡献利润”与“应提价保赢价率”的两类 segment。
#
#  用法：
#    Rscript analyze_online_segment_tradeoff.R [dsp_id]
#
#  默认 online/prod 日期映射（根据实际可用生产表调整）：
#    20260728 -> 20260728
#    20260731 -> 20260731
#    20260801 -> 20260731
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

# ── 可调整：online 日期 -> 使用哪一天的 prod 表 ──────────────
# 说明：
#   - 20260801 线上使用的是 20260731 训练/评估产出的生产表；
#   - 20260731 与 20260728 暂时用同天生产表（本地/远端仅有这三天）。
ONLINE_PROD_MAP <- list(
  "20260728" = "20260728",
  "20260731" = "20260731",
  "20260801" = "20260731"
)

OUTPUT_DIR <- file.path("output_all/online_effect", paste0("segment_tradeoff_", paste(names(ONLINE_PROD_MAP), collapse = "_"), "_dsp", DSP_ID))
dir.create(OUTPUT_DIR, showWarnings = FALSE, recursive = TRUE)

MONEY_DIVISOR <- 1000 * 100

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

# ── 逐天跑 segment-level 匹配统计 ───────────────────────────
segment_day_list <- list()

for (online_date in names(ONLINE_PROD_MAP)) {
  prod_date <- ONLINE_PROD_MAP[[online_date]]
  message(sprintf("\n=== 处理 online %s，prod %s ===", online_date, prod_date))

  prod_path <- file.path(
    "output_all",
    paste0("optimization_v6_scheme4d_dsp", DSP_ID, "_sf100"),
    "prod", prod_date,
    "lookup_table_v6_spark_cluster_prod.csv"
  )

  if (!file.exists(prod_path)) {
    message(sprintf("生产表不存在，跳过: %s", prod_path))
    next
  }

  prod_dt <- fread(prod_path, encoding = "UTF-8")
  seg_cols <- c("dsp_id", "os_label", "pkg_name", "hour_group", "fandian_ratio", "dsp_lo", "dsp_hi")
  prod_dt <- prod_dt[, ..seg_cols]
  prod_sdf <- sdf_copy_to(sc, as.data.frame(prod_dt), name = "prod_table", overwrite = TRUE)

  sql_str <- sprintf("
    SELECT /*+ BROADCAST(p) */
      p.dsp_id,
      p.os_label,
      p.pkg_name,
      p.hour_group,
      p.fandian_ratio,
      p.dsp_lo,
      p.dsp_hi,
      CASE WHEN CAST(r.predict_fallback_reason AS INT) = 0 THEN 'control'
           WHEN CAST(r.predict_fallback_reason AS INT) = 1 THEN 'treatment'
           ELSE 'fallback' END AS bucket,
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
    INNER JOIN prod_table p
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
    GROUP BY p.dsp_id, p.os_label, p.pkg_name, p.hour_group, p.fandian_ratio,
             p.dsp_lo, p.dsp_hi,
             CASE WHEN CAST(r.predict_fallback_reason AS INT) = 0 THEN 'control'
                  WHEN CAST(r.predict_fallback_reason AS INT) = 1 THEN 'treatment'
                  ELSE 'fallback' END
  ", online_date, online_date, DSP_ID)

  res_dt <- sdf_sql(sc, sql_str) |> collect() |> as.data.table()
  num_cols <- setdiff(names(res_dt), c(seg_cols, "bucket"))
  for (col in num_cols) res_dt[, (col) := as.numeric(get(col))]

  money_cols <- c("avg_dsp_bid", "avg_ssp_bid", "profit_bid_bid", "profit_final_final",
                  "revenue_bid_bid", "revenue_final_final")
  for (col in intersect(money_cols, names(res_dt))) {
    res_dt[, (col) := get(col) / MONEY_DIVISOR]
  }
  res_dt[, win_rate := ifelse(requests > 0, wins / requests, 0)]
  res_dt[, online_date := online_date]
  res_dt[, prod_date := prod_date]

  fwrite(res_dt, file.path(OUTPUT_DIR, paste0("segment_level_", online_date, ".csv")))
  segment_day_list[[online_date]] <- res_dt

  message(sprintf("%s 完成：%d 行", online_date, nrow(res_dt)))
}

spark_disconnect(sc)

# ── 合并多天数据 ────────────────────────────────────────────
all_dt <- rbindlist(segment_day_list, use.names = TRUE, fill = TRUE)
fwrite(all_dt, file.path(OUTPUT_DIR, "segment_level_all_days.csv"))

# ── 聚合到 segment 级别，计算 control vs treatment 差异 ──────
seg_cols <- c("dsp_id", "os_label", "pkg_name", "hour_group", "fandian_ratio", "dsp_lo", "dsp_hi")

agg_dt <- all_dt[
  bucket %in% c("control", "treatment"),
  .(
    requests = sum(requests, na.rm = TRUE),
    wins = sum(wins, na.rm = TRUE),
    avg_dsp_bid = weighted.mean(avg_dsp_bid, requests, na.rm = TRUE),
    avg_ssp_bid = weighted.mean(avg_ssp_bid, requests, na.rm = TRUE),
    avg_ssp_dsp_ratio = weighted.mean(avg_ssp_dsp_ratio, requests, na.rm = TRUE),
    profit_bid_bid = sum(profit_bid_bid, na.rm = TRUE),
    profit_final_final = sum(profit_final_final, na.rm = TRUE),
    revenue_bid_bid = sum(revenue_bid_bid, na.rm = TRUE),
    revenue_final_final = sum(revenue_final_final, na.rm = TRUE),
    n_days = length(unique(online_date))
  ),
  by = c(seg_cols, "bucket")
]

agg_dt[, win_rate := ifelse(requests > 0, wins / requests, 0)]
agg_dt[, profit_per_req_bid_bid := ifelse(requests > 0, profit_bid_bid / requests, 0)]
agg_dt[, profit_per_req_final_final := ifelse(requests > 0, profit_final_final / requests, 0)]
agg_dt[, revenue_per_req_bid_bid := ifelse(requests > 0, revenue_bid_bid / requests, 0)]
agg_dt[, revenue_per_req_final_final := ifelse(requests > 0, revenue_final_final / requests, 0)]

# 宽表：control / treatment 并排
wide <- dcast(
  agg_dt,
  dsp_id + os_label + pkg_name + hour_group + fandian_ratio + dsp_lo + dsp_hi ~ bucket,
  value.var = c("requests", "wins", "win_rate", "avg_ssp_bid", "avg_ssp_dsp_ratio",
                "profit_per_req_bid_bid", "profit_per_req_final_final",
                "revenue_per_req_bid_bid", "revenue_per_req_final_final",
                "profit_bid_bid", "profit_final_final",
                "revenue_bid_bid", "revenue_final_final")
)

# 补齐缺失的 control_/treatment_ 列（某些 segment 可能只有一桶）
ensure_bucket_cols <- function(DT, prefix, metrics) {
  for (m in metrics) {
    col <- paste0(prefix, "_", m)
    if (!col %in% names(DT)) DT[, (col) := NA_real_]
  }
  DT
}
metric_names <- c("requests", "wins", "win_rate", "avg_ssp_bid", "avg_ssp_dsp_ratio",
                  "profit_per_req_bid_bid", "profit_per_req_final_final",
                  "revenue_per_req_bid_bid", "revenue_per_req_final_final",
                  "profit_bid_bid", "profit_final_final",
                  "revenue_bid_bid", "revenue_final_final")
wide <- ensure_bucket_cols(wide, "control", metric_names)
wide <- ensure_bucket_cols(wide, "treatment", metric_names)

# 计算 treatment - control 的差值（注意 dcast 命名规则：<value>_<bucket>）
wide[, d_win_rate := win_rate_treatment - win_rate_control]
wide[, d_ssp_bid := avg_ssp_bid_treatment - avg_ssp_bid_control]
wide[, d_ssp_dsp_ratio := avg_ssp_dsp_ratio_treatment - avg_ssp_dsp_ratio_control]
wide[, d_profit_per_req_bb := profit_per_req_bid_bid_treatment - profit_per_req_bid_bid_control]
wide[, d_profit_per_req_ff := profit_per_req_final_final_treatment - profit_per_req_final_final_control]
wide[, d_revenue_per_req_bb := revenue_per_req_bid_bid_treatment - revenue_per_req_bid_bid_control]
wide[, d_revenue_per_req_ff := revenue_per_req_final_final_treatment - revenue_per_req_final_final_control]
wide[, bid_uplift_ratio := ifelse(avg_ssp_bid_control > 0, avg_ssp_bid_treatment / avg_ssp_bid_control - 1, NA)]

# 标记样本充足且有两桶的 segment
wide[, has_both := !is.na(requests_control) & !is.na(requests_treatment) &
                   requests_control >= 100 & requests_treatment >= 100]

fwrite(wide, file.path(OUTPUT_DIR, "segment_tradeoff.csv"))

# ── 汇总统计 ────────────────────────────────────────────────
summary_dt <- wide[has_both == TRUE, .(
  n_segments = .N,
  total_control_requests = sum(requests_control, na.rm = TRUE),
  total_treatment_requests = sum(requests_treatment, na.rm = TRUE),
  avg_control_win_rate = weighted.mean(win_rate_control, requests_control, na.rm = TRUE),
  avg_treatment_win_rate = weighted.mean(win_rate_treatment, requests_treatment, na.rm = TRUE),
  avg_control_ssp_ratio = weighted.mean(avg_ssp_dsp_ratio_control, requests_control, na.rm = TRUE),
  avg_treatment_ssp_ratio = weighted.mean(avg_ssp_dsp_ratio_treatment, requests_treatment, na.rm = TRUE),
  d_win_rate = weighted.mean(d_win_rate, requests_control + requests_treatment, na.rm = TRUE),
  d_profit_per_req_bb = weighted.mean(d_profit_per_req_bb, requests_control + requests_treatment, na.rm = TRUE),
  d_profit_per_req_ff = weighted.mean(d_profit_per_req_ff, requests_control + requests_treatment, na.rm = TRUE),
  d_revenue_per_req_bb = weighted.mean(d_revenue_per_req_bb, requests_control + requests_treatment, na.rm = TRUE),
  d_revenue_per_req_ff = weighted.mean(d_revenue_per_req_ff, requests_control + requests_treatment, na.rm = TRUE)
)]

fwrite(summary_dt, file.path(OUTPUT_DIR, "segment_tradeoff_summary.csv"))

# ── 可视化 ───────────────────────────────────────────────────
plot_dt <- wide[has_both == TRUE & !is.na(d_profit_per_req_ff) & !is.na(d_win_rate)]
plot_dt[, segment_volume := requests_control + requests_treatment]
plot_dt[, profit_type := ifelse(d_profit_per_req_ff > 0, "降价提升利润", "降价损失利润")]

p1 <- ggplot(plot_dt, aes(x = d_profit_per_req_ff, y = d_win_rate, size = segment_volume, color = profit_type)) +
  geom_point(alpha = 0.5) +
  geom_hline(yintercept = 0, linetype = "dashed", color = "grey50") +
  geom_vline(xintercept = 0, linetype = "dashed", color = "grey50") +
  scale_size_continuous(range = c(1, 6), labels = comma) +
  labs(
    title = "Scheme 4d segment-level 真实 trade-off",
    subtitle = "每个点 = 一个 (SEG, dsp_tier)；横轴 = treatment vs control 利润变化；纵轴 = 赢价率变化",
    x = "Δ profit / request（final_final）",
    y = "Δ win_rate",
    size = "总请求数",
    color = "利润影响"
  ) +
  theme_minimal(base_size = 12) +
  theme(legend.position = "bottom")

ggsave(file.path(OUTPUT_DIR, "tradeoff_winrate_vs_profit.png"), p1, width = 10, height = 7, dpi = 150)

# 画出“应保利润” vs “应保赢价率”两个象限的 segment 数
quadrant_dt <- plot_dt[, .(
  n = .N,
  total_volume = sum(segment_volume)
), by = .(
  profit_quadrant = ifelse(d_profit_per_req_ff > 0, "降价提升利润", "降价损失利润"),
  winrate_quadrant = ifelse(d_win_rate > 0, "降价提升赢价率", "降价降低赢价率")
)]

fwrite(quadrant_dt, file.path(OUTPUT_DIR, "segment_tradeoff_quadrants.csv"))

message(sprintf("\n=== segment-level trade-off 汇总（%s）===", paste(names(ONLINE_PROD_MAP), collapse = ", ")))
print(summary_dt, row.names = FALSE)
message("\n── 象限分布 ──")
print(quadrant_dt, row.names = FALSE)
message(sprintf("\n结果保存：%s", OUTPUT_DIR))
message("\n✅ 完成")
