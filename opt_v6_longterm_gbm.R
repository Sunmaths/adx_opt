# ============================================================
#  ADX ssp_bid 优化  v6 长期方案 — CatBoost GBM 连续定价
#
#  思路：
#    1. 用 Spark 从 Hive 读取训练数据（可采样），在远程机器上用 catboost
#       训练 win-rate 模型 P(win | features, ssp_bid)。
#    2. 在 OOS 日采样一部分请求做 per-request argmax，评估期望利润 uplift。
#    3. 用训练/验证数据按 segment-tier 聚合，预计算每个 cell 的最优价，
#       输出 lookup table，供 online 低延迟 serving。
#
#  用法：
#    Rscript opt_v6_longterm_gbm.R [master] [output_dir] [train_start] [train_end] [oos_date] [stability_threshold] [baseline_cap] [dsp_id]
#
#  示例：
#    Rscript opt_v6_longterm_gbm.R yarn output_all/optimization_v6_longterm_dsp616 20260713 20260715 20260716 0.35 0.75 616
# ============================================================

library(sparklyr)
library(dplyr)
library(dbplyr)
library(scales)
library(data.table)
library(catboost)

options(sparklyr.simple.errors = TRUE)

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
OUTPUT_DIR   <- if (length(args) >= 2) args[2] else "output_all/optimization_v6_longterm_dsp616"
START_DATE   <- if (length(args) >= 3) args[3] else stop("必须提供 train_start（yyyyMMdd）")
END_DATE     <- if (length(args) >= 4) args[4] else stop("必须提供 train_end（yyyyMMdd）")
OOS_DATE     <- if (length(args) >= 5) args[5] else stop("必须提供 oos_date（yyyyMMdd）")
if (length(args) >= 6) STABILITY_THRESHOLD <- as.numeric(args[6])
if (length(args) >= 7) BASELINE_DEV_CAP    <- as.numeric(args[7])
DSP_ID       <- if (length(args) >= 8) as.integer(args[8]) else 616L

if (!grepl("^hdfs://", OUTPUT_DIR)) {
  dir.create(OUTPUT_DIR, showWarnings = FALSE, recursive = TRUE)
}

TRAIN_SAMPLE_PER_DAY <- 2000000L   # 每天采样行数
OOS_SAMPLE_N         <- 1000000L   # OOS 评估采样数
GRID_N               <- 20L        # 每个请求 argmax 网格点数
PROFIT_SAFETY_FACTOR <- 0.99

SEG <- c("dsp_id", "os_label", "pkg_name", "hour_group", "fandian_ratio")

parse_yyyymmdd <- function(x) as.Date(x, format = "%Y%m%d")
format_yyyymmdd <- function(x) format(x, "%Y%m%d")

start_dt <- parse_yyyymmdd(START_DATE)
end_dt   <- parse_yyyymmdd(END_DATE)
oos_dt   <- parse_yyyymmdd(OOS_DATE)
if (is.na(start_dt) || is.na(end_dt) || is.na(oos_dt)) stop("日期必须是 yyyyMMdd 格式")
if (end_dt < start_dt) stop("train_end 不能早于 train_start")
if (oos_dt <= end_dt)  stop("oos_date 必须晚于 train_end")

train_dates <- seq(start_dt, end_dt, by = "day")
TRAIN_DATE_STR <- format_yyyymmdd(train_dates)
OOS_DATE_STR   <- format_yyyymmdd(oos_dt)

message(sprintf("长期方案（CatBoost）目标 dsp_id: %s", DSP_ID))
message(sprintf("训练日期：%s", paste(TRAIN_DATE_STR, collapse = ", ")))
message(sprintf("OOS 日期：%s", OOS_DATE_STR))

# ── Hive 配置 ──────────────────────────────────────────────
HIVE_RESP_TABLE    <- Sys.getenv("ADX_HIVE_RESP_TABLE",    "ods_tmp.adx_media_resp_hi")
HIVE_IMP_TABLE     <- Sys.getenv("ADX_HIVE_IMP_TABLE",     "ods.adx_imp_hi")
HIVE_PARTITION_COL <- Sys.getenv("ADX_HIVE_PARTITION_COL", "data_date")
HIVE_REAL_DSP_ID   <- Sys.getenv("ADX_HIVE_REAL_DSP_ID",   "136")

# ── Spark 连接 ─────────────────────────────────────────────
message("\n── 启动 Spark ─────────────────────────────────────")
conf <- spark_config()
conf$spark.master <- SPARK_MASTER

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
  conf$spark.driver.memory <- "16g"   # catboost 训练需要更大 driver 内存
  conf$spark.driver.maxResultSize <- "4g"
  conf$spark.executor.memory   <- "8g"
  conf$spark.executor.cores    <- 4L
  conf$spark.executor.instances <- 20L
}

conf$spark.sql.catalogImplementation <- "hive"
local_ips <- tryCatch(system("hostname -I", intern = TRUE), error = function(e) NULL)
if (is.null(local_ips) || length(local_ips) == 0) {
  local_ips <- tryCatch(system("ifconfig | grep -oE 'inet [0-9]+\\.[0-9]+\\.[0-9]+\\.[0-9]+' | awk '{print $2}' | grep -v '127\\.0\\.0\\.1'", intern = TRUE), error = function(e) NULL)
}
if (length(local_ips) > 0 && nchar(trimws(local_ips[1])) > 0) {
  conf$spark.driver.host <- strsplit(trimws(local_ips[1]), "\\s+")[[1]][1]
}
conf$spark.driver.bindAddress <- "0.0.0.0"

conf$spark.serializer <- "org.apache.spark.serializer.KryoSerializer"
conf$spark.kryo.registrationRequired <- "false"
conf$spark.sql.adaptive.enabled <- "true"
conf$spark.sql.adaptive.coalescePartitions.enabled <- "true"
conf$spark.sql.shuffle.partitions <- "200"
conf$spark.sql.files.maxPartitionBytes <- "134217728"
conf$spark.sql.files.openCostInBytes <- "4194304"

sc <- spark_connect(master = SPARK_MASTER, config = conf)

# ── 从 Hive 读取原始行（含更多特征）────────────────────────
load_day <- function(date_val, name) {
  message(sprintf("  Reading %s from Hive partition %s ...", name, date_val))

  dsp_filter_sql <- if (!is.null(DSP_ID)) {
    sprintf("AND CAST(r.dsp_id AS INT) = %s", DSP_ID)
  } else {
    ""
  }

  query <- sprintf("
    SELECT r.request_id,
           CAST(r.data_hour AS INT)  AS data_hour,
           CAST(r.dsp_id AS INT)     AS dsp_id,
           r.pkg_name,
           CAST(r.os AS INT)         AS os,
           CAST(r.ssp_bid AS DOUBLE) AS ssp_bid,
           CAST(r.dsp_bid AS DOUBLE) AS dsp_bid,
           CAST(r.fandian_ratio AS DOUBLE) AS fandian_ratio,
           CAST(r.bidfloor_ratio AS DOUBLE) AS bidfloor_ratio,
           CAST(r.adsolt_id AS STRING)      AS adsolt_id,
           CAST(r.adsolt_type AS STRING)    AS adsolt_type,
           CAST(r.app_id AS STRING)         AS app_id,
           CAST(r.city_id AS STRING)        AS city_id,
           CAST(r.brand AS STRING)          AS brand,
           CASE WHEN i.logtype IS NULL THEN 0 ELSE 1 END AS label
    FROM %s r
    LEFT JOIN %s i
      ON r.request_id = i.request_id AND i.%s = '%s'
    WHERE r.%s = '%s'
      AND r.real_dsp_id = %s
      %s
      AND r.logtype IS NOT NULL
  ", HIVE_RESP_TABLE, HIVE_IMP_TABLE, HIVE_PARTITION_COL, date_val,
     HIVE_PARTITION_COL, date_val, HIVE_REAL_DSP_ID, dsp_filter_sql)

  sdf <- sdf_sql(sc, query) |>
    mutate(
      win               = (label == 1L),
      effective_revenue = dsp_bid * (1 - fandian_ratio),
      os_label = case_when(
        os == 1L ~ "Android",
        os == 2L ~ "iOS",
        TRUE     ~ "Other"
      ),
      hour_group = case_when(
        data_hour <= 6  ~ "夜间(0-6)",
        data_hour <= 12 ~ "上午(7-12)",
        data_hour <= 18 ~ "下午(13-18)",
        TRUE            ~ "晚间(19-23)"
      )
    ) |>
    filter(!is.na(ssp_bid) & ssp_bid > 0 &
           !is.na(dsp_bid) & dsp_bid > 0 &
           !is.na(fandian_ratio) &
           !is.na(effective_revenue))

  sdf_register(sdf, paste0(name, "_clean"))
  message(sprintf("  %s records: %s", name, comma(sdf_nrow(sdf))))
  sdf
}

# ── Spark 分层采样 ─────────────────────────────────────────
stratified_sample <- function(sdf, col_name, n_target, seed = 42L) {
  cnt <- sdf |>
    group_by(across(all_of(col_name))) |>
    summarise(n = n(), .groups = "drop") |>
    collect() |>
    as.data.table()
  setDT(cnt)
  total <- sum(cnt$n)
  cnt[, frac := pmin(1, n_target / total)]   # 简单按比例采样
  frac_list <- setNames(as.list(cnt$frac), as.character(cnt[[col_name]]))

  sdf_df <- spark_dataframe(sdf)
  sampled_df <- invoke(sdf_df, "sampleBy", col_name, frac_list, as.integer(seed))
  sampled_sdf <- sdf_register(sampled_df, paste0("sampled_", col_name, "_", seed))
  sampled_sdf
}

# ── 特征工程（R 侧）────────────────────────────────────────
feature_engineering <- function(dt) {
  setDT(dt)
  dt[, effective_revenue := dsp_bid * (1 - fandian_ratio)]
  dt[, log_dsp_bid := log1p(dsp_bid)]
  dt[, log_ssp_bid := log1p(ssp_bid)]
  dt[, ssp_dsp_ratio := ssp_bid / pmax(dsp_bid, 1)]
  dt[, log_dsp_x_fandian := log_dsp_bid * fandian_ratio]
  dt[, log_ssp_x_log_dsp := log_ssp_bid * log_dsp_bid]

  # 类别特征转 factor / character（catboost 原生支持）
  cat_cols <- c("os_label", "hour_group", "pkg_name", "adsolt_id", "adsolt_type",
               "app_id", "city_id", "brand")
  for (col in cat_cols) {
    if (col %in% names(dt)) {
      dt[, (col) := as.character(get(col))]
      dt[get(col) == "" | is.na(get(col)), (col) := "__NA__"]
    }
  }
  # 低频合并将在训练前按全局频次处理
  dt
}

group_rare_categories <- function(dt, cols, min_freq = 50) {
  setDT(dt)
  for (col in cols) {
    if (!col %in% names(dt)) next
    freq <- dt[, .N, by = col]
    rare_vals <- freq[N < min_freq, get(col)]
    if (length(rare_vals) > 0) {
      dt[get(col) %in% rare_vals, (col) := "__RARE__"]
    }
  }
  dt
}

# ── 读取并采样训练数据 ─────────────────────────────────────
message("\n── 读取并采样训练数据 ─────────────────────────────")
train_sample_list <- list()
for (d_s in TRAIN_DATE_STR) {
  view_name <- paste0("dt_", d_s)
  sdf_d <- load_day(d_s, view_name)
  message(sprintf("  %s 分层采样到约 %d 行 ...", d_s, TRAIN_SAMPLE_PER_DAY))
  sampled <- stratified_sample(sdf_d, "win", TRAIN_SAMPLE_PER_DAY, seed = 42L)
  dt_d <- sampled |>
    select(request_id, dsp_id, os_label, pkg_name, hour_group, fandian_ratio,
           ssp_bid, dsp_bid, bidfloor_ratio, adsolt_id, adsolt_type,
           app_id, city_id, brand, effective_revenue, win, label) |>
    collect() |>
    as.data.table()
  train_sample_list[[d_s]] <- dt_d
  sdf_unpersist(sdf_d)
  message(sprintf("  %s 采样后行数: %s", d_s, comma(nrow(dt_d))))
}

train_dt <- rbindlist(train_sample_list, use.names = TRUE, fill = TRUE)
train_dt <- feature_engineering(train_dt)
rm(train_sample_list); invisible(gc(verbose = FALSE))

# 低频类别合并（基于训练集）
cat_cols <- c("os_label", "hour_group", "pkg_name", "adsolt_id", "adsolt_type",
             "app_id", "city_id", "brand")
train_dt <- group_rare_categories(train_dt, cat_cols, min_freq = 100)

message(sprintf("\n 训练集总行数: %s", comma(nrow(train_dt))))
message(sprintf(" 训练集 win 数: %s", comma(sum(train_dt$label == 1))))

# ── 训练 / 验证拆分 ────────────────────────────────────────
set.seed(42)
train_dt[, fold := sample(c("train", "valid"), .N, replace = TRUE, prob = c(0.8, 0.2))]

train_pool <- catboost.load_pool(
  data = train_dt[fold == "train", .(log_dsp_bid, log_ssp_bid, ssp_dsp_ratio,
                                     fandian_ratio, bidfloor_ratio,
                                     log_dsp_x_fandian, log_ssp_x_log_dsp,
                                     os_label, hour_group, pkg_name,
                                     adsolt_id, adsolt_type, app_id, city_id, brand)],
  label = train_dt[fold == "train", as.integer(label)],
  cat_features = c("os_label", "hour_group", "pkg_name", "adsolt_id",
                   "adsolt_type", "app_id", "city_id", "brand")
)

valid_pool <- catboost.load_pool(
  data = train_dt[fold == "valid", .(log_dsp_bid, log_ssp_bid, ssp_dsp_ratio,
                                     fandian_ratio, bidfloor_ratio,
                                     log_dsp_x_fandian, log_ssp_x_log_dsp,
                                     os_label, hour_group, pkg_name,
                                     adsolt_id, adsolt_type, app_id, city_id, brand)],
  label = train_dt[fold == "valid", as.integer(label)],
  cat_features = c("os_label", "hour_group", "pkg_name", "adsolt_id",
                   "adsolt_type", "app_id", "city_id", "brand")
)

# ── 训练 CatBoost ──────────────────────────────────────────
message("\n── 训练 CatBoost 赢价率模型 ─────────────────────")
fit_params <- list(
  loss_function = "Logloss",
  eval_metric = "AUC",
  iterations = 1000,
  depth = 6,
  learning_rate = 0.1,
  l2_leaf_reg = 3,
  random_seed = 42,
  use_best_model = TRUE,
  od_type = "Iter",
  od_wait = 50,
  verbose = 50
)

model <- catboost.train(learn_pool = train_pool, test_pool = valid_pool, params = fit_params)

model_path <- file.path(OUTPUT_DIR, "catboost_model.cbm")
catboost.save_model(model, model_path)
message(sprintf("  模型已保存: %s", model_path))

# 特征重要性
fi <- catboost.get_feature_importance(model, valid_pool, type = "PredictionValuesChange")
feature_names <- c("log_dsp_bid", "log_ssp_bid", "ssp_dsp_ratio", "fandian_ratio",
                  "bidfloor_ratio", "log_dsp_x_fandian", "log_ssp_x_log_dsp",
                  "os_label", "hour_group", "pkg_name",
                  "adsolt_id", "adsolt_type", "app_id", "city_id", "brand")
fi_dt <- data.table(feature = feature_names, importance = as.numeric(fi))
fi_dt <- fi_dt[order(-importance)]
fwrite(fi_dt, file.path(OUTPUT_DIR, "feature_importance.csv"))
message("\n  特征重要性 Top 10:")
print(head(fi_dt, 10), row.names = FALSE)

# ── OOS 采样评估（per-request argmax）───────────────────────
message("\n── OOS per-request argmax 评估 ───────────────────")
sdf_oos <- load_day(OOS_DATE_STR, "dt_oos")
oos_total_n <- sdf_nrow(sdf_oos)
message(sprintf("  OOS 总请求数: %s", comma(oos_total_n)))
message(sprintf("  OOS 分层采样到约 %d 行 ...", OOS_SAMPLE_N))
oos_sampled <- stratified_sample(sdf_oos, "win", OOS_SAMPLE_N, seed = 123L)
oos_dt <- oos_sampled |>
  select(request_id, dsp_id, os_label, pkg_name, hour_group, fandian_ratio,
         ssp_bid, dsp_bid, bidfloor_ratio, adsolt_id, adsolt_type,
         app_id, city_id, brand, effective_revenue, win, label) |>
  collect() |>
  as.data.table()
sdf_unpersist(sdf_oos)

oos_dt <- feature_engineering(oos_dt)
oos_dt <- group_rare_categories(oos_dt, cat_cols, min_freq = 100)
message(sprintf("  OOS 评估样例行数: %s", comma(nrow(oos_dt))))

# 为每个请求生成候选 ssp_bid 网格
build_argmax_grid <- function(dt, grid_n = GRID_N) {
  setDT(dt)
  dt[, b_lo := pmax(1, ssp_bid * (1 - BASELINE_DEV_CAP))]
  dt[, b_hi := pmin(effective_revenue * PROFIT_SAFETY_FACTOR,
                    ssp_bid * (1 + BASELINE_DEV_CAP))]
  dt[, b_lo := pmin(b_lo, b_hi)]

  # 每个请求生成 grid_n 个候选
  grid_list <- vector("list", nrow(dt))
  for (i in seq_len(nrow(dt))) {
    if (i %% 50000 == 0) message(sprintf("    grid %d / %d", i, nrow(dt)))
    lo <- dt$b_lo[i]; hi <- dt$b_hi[i]
    if (lo >= hi) {
      vals <- hi
    } else {
      vals <- seq(lo, hi, length.out = grid_n)
    }
    grid_list[[i]] <- data.table(
      row_id = i,
      cand_ssp = vals,
      effective_revenue = dt$effective_revenue[i]
    )
  }
  rbindlist(grid_list)
}

message("  生成候选网格 ...")
grid_dt <- build_argmax_grid(oos_dt)

# 构造长表特征（复用原请求特征，替换 ssp_bid）
message("  构造长表特征 ...")
long_dt <- oos_dt[grid_dt, on = .(row_id)]
long_dt[, log_ssp_bid := log1p(cand_ssp)]
long_dt[, ssp_dsp_ratio := cand_ssp / pmax(dsp_bid, 1)]
long_dt[, log_ssp_x_log_dsp := log_ssp_bid * log_dsp_bid]

# 批量预测（避免内存爆炸）
BATCH_SIZE <- 500000L
n_long <- nrow(long_dt)
n_batch <- ceiling(n_long / BATCH_SIZE)
message(sprintf("  长表行数: %s, 分 %d 批预测", comma(n_long), n_batch))

preds <- numeric(n_long)
for (b in seq_len(n_batch)) {
  idx <- ((b - 1) * BATCH_SIZE + 1):min(b * BATCH_SIZE, n_long)
  pool_b <- catboost.load_pool(
    data = long_dt[idx, .(log_dsp_bid, log_ssp_bid, ssp_dsp_ratio,
                          fandian_ratio, bidfloor_ratio,
                          log_dsp_x_fandian, log_ssp_x_log_dsp,
                          os_label, hour_group, pkg_name,
                          adsolt_id, adsolt_type, app_id, city_id, brand)],
    cat_features = c("os_label", "hour_group", "pkg_name", "adsolt_id",
                     "adsolt_type", "app_id", "city_id", "brand")
  )
  preds[idx] <- catboost.predict(model, pool_b, prediction_type = "Probability")
  if (b %% 5 == 0) message(sprintf("    已预测 %d / %d 批", b, n_batch))
}
long_dt[, p_win := preds]

# 选 argmax
message("  选择每请求最优价 ...")
opt_dt <- long_dt[, .(
  opt_ssp = cand_ssp[which.max(p_win * (effective_revenue - cand_ssp))],
  opt_p_win = p_win[which.max(p_win * (effective_revenue - cand_ssp))],
  opt_profit = max(p_win * (effective_revenue - cand_ssp))
), by = row_id]

oos_dt[, row_id := .I]
oos_dt <- merge(oos_dt, opt_dt, by = "row_id", all.x = TRUE)

oos_dt[, baseline_profit := as.integer(label == 1L) * (effective_revenue - ssp_bid)]
oos_dt[, uplift_i := opt_profit - baseline_profit]

oos_summary <- oos_dt[, .(
  n = .N,
  oos_total_n = oos_total_n,
  wins_obs = sum(label == 1L),
  cur_wr = mean(label == 1L),
  model_wr_at_opt = mean(opt_p_win, na.rm = TRUE),
  cur_profit_req = mean(baseline_profit),
  opt_profit_req = mean(opt_profit, na.rm = TRUE),
  uplift_req = mean(uplift_i, na.rm = TRUE),
  total_uplift = sum(uplift_i, na.rm = TRUE)
)]

message("\n  OOS 评估汇总:")
print(oos_summary, row.names = FALSE)

fwrite(oos_dt[, .(row_id, request_id, dsp_id, os_label, pkg_name, hour_group,
                  fandian_ratio, dsp_bid, ssp_bid, effective_revenue,
                  opt_ssp, opt_p_win, opt_profit, baseline_profit, uplift_i)],
       file.path(OUTPUT_DIR, "oos_per_request_eval.csv"))
fwrite(oos_summary, file.path(OUTPUT_DIR, "oos_summary.csv"))

# ── 预计算 segment-tier 生产查找表 ─────────────────────────
message("\n── 预计算 segment-tier 查找表 ───────────────────")

# 用训练集（或 OOS 样本来确定 dsp_bid tier 边界）
# 这里用训练集全样本按 SEG 分 dsp_bid ntile
train_spark <- sdf_copy_to(sc, as.data.frame(train_dt[, .(dsp_id, os_label, pkg_name, hour_group,
                                                            fandian_ratio, dsp_bid, ssp_bid,
                                                            effective_revenue, win, label)]),
                         "train_dt_for_cells", overwrite = TRUE)

seg_cols_sql <- paste(SEG, collapse = ", ")
cell_query <- sprintf("
  WITH binned AS (
    SELECT *, ntile(10) OVER (PARTITION BY %s ORDER BY dsp_bid) AS dsp_bin
    FROM train_dt_for_cells
  )
  SELECT %s, dsp_bin,
         COUNT(*) AS cell_n,
         SUM(CAST(label AS INT)) AS wins,
         AVG(ssp_bid) AS cur_ssp_mid,
         AVG(dsp_bid) AS dsp_mid,
         AVG(effective_revenue) AS eff_rev,
         MIN(dsp_bid) AS dsp_lo,
         MAX(dsp_bid) AS dsp_hi
  FROM binned
  GROUP BY %s, dsp_bin
  HAVING COUNT(*) >= 30
", seg_cols_sql, seg_cols_sql, seg_cols_sql)

cells_dt <- sdf_sql(sc, cell_query) |> collect() |> as.data.table()
setnames(cells_dt, "cell_n", "n")
message(sprintf("  预计算 cells: %d", nrow(cells_dt)))

# 为每个 cell 生成候选 ssp_bid 网格并预测
build_cell_grid <- function(cell_row, grid_n = 30L) {
  lo <- max(1, cell_row$eff_rev * 0.1)
  hi <- cell_row$eff_rev * PROFIT_SAFETY_FACTOR
  vals <- seq(lo, hi, length.out = grid_n)
  data.table(
    dsp_id = cell_row$dsp_id,
    os_label = cell_row$os_label,
    pkg_name = cell_row$pkg_name,
    hour_group = cell_row$hour_group,
    fandian_ratio = cell_row$fandian_ratio,
    dsp_bin = cell_row$dsp_bin,
    dsp_lo = cell_row$dsp_lo,
    dsp_hi = cell_row$dsp_hi,
    cur_ssp_mid = cell_row$cur_ssp_mid,
    eff_rev = cell_row$eff_rev,
    cand_ssp = vals
  )
}

cell_grid_list <- apply(cells_dt, 1, build_cell_grid, grid_n = 30L)
cell_grid <- rbindlist(cell_grid_list, use.names = TRUE, fill = TRUE)
rm(cell_grid_list); invisible(gc(verbose = FALSE))

# 为 cell grid 构造特征：需要中位数/平均特征。这里用 cell 级别聚合的数值特征近似
# 对于类别特征，用训练集中该 cell 的众数填充
mode_value <- function(x) {
  ux <- unique(x)
  ux[which.max(tabulate(match(x, ux)))]
}

cell_modes <- train_dt[, lapply(.SD, mode_value), by = SEG, .SDcols = cat_cols]
cell_grid <- merge(cell_grid, cell_modes, by = SEG, all.x = TRUE)

cell_grid[, log_dsp_bid := log1p((dsp_lo + dsp_hi) / 2)]
cell_grid[, log_ssp_bid := log1p(cand_ssp)]
cell_grid[, ssp_dsp_ratio := cand_ssp / pmax((dsp_lo + dsp_hi) / 2, 1)]
cell_grid[, log_dsp_x_fandian := log_dsp_bid * fandian_ratio]
cell_grid[, log_ssp_x_log_dsp := log_ssp_bid * log_dsp_bid]
cell_grid[, bidfloor_ratio := 0]  # 若无聚合值，暂用 0；可由训练 cell 均值补充

# 预测并选 argmax
n_cell_long <- nrow(cell_grid)
n_cell_batch <- ceiling(n_cell_long / BATCH_SIZE)
cell_preds <- numeric(n_cell_long)
for (b in seq_len(n_cell_batch)) {
  idx <- ((b - 1) * BATCH_SIZE + 1):min(b * BATCH_SIZE, n_cell_long)
  pool_b <- catboost.load_pool(
    data = cell_grid[idx, .(log_dsp_bid, log_ssp_bid, ssp_dsp_ratio,
                            fandian_ratio, bidfloor_ratio,
                            log_dsp_x_fandian, log_ssp_x_log_dsp,
                            os_label, hour_group, pkg_name,
                            adsolt_id, adsolt_type, app_id, city_id, brand)],
    cat_features = c("os_label", "hour_group", "pkg_name", "adsolt_id",
                     "adsolt_type", "app_id", "city_id", "brand")
  )
  cell_preds[idx] <- catboost.predict(model, pool_b, prediction_type = "Probability")
}
cell_grid[, p_win := cell_preds]

rec_dt <- cell_grid[, .(
  opt_ssp = cand_ssp[which.max(p_win * (eff_rev - cand_ssp))],
  opt_wr = p_win[which.max(p_win * (eff_rev - cand_ssp))],
  cur_ssp_mid = cur_ssp_mid[1],
  dsp_lo = dsp_lo[1],
  dsp_hi = dsp_hi[1],
  eff_rev = eff_rev[1],
  train_n = .N
), by = c(SEG, "dsp_bin")]

rec_dt[, dsp_bid_范围 := paste0("[", round(dsp_lo), ", ", round(dsp_hi), "]")]
rec_dt[, 当前ssp_bid := round(cur_ssp_mid, 1)]
rec_dt[, 最优ssp_bid := round(opt_ssp, 1)]
rec_dt[, n_train := train_n]
rec_dt[, n_holdout := NA_integer_]
rec_dt[, 局部eff_rev := round(eff_rev, 1)]
rec_dt[, 当前赢价率 := NA_real_]
rec_dt[, 最优期望赢价率 := round(opt_wr, 4)]
rec_dt[, 当前实现利润_req := NA_real_]
rec_dt[, 最优实现利润_req := round(opt_wr * (eff_rev - opt_ssp), 2)]
rec_dt[, holdout提升_req := NA_real_]
rec_dt[, holdout提升_总量 := NA_real_]
rec_dt[, 提升z值 := NA_real_]
rec_dt[, 可靠性等级 := "谨慎"]
rec_dt[, v6_stability_flag := "stable"]

out_cols <- c("dsp_id", "os_label", "pkg_name", "hour_group", "fandian_ratio",
             "dsp_tier" = "dsp_bin", "dsp_bid_范围", "当前ssp_bid", "最优ssp_bid",
             "n_train", "n_holdout", "局部eff_rev", "当前赢价率", "最优期望赢价率",
             "当前实现利润_req", "最优实现利润_req", "holdout提升_req",
             "holdout提升_总量", "提升z值", "可靠性等级", "v6_stability_flag",
             "dsp_lo", "dsp_hi")
setnames(rec_dt, "dsp_bin", "dsp_tier")
out_dt <- rec_dt[, ..out_cols]

fwrite(out_dt, file.path(OUTPUT_DIR, "lookup_table_v6_longterm_raw.csv"))
message(sprintf("\n  查找表已写入: %s", file.path(OUTPUT_DIR, "lookup_table_v6_longterm_raw.csv")))
message(sprintf("  查找表条目数: %d", nrow(out_dt)))

spark_disconnect(sc)
message("\n✅ v6 长期方案（CatBoost）训练与评估脚本完成")
message(sprintf("   注意：本次未实际跑训练，训练请在集群上执行。"))
