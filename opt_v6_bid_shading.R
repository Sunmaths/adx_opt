# ============================================================
#  ADX model-based bid shading — CatBoost 赢价率模型 + trust-region 定价（M1+M2）
#
#  思路（替代 segment 查找表定价）：
#    1. 跨 dsp 训练 P(win | features, ssp_bid)（log_ssp_bid 单调约束）。
#    2. 在 20% 验证集上做 isotonic 概率校准（劣化则回退 Platt）。
#    3. 直接在 serving 骨架（segment × dsp_bid tier）上定价：
#       - trust region 锚定观测价格支撑（segment q05~q95，cap V×safety_factor）
#       - baseline 用观测赢价率（coverage 局部带宽），非模型自估
#       - revenue_dual：λ∈[0.05,100] 二分，floor = max(0, 观测基线利润) × PROFIT_FLOOR_REL
#       - 全量覆盖：每个骨架 key 必出价（稀疏走父级支撑 + "cautious"）
#    4. 输出 lookup_table_v6_bid_shading_raw.csv 供 make_prod_table_bid_shading.R 物化。
#
#  用法：
#    Rscript opt_v6_bid_shading.R [master] [output_dir] [train_start] [train_end] [oos_date] [prod_date] [dsp_id] [objective] [profit_floor_rel] [safety_factor]
#
#  示例：
#    Rscript opt_v6_bid_shading.R yarn output_all/optimization_v6_bid_shading_dsp616 20260824 20260827 20260828 20260829 616 revenue_dual 1.0 0.95
#
#  环境变量：
#    SKIP_TRAIN=1 + LOAD_MODEL_PATH=<dir>  — 跳过训练，加载已有模型 + 校准表，只做骨架定价
#    SKIP_OOS=1                            — 跳过 OOS 校准诊断（定价仍需要模型）
#    BS_SKELETON_PATH / BS_SUPPORT_PATH / BS_COVERAGE_TRAIN_PATH — 骨架/支撑/coverage 输入路径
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
SPARK_MASTER  <- if (length(args) >= 1) args[1] else "yarn"
OUTPUT_DIR    <- if (length(args) >= 2) args[2] else "output_all/optimization_v6_bid_shading_dsp616"
START_DATE    <- if (length(args) >= 3) args[3] else stop("必须提供 train_start（yyyyMMdd）")
END_DATE      <- if (length(args) >= 4) args[4] else stop("必须提供 train_end（yyyyMMdd）")
OOS_DATE      <- if (length(args) >= 5) args[5] else stop("必须提供 oos_date（yyyyMMdd）")
PROD_DATE     <- if (length(args) >= 6) args[6] else stop("必须提供 prod_date（yyyyMMdd）")
DSP_ID        <- if (length(args) >= 7) as.integer(args[7]) else 616L
OBJECTIVE     <- if (length(args) >= 8) args[8] else "revenue_dual"
PROFIT_FLOOR_REL <- if (length(args) >= 9) as.numeric(args[9]) else 1.0   # 利润 floor 相对观测基线利润的比例
PROFIT_SAFETY_FACTOR <- if (length(args) >= 10) as.numeric(args[10]) else 0.95

if (!OBJECTIVE %in% c("profit", "revenue_dual")) stop("objective 必须是 profit 或 revenue_dual")

env_flag <- function(x, default = "FALSE") {
  v <- Sys.getenv(x, default)
  v %in% c("1", "TRUE", "true", "T")
}
SKIP_TRAIN     <- env_flag("SKIP_TRAIN")
LOAD_MODEL_PATH <- Sys.getenv("LOAD_MODEL_PATH", "")
SKIP_OOS       <- env_flag("SKIP_OOS")

TRAIN_SAMPLE_PER_DAY <- 200000L   # 跨 dsp 每天采样行数（dsp616 全量，不在此限）
CROSS_DSP_HASH_K     <- 2L        # 跨 dsp SQL 内 hash 采样：% 1000 < K ≈ 0.2%（62.9M 行/天 → ~13 万）
# 目标 dsp 流量采样：hash % 1000 < K（默认 200=20%，集群健康且流量小时可 1000 全量；
# 大流量 dsp 需调小，如 767→20、439→2）
TARGET_DSP_SAMPLE_K  <- as.integer(Sys.getenv("BS_TARGET_DSP_SAMPLE_K",
                                     Sys.getenv("BS_DSP616_SAMPLE_K", "200")))
OOS_SAMPLE_N         <- 100000L   # OOS 校准诊断采样数
GRID_N               <- 41L       # 每 key 候选网格点数
BATCH_SIZE           <- 500000L   # catboost 预测分批大小
LOCAL_BAND           <- 0.10      # 观测基线赢价率：cur 价 ±10% 邻域
MIN_LOCAL_N          <- 30L       # 邻域最小样本
LAMBDA_LO            <- 0.05      # λ 下限（消灭 λ=0 退化）
LAMBDA_HI            <- 100.0
MIN_EXTRA_FEAT_IMPORTANCE <- 1.0  # brand/city_id 保留阈值（PredictionValuesChange）

SEG       <- c("dsp_id", "os_label", "pkg_name", "hour_group", "fandian_ratio")
SEG_NO_DSP <- c("os_label", "pkg_name", "hour_group", "fandian_ratio")

parse_yyyymmdd <- function(x) as.Date(x, format = "%Y%m%d")
format_yyyymmdd <- function(x) format(x, "%Y%m%d")

train_dates <- format(seq(parse_yyyymmdd(START_DATE), parse_yyyymmdd(END_DATE), by = "day"), "%Y%m%d")
OOS_DATE_STR <- format_yyyymmdd(parse_yyyymmdd(OOS_DATE))

if (!SKIP_TRAIN) {
  message(sprintf("bid shading（CatBoost）目标 dsp_id: %s", DSP_ID))
  message(sprintf("优化目标: %s, PROFIT_FLOOR_REL: %s, SAFETY_FACTOR: %s", OBJECTIVE, PROFIT_FLOOR_REL, PROFIT_SAFETY_FACTOR))
  message(sprintf("训练日期：%s", paste(train_dates, collapse = ", ")))
  message(sprintf("OOS 日期：%s", OOS_DATE_STR))
}

# ── Hive 配置 ──────────────────────────────────────────────
HIVE_RESP_TABLE    <- Sys.getenv("ADX_HIVE_RESP_TABLE",    "ods_tmp.adx_media_resp_hi")
HIVE_IMP_TABLE     <- Sys.getenv("ADX_HIVE_IMP_TABLE",     "ods.adx_imp_hi")
HIVE_PARTITION_COL <- Sys.getenv("ADX_HIVE_PARTITION_COL", "data_date")
HIVE_REAL_DSP_ID   <- Sys.getenv("ADX_HIVE_REAL_DSP_ID",   "136")

# 骨架 / 支撑 / coverage 输入（M0 产物）
SKELETON_PATH <- if (nzchar(Sys.getenv("BS_SKELETON_PATH"))) Sys.getenv("BS_SKELETON_PATH") else
  file.path(OUTPUT_DIR, sprintf("segment_keys_master_bid_shading_dsp%d.csv", DSP_ID))
SUPPORT_PATH <- if (nzchar(Sys.getenv("BS_SUPPORT_PATH"))) Sys.getenv("BS_SUPPORT_PATH") else
  file.path(OUTPUT_DIR, "segment_price_support.csv")
COVERAGE_TRAIN_PATH <- if (nzchar(Sys.getenv("BS_COVERAGE_TRAIN_PATH"))) Sys.getenv("BS_COVERAGE_TRAIN_PATH") else
  file.path(OUTPUT_DIR, "coverage_train.csv")

dir.create(OUTPUT_DIR, showWarnings = FALSE, recursive = TRUE)

# ── 工具：isotonic 校准 ────────────────────────────────────
fit_isotonic_calibration <- function(p, y) {
  # p: 原始概率；y: 0/1 标签。返回 step 函数数据表 (p_raw, p_cal)
  ok <- is.finite(p) & is.finite(y)
  if (any(!ok)) warning(sprintf("isotonic 校准：剔除 %d 个非有限样本", sum(!ok)))
  p <- p[ok]; y <- y[ok]
  o <- order(p)
  iso <- isoreg(p[o], y[o])
  cal <- data.table(p_raw = iso$x, p_cal = pmin(pmax(iso$yf, 0), 1))
  cal <- cal[is.finite(p_raw)][order(p_raw)]
  cal
}

apply_calibration <- function(cal, p) {
  # cal: data.table(p_raw, p_cal)（p_raw 升序）；p: 待校准概率向量
  idx <- findInterval(p, cal$p_raw)
  idx <- pmax(1L, pmin(nrow(cal), idx))
  pmin(pmax(cal$p_cal[idx], 0), 1)
}

fit_platt_calibration <- function(p, y) {
  # Platt：logit 回归，返回 (a, b) 参数
  logit_p <- qlogis(pmin(pmax(p, 1e-6), 1 - 1e-6))
  fit <- glm(y ~ logit_p, family = binomial)
  coef(fit)
}

apply_platt <- function(params, p) {
  logit_p <- qlogis(pmin(pmax(p, 1e-6), 1 - 1e-6))
  plogis(params[1] + params[2] * logit_p)
}

logloss <- function(p, y) {
  p <- pmin(pmax(p, 1e-6), 1 - 1e-6)
  -mean(y * log(p) + (1 - y) * log(1 - p))
}

# ── 工具：预测（含校准）────────────────────────────────────
predict_batch <- function(model, dt, model_features, cat_cols, batch_size = BATCH_SIZE) {
  n <- nrow(dt)
  out <- numeric(n)
  nb <- ceiling(n / batch_size)
  for (b in seq_len(nb)) {
    idx <- ((b - 1) * batch_size + 1):min(b * batch_size, n)
    pool_b <- catboost.load_pool(data = dt[idx, ..model_features], cat_features = cat_cols)
    out[idx] <- catboost.predict(model, pool_b, prediction_type = "Probability")
  }
  out
}

calibrated_predict <- function(model, dt, model_features, cat_cols, calib, batch_size = BATCH_SIZE) {
  p_raw <- predict_batch(model, dt, model_features, cat_cols, batch_size)
  if (calib$type == "isotonic") apply_calibration(calib$table, p_raw)
  else if (calib$type == "platt") apply_platt(calib$params, p_raw)
  else p_raw
}

# ── Spark 连接（训练路径才需要）────────────────────────────
sc <- NULL
if (!SKIP_TRAIN || !SKIP_OOS) {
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
    # yarn 模式必须用 sparklyr.shell.* 键才会传进 spark-submit（spark.driver.memory 仅对 local 生效）
    conf[["sparklyr.shell.driver-memory"]] <- "32g"
    conf$spark.driver.memory <- "32g"
    conf$spark.driver.maxResultSize <- "8g"
    conf[["sparklyr.shell.executor-memory"]] <- "8g"
    conf$spark.executor.memory   <- "8g"
    conf$spark.executor.memoryOverhead <- "2048"
    conf$spark.executor.cores    <- 4L
    conf$spark.executor.instances <- 10L
    # 集群偶发 TaskResultLost/节点黑名单：关闭黑名单 + 加大任务重试（HDFS-write 模式
    # 下无 driver 取结果环节，长超时不再必要，用默认 120s 快速失败重试）
    conf$spark.blacklist.enabled <- "false"
    conf$spark.task.maxFailures <- "8"
  }
  conf$spark.sql.catalogImplementation <- "hive"
  # driver 地址：固定为 head 节点 IP（与整晚稳定的 coverage 脚本一致）。
  # 动态 hostname -I 可能选错网卡 IP，导致 executor 回连 driver 取结果失败
  # （TaskResultLost: result lost from block manager）
  conf$spark.driver.host <- Sys.getenv("SPARK_DRIVER_HOST", "192.168.62.178")
  conf$spark.driver.bindAddress <- "0.0.0.0"
  conf$spark.serializer <- "org.apache.spark.serializer.KryoSerializer"
  conf$spark.kryo.registrationRequired <- "false"
  # CDH 6.3.2 / Spark 2.4 的 AQE（ExchangeCoordinator）不可靠：awaitResult/TaskResultLost
  # 反复导致 job abort（coverage 脚本同样关闭后整晚稳定）
  conf$spark.sql.adaptive.enabled <- "false"
  conf$spark.sql.shuffle.partitions <- "200"
  conf$spark.sql.files.maxPartitionBytes <- "134217728"
  conf$spark.sql.files.openCostInBytes <- "4194304"
  sc <- spark_connect(master = SPARK_MASTER, config = conf)
}

# ── 从 Hive 读取原始行（HDFS-write 模式）──────────────────
# 关键设计：不使用 collect()（executor → driver block manager 取结果在本集群
# 反复出现 TaskResultLost），而是 Spark 写 CSV 到 HDFS → getmerge 本地 → fread。
# 这是 coverage/skeleton 脚本整晚零失败的模式。
load_day <- function(date_val, name, dsp_filter_val = DSP_ID, add_extra_cols = FALSE, hash_sample_k = NULL) {
  message(sprintf("  Reading %s from Hive partition %s ...", name, date_val))
  dsp_filter_sql <- if (!is.null(dsp_filter_val)) {
    sprintf("AND CAST(r.dsp_id AS INT) = %s", dsp_filter_val)
  } else {
    ""
  }
  # SQL 内 hash 采样（跨 dsp 大分区必须，避免 62.9M 行写盘/传输）
  hash_filter_sql <- if (!is.null(hash_sample_k)) {
    sprintf("AND (abs(hash(r.request_id)) %% 1000) < %d", hash_sample_k)
  } else {
    ""
  }
  extra_cols <- if (add_extra_cols) {
    ",\n           CAST(r.city_id AS STRING)        AS city_id,\n           CAST(r.brand AS STRING)          AS brand"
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
           CAST(r.bidfloor_ratio AS DOUBLE) AS bidfloor_ratio%s,
           CASE WHEN i.logtype IS NULL THEN 0 ELSE 1 END AS label
    FROM %s r
    LEFT JOIN %s i
      ON r.request_id = i.request_id AND i.%s = '%s'
    WHERE r.%s = '%s'
      AND r.real_dsp_id = %s
      AND CAST(r.ssp_bid AS DOUBLE) > 0
      AND CAST(r.dsp_bid AS DOUBLE) > 0
      AND r.fandian_ratio IS NOT NULL
      %s
      %s
      AND r.logtype IS NOT NULL
  ", extra_cols, HIVE_RESP_TABLE, HIVE_IMP_TABLE, HIVE_PARTITION_COL, date_val,
     HIVE_PARTITION_COL, date_val, HIVE_REAL_DSP_ID, dsp_filter_sql, hash_filter_sql)

  sdf <- sdf_sql(sc, query)

  hdfs_tmp <- sprintf("hdfs:///tmp/adx_bs_%s_%d", name, as.integer(Sys.time()))
  spark_write_csv(sdf, path = hdfs_tmp, header = FALSE, mode = "overwrite")
  local_tmp <- file.path(OUTPUT_DIR, sprintf(".tmp_%s.csv", name))
  system(sprintf("hdfs dfs -getmerge %s %s && hdfs dfs -rm -r %s",
                 hdfs_tmp, local_tmp, hdfs_tmp))
  dt <- fread(local_tmp, encoding = "UTF-8")
  file.remove(local_tmp)

  csv_cols <- c("request_id", "data_hour", "dsp_id", "pkg_name", "os",
                "ssp_bid", "dsp_bid", "fandian_ratio", "bidfloor_ratio")
  if (add_extra_cols) csv_cols <- c(csv_cols, "city_id", "brand")
  csv_cols <- c(csv_cols, "label")
  if (ncol(dt) != length(csv_cols)) stop(sprintf("%s: 列数 %d != %d", name, ncol(dt), length(csv_cols)))
  setnames(dt, csv_cols)

  # R 侧派生（与 dplyr mutate/filter 等价）
  dt[, os := as.integer(os)]
  dt[, data_hour := as.integer(data_hour)]
  dt[, dsp_id := as.integer(dsp_id)]
  dt[, label := as.integer(label)]
  dt[, win := label == 1L]
  dt[, effective_revenue := dsp_bid * (1 - fandian_ratio)]
  dt[, os_label := fcase(os == 1L, "Android", os == 2L, "iOS", default = "Other")]
  dt[, hour_group := fcase(data_hour <= 6, "夜间(0-6)", data_hour <= 12, "上午(7-12)",
                           data_hour <= 18, "下午(13-18)", default = "晚间(19-23)")]
  dt <- dt[!is.na(ssp_bid) & ssp_bid > 0 & !is.na(dsp_bid) & dsp_bid > 0 &
           !is.na(fandian_ratio) & !is.na(effective_revenue)]
  message(sprintf("  %s records: %s", name, comma(nrow(dt))))
  dt
}

# ── 特征工程（R 侧）────────────────────────────────────────
feature_engineering <- function(dt, cat_cols) {
  setDT(dt)
  dt[, effective_revenue := dsp_bid * (1 - fandian_ratio)]
  dt[, log_dsp_bid := log1p(dsp_bid)]
  dt[, log_ssp_bid := log1p(ssp_bid)]
  dt[, ssp_dsp_ratio := ssp_bid / pmax(dsp_bid, 1)]
  dt[, log_dsp_x_fandian := log_dsp_bid * fandian_ratio]
  dt[, log_ssp_x_log_dsp := log_ssp_bid * log_dsp_bid]
  for (col in cat_cols) {
    if (col %in% names(dt)) {
      dt[, (col) := as.character(get(col))]
      dt[get(col) == "" | is.na(get(col)), (col) := "__NA__"]
    }
  }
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

factorize_with_levels <- function(dt, cat_cols, train_levels = NULL) {
  for (col in cat_cols) {
    if (is.null(train_levels)) {
      dt[, (col) := as.factor(get(col))]
    } else {
      dt[, (col) := factor(as.character(get(col)), levels = train_levels[[col]])]
    }
  }
  dt
}

# ════════════════════════════════════════════════════════════
#  M1：训练（SKIP_TRAIN=1 时跳过）
# ════════════════════════════════════════════════════════════
train_levels <- NULL
calib <- NULL

if (!SKIP_TRAIN) {
  message("\n── 读取并采样训练数据 ─────────────────────────────")
  base_cat_cols <- c("dsp_id", "os_label", "hour_group", "pkg_name")
  extra_cat_cols <- c("city_id", "brand")

  keep_cols <- c("request_id", "dsp_id", "os_label", "pkg_name", "hour_group",
                 "fandian_ratio", "ssp_bid", "dsp_bid", "bidfloor_ratio",
                 "effective_revenue", "win", "label", "city_id", "brand")
  train_sample_list <- list()
  for (d_s in train_dates) {
    # 跨 dsp：SQL 内 hash 采样（HDFS-write 模式，无 collect）
    dt_cross <- load_day(d_s, paste0("dt_cross_", d_s),
                         dsp_filter_val = NULL, add_extra_cols = TRUE,
                         hash_sample_k = CROSS_DSP_HASH_K)
    # 目标 dsp 流量（hash 采样强度由 BS_TARGET_DSP_SAMPLE_K 控制；≥1000 视为全量）
    dt_tgt <- load_day(d_s, paste0("dt_tgt_", d_s),
                       dsp_filter_val = DSP_ID, add_extra_cols = TRUE,
                       hash_sample_k = if (TARGET_DSP_SAMPLE_K >= 1000) NULL else TARGET_DSP_SAMPLE_K)
    dt_cross <- dt_cross[, keep_cols, with = FALSE]
    dt_tgt <- dt_tgt[, keep_cols, with = FALSE]
    train_sample_list[[d_s]] <- rbindlist(list(dt_cross, dt_tgt), use.names = TRUE, fill = TRUE)
    message(sprintf("  %s: 跨 dsp 采样 %s + 目标 dsp %s",
                    d_s, comma(nrow(dt_cross)), comma(nrow(dt_tgt))))
  }

  train_dt <- rbindlist(train_sample_list, use.names = TRUE, fill = TRUE)
  rm(train_sample_list); invisible(gc(verbose = FALSE))

  train_dt <- feature_engineering(train_dt, c(base_cat_cols, extra_cat_cols))
  train_dt <- group_rare_categories(train_dt, base_cat_cols, min_freq = 100)
  train_dt <- group_rare_categories(train_dt, extra_cat_cols, min_freq = 2000)

  num_features <- c("log_dsp_bid", "log_ssp_bid", "ssp_dsp_ratio", "fandian_ratio",
                    "bidfloor_ratio", "log_dsp_x_fandian", "log_ssp_x_log_dsp")

  train_model <- function(cat_cols_use) {
    message(sprintf("  训练特征: %s", paste(c(cat_cols_use), collapse = ", ")))
    factorize_with_levels(train_dt, cat_cols_use)
    levels_out <- list()
    for (col in cat_cols_use) levels_out[[col]] <- levels(train_dt[[col]])

    set.seed(42)
    train_dt[, fold := sample(c("train", "valid"), .N, replace = TRUE, prob = c(0.8, 0.2))]
    model_features <- c(num_features, cat_cols_use)

    train_pool <- catboost.load_pool(
      data = train_dt[fold == "train", ..model_features],
      label = train_dt[fold == "train", as.integer(label)],
      cat_features = cat_cols_use
    )
    valid_pool <- catboost.load_pool(
      data = train_dt[fold == "valid", ..model_features],
      label = train_dt[fold == "valid", as.integer(label)],
      cat_features = cat_cols_use
    )

    # 单调约束：log_ssp_bid（第 2 个数值特征）非降
    mono <- rep(0L, length(model_features))
    mono[which(model_features == "log_ssp_bid")] <- 1L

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
      verbose = 50,
      monotone_constraints = mono
    )
    model <- catboost.train(learn_pool = train_pool, test_pool = valid_pool, params = fit_params)

    list(model = model, model_features = model_features, cat_cols = cat_cols_use,
         levels_out = levels_out, valid_pool = valid_pool)
  }

  message(sprintf("\n  训练集总行数: %s，win 数: %s",
                  comma(nrow(train_dt)), comma(sum(train_dt$label == 1))))

  message("\n── 第一轮训练（含 brand/city_id 特征筛选）──────────")
  res <- train_model(c(base_cat_cols, extra_cat_cols))
  fi <- catboost.get_feature_importance(res$model, res$valid_pool, type = "PredictionValuesChange")
  fi_dt <- data.table(feature = res$model_features, importance = as.numeric(fi))
  extra_imp <- fi_dt[feature %in% extra_cat_cols, sum(importance, na.rm = TRUE)]
  message(sprintf("  brand+city_id 特征重要性合计: %.2f（阈值 %.1f）", extra_imp, MIN_EXTRA_FEAT_IMPORTANCE))

  if (extra_imp < MIN_EXTRA_FEAT_IMPORTANCE) {
    message("  brand/city_id 未达保留阈值，丢弃并重训 ...")
    train_dt[, c("city_id", "brand") := NULL]
    res <- train_model(base_cat_cols)
  } else {
    message("  brand/city_id 保留")
  }

  model <- res$model
  model_features <- res$model_features
  cat_cols <- res$cat_cols
  train_levels <- res$levels_out
  valid_pool <- res$valid_pool

  catboost.save_model(model, file.path(OUTPUT_DIR, "catboost_model.cbm"))

  fi <- catboost.get_feature_importance(model, valid_pool, type = "PredictionValuesChange")
  fi_dt <- data.table(feature = model_features, importance = as.numeric(fi))
  fi_dt <- fi_dt[order(-importance)]
  fwrite(fi_dt, file.path(OUTPUT_DIR, "feature_importance.csv"))
  message("\n  特征重要性 Top 10:")
  print(head(fi_dt, 10), row.names = FALSE)

  # ── 概率校准（修复乐观偏差）──────────────────────────────
  message("\n── 概率校准 ────────────────────────────────────")
  valid_dt <- train_dt[fold == "valid"]
  set.seed(123)
  cal_sample <- valid_dt[sample(.N, min(.N, 200000L))]
  p_valid_raw <- predict_batch(model, cal_sample, model_features, cat_cols, batch_size = 200000L)
  n_bad_pred <- sum(!is.finite(p_valid_raw))
  if (n_bad_pred > 0) warning(sprintf("校准样本中存在 %d 个非有限预测值", n_bad_pred))
  ok_cal <- is.finite(p_valid_raw) & !is.na(cal_sample$label)
  p_valid_raw <- p_valid_raw[ok_cal]
  y_valid <- as.integer(cal_sample$label)[ok_cal]
  ll_raw <- logloss(p_valid_raw, y_valid)

  iso_table <- fit_isotonic_calibration(p_valid_raw, y_valid)
  p_valid_iso <- apply_calibration(iso_table, p_valid_raw)
  ll_iso <- logloss(p_valid_iso, y_valid)

  if (ll_iso <= ll_raw) {
    calib <- list(type = "isotonic", table = iso_table, params = NULL)
    message(sprintf("  isotonic 校准：logloss %.5f -> %.5f", ll_raw, ll_iso))
  } else {
    platt_params <- fit_platt_calibration(p_valid_raw, y_valid)
    p_valid_platt <- apply_platt(platt_params, p_valid_raw)
    ll_platt <- logloss(p_valid_platt, y_valid)
    calib <- list(type = "platt", table = NULL, params = platt_params)
    message(sprintf("  isotonic 劣化（%.5f），回退 Platt：logloss %.5f -> %.5f", ll_iso, ll_raw, ll_platt))
  }

  fwrite(rbindlist(list(
    data.table(param = "calibrator", value = calib$type),
    if (!is.null(calib$table)) calib$table[, .(param = paste0("iso_", p_raw), value = p_cal)] else NULL,
    if (!is.null(calib$params)) data.table(param = c("platt_a", "platt_b"), value = calib$params) else NULL
  ), use.names = TRUE, fill = TRUE), file.path(OUTPUT_DIR, "calibration_table.csv"))

  message(sprintf("  校准信息已保存（type=%s）", calib$type))
} else {
  # 加载已有模型 + 校准
  message("\n── 加载已有模型与校准表 ──────────────────────────")
  model <- catboost.load_model(file.path(LOAD_MODEL_PATH, "catboost_model.cbm"))
  fi_prev <- fread(file.path(LOAD_MODEL_PATH, "feature_importance.csv"))
  model_features <- fi_prev$feature
  num_features <- model_features[!model_features %in% c("dsp_id", "os_label", "hour_group", "pkg_name", "city_id", "brand")]
  cat_cols <- model_features[model_features %in% c("dsp_id", "os_label", "hour_group", "pkg_name", "city_id", "brand")]
  train_levels <- readRDS(file.path(LOAD_MODEL_PATH, "train_levels.rds"))
  cal_rows <- fread(file.path(LOAD_MODEL_PATH, "calibration_table.csv"))
  cal_type <- cal_rows[param == "calibrator", value]
  if (cal_type == "isotonic") {
    calib <- list(type = "isotonic",
                  table = cal_rows[grepl("^iso_", param), .(p_raw = as.numeric(sub("^iso_", "", param)), p_cal = as.numeric(value))][order(p_raw)])
  } else if (cal_type == "platt") {
    calib <- list(type = "platt", table = NULL,
                  params = c(cal_rows[param == "platt_a", as.numeric(value)], cal_rows[param == "platt_b", as.numeric(value)]))
  } else stop("未知校准类型")
  message(sprintf("  模型加载完成（features=%d, calibrator=%s）", length(model_features), calib$type))
}

# 训练模式下持久化 levels（供 SKIP_TRAIN 复用）
if (!SKIP_TRAIN) {
  saveRDS(train_levels, file.path(OUTPUT_DIR, "train_levels.rds"))
}

# ════════════════════════════════════════════════════════════
#  OOS 校准诊断（decile：观测 wr vs 校准模型 wr；SKIP_OOS=1 时跳过）
# ════════════════════════════════════════════════════════════
if (!SKIP_OOS) {
  message("\n── OOS 校准诊断 ─────────────────────────────────")
  # OOS 加载也走 SQL 内 hash 采样：大流量 dsp 全量一天可达 1.8 亿行，
  # 全量落地本地会把磁盘写满；诊断只需 10 万级样本
  oos_hash_k <- min(TARGET_DSP_SAMPLE_K, 100L)
  oos_dt <- load_day(OOS_DATE_STR, "dt_oos", dsp_filter_val = DSP_ID, add_extra_cols = TRUE,
                     hash_sample_k = if (oos_hash_k >= 1000) NULL else oos_hash_k)
  oos_total_n <- nrow(oos_dt)
  message(sprintf("  OOS 采样行数: %s（hash %d/1000）", comma(oos_total_n), oos_hash_k))
  set.seed(123)
  oos_dt <- oos_dt[sample(.N, min(.N, OOS_SAMPLE_N))]
  oos_dt <- oos_dt[, c("request_id", "dsp_id", "os_label", "pkg_name", "hour_group",
                       "fandian_ratio", "ssp_bid", "dsp_bid", "bidfloor_ratio",
                       "effective_revenue", "win", "label", "city_id", "brand"), with = FALSE]

  oos_dt <- feature_engineering(oos_dt, cat_cols)
  oos_dt <- group_rare_categories(oos_dt, cat_cols, min_freq = 100)
  oos_dt <- factorize_with_levels(oos_dt, cat_cols, train_levels)
  # 若模型含 brand/city_id 而 OOS 未拉取（此处仅当模型特征含它们时拉取）
  extra_needed <- setdiff(model_features, names(oos_dt))
  if (length(extra_needed) > 0) stop(sprintf("OOS 缺少模型特征列: %s", paste(extra_needed, collapse = ", ")))

  oos_dt[, p_cur := calibrated_predict(model, oos_dt, model_features, cat_cols, calib, batch_size = 200000L)]
  # rank 分箱（quantile+cut 在大量重复预测值下会因断点不唯一报错）
  oos_dt[, p_decile := ceiling(10 * frank(p_cur, ties.method = "first") / .N)]
  decile_dt <- oos_dt[, .(n = .N, wins = sum(label == 1),
                          wr_obs = mean(label == 1),
                          wr_model = mean(p_cur)), by = p_decile]
  decile_dt[, gap := wr_model - wr_obs]
  fwrite(decile_dt, file.path(OUTPUT_DIR, "oos_calibration_deciles.csv"))
  message("  校准十分位诊断:")
  print(decile_dt, row.names = FALSE)
  message(sprintf("  加权平均 |gap|: %.4f",
                  sum(decile_dt$n * abs(decile_dt$gap), na.rm = TRUE) / sum(decile_dt$n, na.rm = TRUE)))

  fwrite(data.table(
    param = c("OBJECTIVE", "PROFIT_FLOOR_REL", "PROFIT_SAFETY_FACTOR", "GRID_N",
              "train_n", "oos_total_n", "oos_sample_n", "calibrator"),
    value = c(OBJECTIVE, PROFIT_FLOOR_REL, PROFIT_SAFETY_FACTOR, GRID_N,
              ifelse(SKIP_TRAIN, NA_integer_, nrow(train_dt)), oos_total_n, nrow(oos_dt), calib$type)
  ), file.path(OUTPUT_DIR, "run_params.csv"))
} else {
  fwrite(data.table(
    param = c("OBJECTIVE", "PROFIT_FLOOR_REL", "PROFIT_SAFETY_FACTOR", "GRID_N",
              "train_n", "oos_total_n", "oos_sample_n", "calibrator"),
    value = c(OBJECTIVE, PROFIT_FLOOR_REL, PROFIT_SAFETY_FACTOR, GRID_N,
              NA_integer_, NA_integer_, NA_integer_, calib$type)
  ), file.path(OUTPUT_DIR, "run_params.csv"))
}

if (!is.null(sc)) spark_disconnect(sc)

# ════════════════════════════════════════════════════════════
#  M2：serving 骨架定价（trust region + 观测基线 + revenue_dual）
# ════════════════════════════════════════════════════════════
message("\n── 骨架定价 ──────────────────────────────────────")

keys <- fread(SKELETON_PATH, encoding = "UTF-8")
support <- fread(SUPPORT_PATH, encoding = "UTF-8")
for (col in c("dsp_id", "fandian_ratio", "dsp_lo", "dsp_hi", "dsp_med", "cur_ssp",
              "bf_med", "eff_rev_rep", "n_616", "ssp_q05_t", "ssp_q50_t", "ssp_q95_t")) {
  if (col %in% names(keys)) keys[, (col) := as.numeric(get(col))]
}
for (col in c("dsp_id", "fandian_ratio", "q05", "q25", "q50", "q75", "q95", "V", "wr_seg", "n_requests", "n_wins")) {
  if (col %in% names(support)) support[, (col) := as.numeric(get(col))]
}
support[, q05 := round(q05)]
support[, q50 := round(q50)]
support[, q95 := round(q95)]

keys <- merge(keys, support[, c(SEG, "q05", "q25", "q50", "q75", "q95", "V", "wr_seg",
                                "n_requests", "coverage_class", "support_source"), with = FALSE],
              by = SEG, all.x = TRUE)
keys[, V_k := ifelse(is.finite(V) & V > 0, V, eff_rev_rep)]
keys[, wr_seg := ifelse(is.finite(wr_seg) & wr_seg > 0, wr_seg, NA_real_)]
message(sprintf("  骨架 keys: %d", nrow(keys)))

# ── trust region（锚定 tier 级观测价格支撑）────────────────
# 关键：用 tier 自己的 ssp_bid 分位数（该 tier 实际观测过的价格带），
# 而非 segment 级分位数——segment 级对低 dsp 档 tier 过宽（可达 12× 当前价）。
# 改进（2026-09-02）：下界从 q05 提高到 q50——禁止相对历史中位数大幅降价
# （439 线上负效果根因：推荐价系统性低于 control 基线 16%）
keys[, p_lo := pmax(1, ssp_q50_t)]
keys[, p_hi := pmin(ssp_q95_t, V_k * PROFIT_SAFETY_FACTOR)]
# tier 级支撑缺失时回退 segment 级
keys[is.na(p_lo) | !is.finite(p_lo), p_lo := pmax(1, q50)]
keys[is.na(p_hi) | !is.finite(p_hi), p_hi := pmin(q95, V_k * PROFIT_SAFETY_FACTOR)]
keys[, p_lo := pmin(p_lo, p_hi)]
# 区间过窄：改为 cur_ssp ± 15%（仍 cap V×SF）
narrow <- !is.na(keys$cur_ssp) & (keys$p_hi - keys$p_lo) < 0.15 * keys$p_lo
keys[narrow == TRUE, p_lo := pmax(1, cur_ssp * 0.85)]
keys[narrow == TRUE, p_hi := pmin(cur_ssp * 1.15, V_k * PROFIT_SAFETY_FACTOR)]
# 支撑完全缺失的极端兜底：[0.1, 1]×eff_rev
keys[is.na(p_lo) | !is.finite(p_lo), p_lo := pmax(1, eff_rev_rep * 0.1)]
keys[is.na(p_hi) | !is.finite(p_hi), p_hi := eff_rev_rep * PROFIT_SAFETY_FACTOR]
keys[, p_lo := pmin(p_lo, p_hi)]

# ── 观测基线（coverage 局部带宽赢价率）─────────────────────
cov <- fread(COVERAGE_TRAIN_PATH, encoding = "UTF-8")
for (col in c("dsp_id", "fandian_ratio", "ssp_bid_round", "n_requests", "n_wins")) {
  cov[, (col) := as.numeric(get(col))]
}
cov[, ssp_bid_round := round(ssp_bid_round)]
cov <- cov[, .(n_requests = sum(n_requests, na.rm = TRUE),
               n_wins = sum(n_wins, na.rm = TRUE)),
           by = c(SEG, "ssp_bid_round")]

# cur 价 ±10% 邻域观测赢价率（MIN_LOCAL_N 不足则用 segment 级 wr_seg）
band <- merge(keys[, c(SEG, "cur_ssp"), with = FALSE], cov, by = SEG, all.x = TRUE, allow.cartesian = TRUE)
band[, in_band := abs(ssp_bid_round / cur_ssp - 1) <= LOCAL_BAND]
band <- band[in_band == TRUE, .(band_n = sum(n_requests, na.rm = TRUE),
                                band_w = sum(n_wins, na.rm = TRUE)),
             by = SEG]
keys <- merge(keys, band, by = SEG, all.x = TRUE)
keys[, wr_cur_obs := ifelse(!is.na(band_n) & band_n >= MIN_LOCAL_N, band_w / band_n, wr_seg)]
# 全局兜底（仍缺失时）
global_wr <- sum(cov$n_wins) / sum(cov$n_requests)
keys[is.na(wr_cur_obs), wr_cur_obs := global_wr]
keys[, baseline_profit := wr_cur_obs * (V_k - cur_ssp)]

message(sprintf("  基线利润（加权合计）: %.2f；负值 key 占比: %.1f%%",
                sum(keys$n_616 * keys$baseline_profit, na.rm = TRUE),
                100 * mean(keys$baseline_profit < 0, na.rm = TRUE)))

# ── 候选网格与模型预测 ─────────────────────────────────────
grid_list <- lapply(seq_len(nrow(keys)), function(i) {
  lo <- keys$p_lo[i]; hi <- keys$p_hi[i]
  vals <- if (lo >= hi) rep(hi, GRID_N) else seq(lo, hi, length.out = GRID_N)
  data.table(key_id = i, cand_ssp = vals)
})
grid_dt <- rbindlist(grid_list)

grid_dt <- merge(grid_dt, keys[, .(key_id = .I, dsp_id, os_label, pkg_name, hour_group,
                                   fandian_ratio, dsp_med, bf_med, cur_ssp,
                                   city_mode, brand_mode)],
                 by = "key_id", all.x = TRUE)
grid_dt[, log_dsp_bid := log1p(dsp_med)]
grid_dt[, log_ssp_bid := log1p(cand_ssp)]
grid_dt[, ssp_dsp_ratio := cand_ssp / pmax(dsp_med, 1)]
grid_dt[, log_dsp_x_fandian := log_dsp_bid * fandian_ratio]
grid_dt[, log_ssp_x_log_dsp := log_ssp_bid * log_dsp_bid]
grid_dt[, bidfloor_ratio := bf_med]
for (col in c("dsp_id", "os_label", "hour_group", "pkg_name")) {
  grid_dt[, (col) := as.character(get(col))]
  grid_dt[is.na(get(col)) | get(col) == "", (col) := "__NA__"]
}
if ("city_id" %in% model_features) {
  grid_dt[, city_id := ifelse(is.na(city_mode) | city_mode == "", "__RARE__", as.character(city_mode))]
}
if ("brand" %in% model_features) {
  grid_dt[, brand := ifelse(is.na(brand_mode) | brand_mode == "", "__RARE__", as.character(brand_mode))]
}
grid_dt <- factorize_with_levels(grid_dt, cat_cols, train_levels)

message(sprintf("  候选网格行数: %s", comma(nrow(grid_dt))))
grid_dt[, p_win := calibrated_predict(model, grid_dt, model_features, cat_cols, calib, batch_size = 200000L)]

# 当前价模型赢价率（供 M3 scale 校准）
cur_dt <- keys[, .(key_id = .I, dsp_id, os_label, pkg_name, hour_group,
                   fandian_ratio, dsp_med, bf_med, cur_ssp, city_mode, brand_mode)]
cur_dt[, log_dsp_bid := log1p(dsp_med)]
cur_dt[, log_ssp_bid := log1p(cur_ssp)]
cur_dt[, ssp_dsp_ratio := cur_ssp / pmax(dsp_med, 1)]
cur_dt[, log_dsp_x_fandian := log_dsp_bid * fandian_ratio]
cur_dt[, log_ssp_x_log_dsp := log_ssp_bid * log_dsp_bid]
cur_dt[, bidfloor_ratio := bf_med]
for (col in c("dsp_id", "os_label", "hour_group", "pkg_name")) {
  cur_dt[, (col) := as.character(get(col))]
  cur_dt[is.na(get(col)) | get(col) == "", (col) := "__NA__"]
}
if ("city_id" %in% model_features) {
  cur_dt[, city_id := ifelse(is.na(city_mode) | city_mode == "", "__RARE__", as.character(city_mode))]
}
if ("brand" %in% model_features) {
  cur_dt[, brand := ifelse(is.na(brand_mode) | brand_mode == "", "__RARE__", as.character(brand_mode))]
}
cur_dt <- factorize_with_levels(cur_dt, cat_cols, train_levels)
keys[, model_wr_cur := calibrated_predict(model, cur_dt, model_features, cat_cols, calib, batch_size = 200000L)]

# ── segment 漂移 scale（OOS 实测口径校正模型赢价率水平）────
# 与 M3 评估一致的校正：模型在未观测价位系统性低估/高估赢价率时，
# argmax 会系统性偏移（439 负效果根因之一）。用 OOS 日 coverage 的
# 实测赢价率 / 模型赢价率 得到每 segment 的乘法校正，截断 [0.5, 2.0]。
OOS_COV_PATH <- Sys.getenv("BS_OOS_COVERAGE_PATH",
                           file.path(OUTPUT_DIR, sprintf("coverage_oos_%s.csv", OOS_DATE_STR)))
if (file.exists(OOS_COV_PATH)) {
  oos_cov <- fread(OOS_COV_PATH, encoding = "UTF-8")
  for (col in c("dsp_id", "fandian_ratio", "ssp_bid_round", "n_requests", "n_wins")) {
    if (col %in% names(oos_cov)) oos_cov[, (col) := as.numeric(get(col))]
  }
  oos_cov <- oos_cov[!is.na(ssp_bid_round) & !is.na(n_requests) & !is.na(n_wins)]
  oos_cov[, ssp_bid_round := round(ssp_bid_round)]
  oos_cov <- oos_cov[, .(n_requests = sum(n_requests, na.rm = TRUE),
                         n_wins = sum(n_wins, na.rm = TRUE)),
                     by = c(SEG, "ssp_bid_round")]
  setkeyv(oos_cov, c(SEG, "ssp_bid_round"))
  near_sub <- keys[, c(SEG, "cur_ssp"), with = FALSE]
  near_sub[, ssp_near := round(cur_ssp)]
  near_join <- oos_cov[near_sub[, c(SEG, "ssp_near"), with = FALSE],
                       .(n = sum(n_requests), w = sum(n_wins)),
                       on = c(SEG, "ssp_bid_round" = "ssp_near"),
                       roll = "nearest", by = .EACHI]
  near_join[, wr_oos := ifelse(n >= 30, w / pmax(n, 1), NA_real_)]
  keys[, wr_oos_cur := near_join$wr_oos]
  keys[, scale_seg := ifelse(!is.na(wr_oos_cur) & !is.na(model_wr_cur) & model_wr_cur > 0,
                             pmin(pmax(wr_oos_cur / model_wr_cur, 0.5), 2.0), 1.0)]
  message(sprintf("  segment scale 中位数: %.3f（OOS 实测校正，覆盖 %d/%d keys）",
                  median(keys$scale_seg, na.rm = TRUE),
                  sum(!is.na(keys$wr_oos_cur)), nrow(keys)))
} else {
  keys[, scale_seg := 1.0]
  message(sprintf("  无 OOS coverage（%s），scale=1 未校正", OOS_COV_PATH))
}

# ── 矩阵构造（必须在 scale 计算之后）────────────────────────
N <- nrow(keys)
G <- GRID_N
# 应用 segment scale 校正后的赢价率矩阵（argmax 基于校正水平）
P_mat <- matrix(grid_dt$p_win * keys$scale_seg[grid_dt$key_id], nrow = N, byrow = TRUE)
SSP_mat <- matrix(grid_dt$cand_ssp, nrow = N, byrow = TRUE)
V_vec <- keys$V_k
W_vec <- keys$n_616

# ── 目标：revenue_dual λ 二分（请求加权聚合）───────────────
score_mat <- function(lambda) {
  P_mat * ((1 + lambda) * V_vec - lambda * SSP_mat)
}
metrics_at_lambda <- function(lambda) {
  s <- score_mat(lambda)
  idx <- max.col(s, ties.method = "first")
  win <- cbind(seq_len(N), idx)
  pw <- P_mat[win]; ssp <- SSP_mat[win]
  prof <- pw * (V_vec - ssp)
  rev <- pw * V_vec
  list(total_profit = sum(W_vec * prof, na.rm = TRUE),
       total_revenue = sum(W_vec * rev, na.rm = TRUE))
}

if (OBJECTIVE == "profit") {
  opt_lambda <- NA_real_
  s <- score_mat(0)
  best_idx <- max.col(s, ties.method = "first")
} else {
  baseline_profit_total <- sum(W_vec * keys$baseline_profit, na.rm = TRUE)
  profit_floor <- max(0, baseline_profit_total) * PROFIT_FLOOR_REL
  message(sprintf("  观测基线利润: %.2f, floor: %.2f", baseline_profit_total, profit_floor))

  fixed_lambda <- Sys.getenv("BS_FIXED_LAMBDA", "")
  if (nzchar(fixed_lambda)) {
    # OOS 实测 λ 前沿扫描模式：跳过二分，直接用指定 λ（供 λ-grid 选择）
    opt_lambda <- as.numeric(fixed_lambda)
    m_opt <- metrics_at_lambda(opt_lambda)
    message(sprintf("  使用固定 lambda = %.4f（BS_FIXED_LAMBDA）: profit=%.2f, revenue=%.2f",
                    opt_lambda, m_opt$total_profit, m_opt$total_revenue))
  } else {
    m_lo <- metrics_at_lambda(LAMBDA_LO)
    m_hi <- metrics_at_lambda(LAMBDA_HI)
    if (m_lo$total_profit >= profit_floor) {
      opt_lambda <- LAMBDA_LO
      message(sprintf("  lambda=%.2f 已满足 floor（profit %.2f ≥ %.2f）", LAMBDA_LO, m_lo$total_profit, profit_floor))
    } else if (m_hi$total_profit < profit_floor) {
      opt_lambda <- LAMBDA_HI
      warning(sprintf("  即使 lambda=%.1f 利润（%.2f）仍低于 floor（%.2f），使用 lambda_max",
                      LAMBDA_HI, m_hi$total_profit, profit_floor))
    } else {
      lo <- LAMBDA_LO; hi <- LAMBDA_HI
      for (iter in 1:30) {
        mid <- (lo + hi) / 2
        m_mid <- metrics_at_lambda(mid)
        if (m_mid$total_profit >= profit_floor) hi <- mid else lo <- mid
      }
      opt_lambda <- (lo + hi) / 2
      m_opt <- metrics_at_lambda(opt_lambda)
      message(sprintf("  对偶 lambda = %.4f, profit=%.2f, revenue=%.2f",
                      opt_lambda, m_opt$total_profit, m_opt$total_revenue))
    }
  }

  s <- score_mat(opt_lambda)
  best_idx <- max.col(s, ties.method = "first")
  # 平局规则：得分差 ≤0.1% 的格点中选利润最高（最低价）
  best_score <- s[cbind(seq_len(N), best_idx)]
  profit_mat <- P_mat * (V_vec - SSP_mat)
  mask <- s >= (best_score * (1 - 1e-3))
  profit_masked <- profit_mat
  profit_masked[!mask] <- -Inf
  best_idx <- max.col(profit_masked, ties.method = "first")
}

win <- cbind(seq_len(N), best_idx)
keys[, rec_ssp := SSP_mat[win]]
keys[, rec_wr_model := P_mat[win]]
keys[, rec_profit_model := P_mat[win] * (V_vec - SSP_mat[win])]
keys[, rec_revenue_model := P_mat[win] * V_vec]
keys[, shading_factor := rec_ssp / pmax(dsp_med, 1)]
keys[, reliability := ifelse(support_source == "seg", "reliable", "cautious")]

m_final <- metrics_at_lambda(ifelse(is.na(opt_lambda), 0, opt_lambda))
message(sprintf("  最终（λ=%s）: 加权利润 %.2f, 加权收入 %.2f",
                ifelse(is.na(opt_lambda), "NA(profit)", opt_lambda),
                m_final$total_profit, m_final$total_revenue))
message(sprintf("  提价 %d / 降价 %d / 持平 %d keys",
                sum(keys$rec_ssp > keys$cur_ssp * 1.001),
                sum(keys$rec_ssp < keys$cur_ssp * 0.999),
                sum(abs(keys$rec_ssp / keys$cur_ssp - 1) <= 0.001)))

out <- keys[, .(dsp_id, os_label, pkg_name, hour_group, fandian_ratio,
                dsp_lo, dsp_hi, dsp_med, n_616, cur_ssp,
                V_k, wr_cur_obs, model_wr_cur, baseline_profit,
                p_lo, p_hi, rec_ssp, rec_wr_model,
                rec_profit_model, rec_revenue_model, shading_factor,
                reliability, support_source, eff_rev_rep)]
out[, rec_ssp := round(rec_ssp, 1)]
fwrite(out, file.path(OUTPUT_DIR, "lookup_table_v6_bid_shading_raw.csv"))

message(sprintf("\n  原始定价表已写入: %s（%d keys）",
                file.path(OUTPUT_DIR, "lookup_table_v6_bid_shading_raw.csv"), nrow(out)))
message("✅ bid shading 训练与定价完成")
