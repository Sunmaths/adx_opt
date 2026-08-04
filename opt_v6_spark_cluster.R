# ============================================================
#  ADX ssp_bid 优化  v6 — Spark Cluster 生产版（sparklyr）
#
#  仅支持 Hive 两表（resp + imp）模式，这是生产实际的数据入口。
#  Spark 负责读数、cell 聚合和 OOS 验证；R 只负责曲线拟合与稳定化。
#
#  训练日期范围：[train_start] 到 [train_end]（闭区间）
#  OOS 验证日期：[oos_date]（作为独立参数传入，通常是第三天）
#
#  Hive 配置已内置默认值（可通过环境变量覆盖）：
#    ADX_HIVE_RESP_TABLE    = ods_tmp.adx_media_resp_hi
#    ADX_HIVE_IMP_TABLE     = ods.adx_imp_hi
#    ADX_HIVE_REAL_DSP_ID   = 136
#    ADX_HIVE_PARTITION_COL = data_date
#
#  用法：
#    Rscript opt_v6_spark_cluster.R [master] [output_dir] [train_start] [train_end] [oos_date] [stability_threshold] [baseline_cap]
#
#  示例：训练 20250620-20250621，OOS 验证 20250622
#    Rscript opt_v6_spark_cluster.R yarn output_all/optimization_v6_spark_cluster 20250620 20250621 20250622 0.35 0.75
# ============================================================

library(sparklyr)
library(dplyr)
library(dbplyr)
library(scales)
library(data.table)

options(sparklyr.simple.errors = TRUE)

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

# sparklyr 没有 sdf_unpersist，封装一个
sdf_unpersist <- function(x) {
  try(sdf_persist(x, storage.level = "NONE"), silent = TRUE)
}

# ── 命令行参数 ─────────────────────────────────────────────
args <- commandArgs(trailingOnly = TRUE)
SPARK_MASTER <- if (length(args) >= 1) args[1] else "yarn"
OUTPUT_DIR   <- if (length(args) >= 2) args[2] else "output_all/optimization_v6_spark_cluster"
START_DATE   <- if (length(args) >= 3) args[3] else stop("必须提供 train_start（yyyyMMdd）")
END_DATE     <- if (length(args) >= 4) args[4] else stop("必须提供 train_end（yyyyMMdd）")
OOS_DATE     <- if (length(args) >= 5) args[5] else stop("必须提供 oos_date（yyyyMMdd）")
if (length(args) >= 6) STABILITY_THRESHOLD <- as.numeric(args[6])
if (length(args) >= 7) BASELINE_DEV_CAP    <- as.numeric(args[7])

if (!grepl("^hdfs://", OUTPUT_DIR)) {
  dir.create(OUTPUT_DIR, showWarnings = FALSE, recursive = TRUE)
}

# ── 日期处理 ───────────────────────────────────────────────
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

message(sprintf("训练日期：%s", paste(TRAIN_DATE_STR, collapse = ", ")))
message(sprintf("OOS 日期：%s", OOS_DATE_STR))

# ── Hive 配置（已内置默认值，可通过同名环境变量覆盖）─────────
HIVE_RESP_TABLE    <- Sys.getenv("ADX_HIVE_RESP_TABLE",    "ods_tmp.adx_media_resp_hi")
HIVE_IMP_TABLE     <- Sys.getenv("ADX_HIVE_IMP_TABLE",     "ods.adx_imp_hi")
HIVE_PARTITION_COL <- Sys.getenv("ADX_HIVE_PARTITION_COL", "data_date")
HIVE_REAL_DSP_ID   <- Sys.getenv("ADX_HIVE_REAL_DSP_ID",   "136")

# ── 超参数 ─────────────────────────────────────────────────
N_DSP_BINS    <- 10L   # dsp_bid 分层数（集群全量数据可支持更细粒度）
N_SSP_BINS    <- 10L   # ssp_bid 在每个 dsp_tier 内分层数
MIN_N_CELL    <- 50L   # 每个 cell 最小样本量
MIN_SEG_N     <- 1000L # 每个 segment 最小样本量
FINE_GRID_N   <- 50L   # isotonic 曲线插值网格数
BETA_K        <- 50    # Beta shrinkage 强度

STABILITY_THRESHOLD <- 0.35
BASELINE_DEV_CAP    <- 0.75

SEG <- c("dsp_id", "os_label", "pkg_name", "hour_group", "fandian_ratio")

# base_segments 将在最后一个训练日的 cells 聚合后产出
# （不再依赖外部 V5 基准表，以便 SEG 能带上 fandian_ratio）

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
  conf$spark.driver.memory <- "8g"
  conf$spark.driver.maxResultSize <- "2g"
  conf$spark.executor.memory   <- "8g"
  conf$spark.executor.cores    <- 4L
  conf$spark.executor.instances <- 20L
}

conf$spark.sql.catalogImplementation <- "hive"
message("  Hive catalog enabled")

conf$spark.serializer <- "org.apache.spark.serializer.KryoSerializer"
conf$spark.kryo.registrationRequired <- "false"
conf$spark.sql.adaptive.enabled <- "true"
conf$spark.sql.adaptive.coalescePartitions.enabled <- "true"
conf$spark.sql.shuffle.partitions <- "200"
conf$spark.sql.files.maxPartitionBytes <- "134217728"
conf$spark.sql.files.openCostInBytes <- "4194304"

sc <- spark_connect(master = conf$spark.master, config = conf)

# ── 从 Hive 两表（resp + imp）读取并构造 label ───────────────
load_day <- function(date_val, name) {
  message(sprintf("  Reading %s from Hive tables %s x %s partition %s = %s ...",
                  name, HIVE_RESP_TABLE, HIVE_IMP_TABLE, HIVE_PARTITION_COL, date_val))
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
      AND r.logtype IS NOT NULL
  ", HIVE_RESP_TABLE, HIVE_IMP_TABLE, HIVE_PARTITION_COL, date_val,
     HIVE_PARTITION_COL, date_val, HIVE_REAL_DSP_ID)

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
    select(request_id, dsp_id, os_label, pkg_name, hour_group,
           ssp_bid, dsp_bid, fandian_ratio, win, effective_revenue)

  clean_name <- paste0(name, "_clean")
  sdf_register(sdf, clean_name)
  message(sprintf("  %s records: %s", name, comma(sdf_nrow(sdf))))
  sdf
}

# ── Spark 分桶聚合（cells）──────────────────────────────────
aggregate_cells_spark <- function(view_name) {
  seg_cols <- paste(SEG, collapse = ", ")
  query <- sprintf("
    WITH filtered AS (
      SELECT *
      FROM %s
      WHERE ssp_bid IS NOT NULL AND ssp_bid > 0
        AND dsp_bid IS NOT NULL AND dsp_bid > 0
        AND fandian_ratio IS NOT NULL
    ),
    binned1 AS (
      SELECT *,
        ntile(%d) OVER (PARTITION BY %s ORDER BY dsp_bid) AS dsp_bin
      FROM filtered
    ),
    binned2 AS (
      SELECT *,
        ntile(%d) OVER (PARTITION BY %s ORDER BY ssp_bid) AS ssp_bin
      FROM binned1
    )
    SELECT %s, dsp_bin, ssp_bin,
           COUNT(*) AS cell_n,
           SUM(CAST(win AS INT)) AS wins,
           AVG(ssp_bid) AS ssp_mid,
           AVG(CASE WHEN win THEN effective_revenue END) AS eff_rev,
           MIN(dsp_bid) AS dsp_lo,
           MAX(dsp_bid) AS dsp_hi
    FROM binned2
    GROUP BY %s, dsp_bin, ssp_bin
    HAVING COUNT(*) >= %d AND eff_rev IS NOT NULL
  ",
    view_name,
    N_DSP_BINS, seg_cols,
    N_SSP_BINS, paste(c(SEG, "dsp_bin"), collapse = ", "),
    seg_cols, seg_cols, MIN_N_CELL
  )
  sdf_sql(sc, query)
}

# ════════════════════════════════════════════════════════════
#  数据读取：先读最后一个训练日作为 base，再读其余训练日并过滤
# ════════════════════════════════════════════════════════════
base_date   <- tail(train_dates, 1)
base_date_s <- format_yyyymmdd(base_date)

message(sprintf("\n── 读取并聚合 base 训练数据 %s ──────────────────────", base_date_s))
sdf_base <- load_day(base_date_s, "dt_base")
cells_base <- aggregate_cells_spark("dt_base_clean") |>
  collect() |>
  as.data.table()
setnames(cells_base, "cell_n", "n")
sdf_unpersist(sdf_base)
base_segments <- unique(cells_base[, ..SEG])
message(sprintf("  %s full cells: %d, segments: %d", base_date_s, nrow(cells_base), nrow(base_segments)))
if (nrow(cells_base) == 0) {
  stop(sprintf("训练日 %s 没有有效 cells，请检查 Hive 分区、ADX_HIVE_REAL_DSP_ID、表名和字段", base_date_s))
}

train_cells_list <- list()
train_cells_list[[base_date_s]] <- cells_base

for (d_s in head(TRAIN_DATE_STR, -1)) {
  message(sprintf("\n── 读取并聚合训练数据 %s ──────────────────────", d_s))
  view_name <- paste0("dt_", d_s)
  sdf_d <- load_day(d_s, view_name)
  cells_d <- aggregate_cells_spark(paste0(view_name, "_clean")) |>
    collect() |>
    as.data.table()
  setnames(cells_d, "cell_n", "n")
  cells_d <- cells_d[base_segments, on = SEG, nomatch = NULL]
  sdf_unpersist(sdf_d)
  train_cells_list[[d_s]] <- cells_d
  message(sprintf("  %s full cells: %d", d_s, nrow(cells_d)))
}

# OOS 验证数据
message("\n── 读取 OOS 验证数据 ────────────────────────────")
sdf_oos <- load_day(OOS_DATE_STR, "dt_oos")

# DEBUG: 检查某个 segment-tier 的行数是否与 R 版一致
debug_cnt <- tbl(sc, "dt_oos_clean") |>
  filter(dsp_id == 612, os_label == "Android", pkg_name == "cn.daje.remoter",
         hour_group == "上午(7-12)", dsp_bid >= 2661, dsp_bid <= 49492) |>
  sdf_nrow()
message(sprintf("  DEBUG cn.daje.remoter tier5 count: %s", comma(debug_cnt)))

# OOS 的 elastic filter 在 Step 4 通过 rec_sdf inner_join 实现

# ════════════════════════════════════════════════════════════
#  R 侧曲线拟合工具函数
# ════════════════════════════════════════════════════════════

beta_shrink <- function(wins, n, p0, k = BETA_K) {
  (wins + p0 * k) / (n + k)
}

fit_isotonic_curve <- function(ssp_pts, wr_pts, grid = FINE_GRID_N) {
  ord <- order(ssp_pts)
  x <- ssp_pts[ord]; y <- wr_pts[ord]
  iso <- isoreg(x, y)
  lo <- x[1]; hi <- x[length(x)]
  if (lo >= hi) return(data.table(ssp = x, win_rate = pmin(pmax(y, 0), 1)))
  grid_x <- seq(lo, hi, length.out = grid)
  grid_y <- approx(x, iso$yf, xout = grid_x, method = "constant", f = 0, rule = 2)$y
  data.table(ssp = grid_x, win_rate = pmin(pmax(grid_y, 0), 1))
}

argmax_profit <- function(curve, eff_rev) {
  p <- curve$win_rate * (eff_rev - curve$ssp)
  i <- which.max(p)
  list(opt_ssp = curve$ssp[i], opt_wr = curve$win_rate[i], opt_profit = p[i])
}

enforce_monotone <- function(d, tier_col = "dsp_bin", price_col = "opt_ssp") {
  if (nrow(d) == 0) return(d)
  setDT(d)
  setorderv(d, tier_col)
  d[, (price_col) := cummax(get(price_col))]
  d[]
}

fit_daily_opts <- function(cells_day, seg_keys) {
  if (is.null(cells_day) || nrow(cells_day) == 0) return(NULL)
  setDT(cells_day)

  opts_list <- list()
  for (i in seq_len(nrow(seg_keys))) {
    seg_i <- as.data.table(seg_keys[i, , drop = FALSE])
    cc_seg <- cells_day[seg_i, on = SEG, nomatch = NULL]
    if (nrow(cc_seg) == 0) next
    p0 <- cc_seg[, sum(wins) / sum(n)]
    cc_seg[, win_rate := beta_shrink(wins, n, p0)]

    for (tb in sort(unique(cc_seg$dsp_bin))) {
      cc <- cc_seg[dsp_bin == tb][order(ssp_mid)]
      if (nrow(cc) < 3) next
      eff_rev <- mean(cc$eff_rev, na.rm = TRUE)
      if (is.na(eff_rev)) next
      curve_i <- fit_isotonic_curve(cc$ssp_mid, cc$win_rate)
      opt <- argmax_profit(curve_i, eff_rev)
      opts_list[[length(opts_list) + 1]] <- data.table(
        dsp_id = seg_i$dsp_id, os_label = seg_i$os_label,
        pkg_name = seg_i$pkg_name, hour_group = seg_i$hour_group,
        fandian_ratio = seg_i$fandian_ratio,
        dsp_bin = tb, opt_ssp_day = opt$opt_ssp
      )
    }
  }
  if (length(opts_list) == 0) return(NULL)
  rbindlist(opts_list)
}

compute_base_recommendations <- function(train_cells) {
  setDT(train_cells)
  train_cells <- train_cells[order(dsp_id, os_label, pkg_name, hour_group, fandian_ratio, dsp_bin, ssp_mid)]

  seg_prior <- train_cells[, .(seg_n = sum(n), seg_wins = sum(wins)), by = SEG]
  seg_prior[, p0 := seg_wins / seg_n]
  train_cells <- merge(train_cells, seg_prior[, c(SEG, "p0"), with = FALSE], by = SEG)
  train_cells[, win_rate := beta_shrink(wins, n, p0)]

  seg_list <- split(train_cells, by = SEG)
  policy_list <- list()

  for (seg_name in names(seg_list)) {
    seg_dt <- seg_list[[seg_name]]
    if (nrow(seg_dt) == 0) next

    tier_opt <- list()
    for (tb in sort(unique(seg_dt$dsp_bin))) {
      cc <- seg_dt[dsp_bin == tb][order(ssp_mid)]
      if (nrow(cc) < 3) next
      eff_rev <- mean(cc$eff_rev, na.rm = TRUE)
      curve_i <- fit_isotonic_curve(cc$ssp_mid, cc$win_rate)
      opt <- argmax_profit(curve_i, eff_rev)
      cur_ssp_mid <- as.numeric(median(rep(cc$ssp_mid, times = pmax(cc$n, 1L))))
      tier_opt[[as.character(tb)]] <- data.table(
        dsp_bin = tb, eff_rev = eff_rev,
        opt_ssp = opt$opt_ssp, opt_wr = opt$opt_wr,
        train_n = sum(cc$n),
        dsp_lo = min(cc$dsp_lo, na.rm = TRUE),
        dsp_hi = max(cc$dsp_hi, na.rm = TRUE),
        cur_ssp_mid = cur_ssp_mid
      )
    }
    if (length(tier_opt) == 0) next

    policy <- rbindlist(tier_opt)
    policy <- enforce_monotone(policy, "dsp_bin", "opt_ssp")
    policy[, c(SEG) := seg_dt[1, ..SEG]]
    policy_list[[length(policy_list) + 1]] <- policy
  }

  rec <- rbindlist(policy_list, fill = TRUE)
  rec[, wr_at_opt := opt_wr]
  rec
}

# ════════════════════════════════════════════════════════════
#  Step 3  R 中拟合基准 + 跨天稳定化
# ════════════════════════════════════════════════════════════
message("\n── Step 3: R 中拟合 + V6 稳定化 ──────────────────")

base_rec <- compute_base_recommendations(cells_base)
setnames(base_rec, "opt_ssp", "opt_ssp_v5")
setDT(base_rec)
message(sprintf("  %s 基准推荐条目: %d", base_date_s, nrow(base_rec)))

# 每个训练日的最优价
daily_opts_list <- lapply(names(train_cells_list), function(d_s) {
  opts <- fit_daily_opts(train_cells_list[[d_s]], base_segments)
  if (!is.null(opts)) opts[, train_date := d_s]
  opts
})
daily_opts <- rbindlist(Filter(Negate(is.null), daily_opts_list), use.names = TRUE, fill = TRUE)
message(sprintf("  共拟合 %d 个训练日的每日最优价", length(unique(daily_opts$train_date))))

# 跨天稳定性收缩：多天时用 max deviation from mean，两天时等价于原 V6 逻辑
apply_stability <- function(pol, daily_opts, threshold) {
  pol[, opt_ssp := opt_ssp_v5]
  pol[, v6_shrink_weight := 0.0]
  pol[, v6_stability_flag := "stable"]
  if (nrow(daily_opts) == 0) return(pol)

  opts_summary <- daily_opts[!is.na(opt_ssp_day), .(
    cons_ssp = mean(opt_ssp_day),
    rel_diff = 2 * max(abs(opt_ssp_day - mean(opt_ssp_day))) / pmax(mean(opt_ssp_day), 1),
    n_days = .N
  ), by = c(SEG, "dsp_bin")][n_days >= 2]

  if (nrow(opts_summary) == 0) return(pol)

  pol[opts_summary, on = c(SEG, "dsp_bin"), `:=`(
    cons_ssp = i.cons_ssp,
    rel_diff = i.rel_diff
  )]

  pol[rel_diff > threshold * 2, `:=`(
    v6_shrink_weight = 1.0,
    v6_stability_flag = "unstable",
    opt_ssp = cons_ssp
  )]

  pol[rel_diff > threshold & rel_diff <= threshold * 2, `:=`(
    v6_shrink_weight = (rel_diff - threshold) / threshold,
    v6_stability_flag = "moderate",
    opt_ssp = (1 - v6_shrink_weight) * opt_ssp_v5 + v6_shrink_weight * cons_ssp
  )]

  pol[, `:=`(cons_ssp = NULL, rel_diff = NULL)]
  pol
}

pol <- apply_stability(base_rec, daily_opts, STABILITY_THRESHOLD)

# 基线偏离 cap
pol[, v6_baseline_capped := FALSE]
pol[!is.na(cur_ssp_mid) & cur_ssp_mid > 0, capped := pmin(pmax(opt_ssp,
    cur_ssp_mid * (1 - BASELINE_DEV_CAP)), cur_ssp_mid * (1 + BASELINE_DEV_CAP))]
pol[, v6_baseline_capped := !is.na(capped) & abs(capped - opt_ssp) > 1e-6]
pol[!is.na(capped), opt_ssp := capped]
pol[, capped := NULL]

# 跨 tier 单调约束
pol[, opt_ssp_orig := opt_ssp]
pol <- pol[order(dsp_bin)]
pol[, opt_ssp := cummax(opt_ssp_orig), by = SEG]
pol[, opt_ssp_orig := NULL]

stab_diag <- pol[, .(
  n = .N,
  pct_stable   = mean(v6_stability_flag == "stable"),
  pct_moderate = mean(v6_stability_flag == "moderate"),
  pct_unstable = mean(v6_stability_flag == "unstable"),
  pct_capped   = mean(v6_baseline_capped)
)]
print(stab_diag)

message(sprintf("  V6 最终推荐条目: %d", nrow(pol)))

# ════════════════════════════════════════════════════════════
#  Step 4  Spark 中做 OOS 反事实验证
# ════════════════════════════════════════════════════════════
message("\n── Step 4: Spark 中做 OOS 验证 ───────────────────")

rec_sdf <- sdf_copy_to(sc, as.data.frame(pol[, .(dsp_id, os_label, pkg_name, hour_group, fandian_ratio,
                                                   dsp_bin, opt_ssp, dsp_lo, dsp_hi)]),
                       name = "v6_recommendations", overwrite = TRUE)

LOCAL_BAND  <- 0.10
MIN_LOCAL_N <- 30L

# 用 broadcast + range join 把 OOS 匹配到推荐 tier，避免 sort-merge OOM
oos_query <- "
  SELECT /*+ BROADCAST(r) */ a.*, r.dsp_bin, r.opt_ssp,
         CASE WHEN a.win THEN a.effective_revenue - a.ssp_bid ELSE 0 END AS cur_profit,
         ABS(a.ssp_bid - r.opt_ssp) AS ssp_dist,
         ABS(a.ssp_bid - r.opt_ssp) / GREATEST(r.opt_ssp, 1) AS rel_dist
  FROM dt_oos_clean a
  INNER JOIN v6_recommendations r
    ON a.dsp_id = r.dsp_id AND a.os_label = r.os_label
   AND a.pkg_name = r.pkg_name AND a.hour_group = r.hour_group
   AND a.fandian_ratio = r.fandian_ratio
   AND a.dsp_bid >= r.dsp_lo AND a.dsp_bid <= r.dsp_hi
"
oos_eval <- sdf_sql(sc, oos_query)

local_stats_band <- oos_eval |>
  filter(rel_dist <= LOCAL_BAND) |>
  group_by(across(all_of(c(SEG, "dsp_bin")))) |>
  summarise(
    local_n       = n(),
    local_ssp_mid = mean(ssp_bid),
    local_wr      = mean(as.double(win)),
    eff_rev       = mean(effective_revenue),
    .groups       = "drop"
  ) |>
  ungroup()

local_stats_nearest <- oos_eval |>
  group_by(across(all_of(c(SEG, "dsp_bin")))) |>
  mutate(rn = row_number(ssp_dist)) |>
  ungroup() |>
  filter(rn <= MIN_LOCAL_N) |>
  group_by(across(all_of(c(SEG, "dsp_bin")))) |>
  summarise(
    local_n       = n(),
    local_ssp_mid = mean(ssp_bid),
    local_wr      = mean(as.double(win)),
    eff_rev       = mean(effective_revenue),
    .groups       = "drop"
  ) |>
  ungroup()

# 在 R 中合并 band / nearest，与 validate_v5_effect.R 逻辑一致
band_local  <- as.data.table(collect(local_stats_band))
nearest_local <- as.data.table(collect(local_stats_nearest))

local_stats_dt <- band_local[local_n >= MIN_LOCAL_N]
missing_keys <- fsetdiff(nearest_local[, c(SEG, "dsp_bin"), with = FALSE],
                         local_stats_dt[, c(SEG, "dsp_bin"), with = FALSE])
if (nrow(missing_keys) > 0) {
  local_stats_dt <- rbindlist(list(local_stats_dt, nearest_local[missing_keys, on = c(SEG, "dsp_bin")]),
                              use.names = TRUE, fill = TRUE)
}

local_stats <- sdf_copy_to(sc, local_stats_dt, name = "local_stats_final", overwrite = TRUE)

# 用局部赢价率（band / nearest）计算反事实利润，与 R 版保持一致
oos_eval_local <- oos_eval |>
  inner_join(
    local_stats |> select(all_of(c(SEG, "dsp_bin")), local_wr),
    by = c(SEG, "dsp_bin")
  ) |>
  mutate(
    proxy_opt_profit = local_wr * (effective_revenue - opt_ssp),
    uplift_i         = proxy_opt_profit - cur_profit
  )

oos_summary <- oos_eval_local |>
  group_by(across(all_of(c(SEG, "dsp_bin")))) |>
  summarise(
    n_oos          = n(),
    cur_profit_req = mean(cur_profit),
    opt_profit_req = mean(proxy_opt_profit),
    uplift_req     = mean(uplift_i),
    se_uplift      = sd(uplift_i) / sqrt(n()),
    cur_wr         = mean(as.double(win)),
    cur_ssp_mid    = mean(if_else(win, ssp_bid, NA_real_)),
    dsp_lo         = min(dsp_bid),
    dsp_hi         = max(dsp_bid),
    .groups        = "drop"
  ) |>
  ungroup() |>
  filter(n_oos >= 100)

lookup_sdf <- oos_summary |>
  inner_join(local_stats, by = c(SEG, "dsp_bin")) |>
  inner_join(
    rec_sdf |>
      select(all_of(c(SEG, "dsp_bin")), opt_ssp,
             rec_dsp_lo = dsp_lo, rec_dsp_hi = dsp_hi),
    by = c(SEG, "dsp_bin")
  ) |>
  mutate(
    z_val        = if_else(se_uplift > 0, uplift_req / se_uplift, 0),
    uplift_total = uplift_req * n_oos
  ) |>
  sdf_persist()

message(sprintf("  OOS 有效条目: %d", sdf_nrow(lookup_sdf)))

# ════════════════════════════════════════════════════════════
#  Step 5  输出 CSV
# ════════════════════════════════════════════════════════════
message("\n── Step 5: 输出 ──────────────────────────────────")

recommend_sdf <- lookup_sdf |>
  transmute(
    dsp_id,
    os_label,
    pkg_name,
    hour_group,
    fandian_ratio,
    dsp_tier          = dsp_bin,
    dsp_bid_范围      = paste0("[", as.integer(round(rec_dsp_lo)), ", ", as.integer(round(rec_dsp_hi)), "]"),
    当前ssp_bid       = round(cur_ssp_mid, 1),
    最优ssp_bid       = round(opt_ssp, 1),
    n_train           = NA_integer_,
    n_holdout         = n_oos,
    局部ssp_mid       = round(local_ssp_mid, 1),
    局部样本量        = local_n,
    局部eff_rev       = round(eff_rev, 1),
    当前赢价率        = round(cur_wr, 4),
    最优期望赢价率    = round(local_wr, 4),
    当前实现利润_req  = round(cur_profit_req, 2),
    最优实现利润_req  = round(opt_profit_req, 2),
    holdout提升_req   = round(uplift_req, 2),
    holdout提升_总量  = round(uplift_total, 0),
    提升se            = round(se_uplift, 2),
    提升z值           = round(z_val, 2)
  )

lookup_local <- recommend_sdf |>
  collect() |>
  mutate(
    当前赢价率     = scales::percent(当前赢价率, accuracy = 0.1),
    最优期望赢价率 = scales::percent(最优期望赢价率, accuracy = 0.1),
    可靠性等级 = case_when(
      提升z值 >= 2 ~ "可靠",
      提升z值 >= 1 ~ "谨慎",
      TRUE         ~ "不可信"
    )
  ) |>
  arrange(desc(holdout提升_总量))

# 加入 V6 稳定性列
pol_df <- pol |> as.data.frame()
lookup_local <- lookup_local |>
  left_join(pol_df |> select(dsp_id, os_label, pkg_name, hour_group, fandian_ratio, dsp_bin,
                             v6_stability_flag, v6_shrink_weight, v6_baseline_capped),
            by = c("dsp_id", "os_label", "pkg_name", "hour_group", "fandian_ratio", "dsp_tier" = "dsp_bin"))

message("  推荐查找表 Top 30：")
print(head(lookup_local, 30))

fwrite(lookup_local, file.path(OUTPUT_DIR, "lookup_table_v6_spark_cluster.csv"))
message(sprintf("  本地 CSV 已写入 → %s", file.path(OUTPUT_DIR, "lookup_table_v6_spark_cluster.csv")))

# 可选：写入 HDFS Parquet（集群模式取消注释）
# spark_write_parquet(
#   recommend_sdf,
#   path = "hdfs:///data/adx/opt/lookup_table_v6/",
#   mode = "overwrite"
# )
# message("  全量查找表已写入 HDFS Parquet: hdfs:///data/adx/opt/lookup_table_v6/")

oos_total   <- lookup_local |> summarise(total = sum(holdout提升_总量, na.rm = TRUE)) |> pull(total)
oos_pct_pos <- lookup_local |> summarise(p = mean(holdout提升_总量 > 0, na.rm = TRUE)) |> pull(p)
message(sprintf("\n  OOS 总 uplift: %s", comma(round(oos_total))))
message(sprintf("  正 uplift 条目比例: %.1f%%", oos_pct_pos * 100))

try(sdf_unpersist(lookup_sdf), silent = TRUE)
spark_disconnect(sc)
message("\n✅ v6 Spark 分析完毕")
