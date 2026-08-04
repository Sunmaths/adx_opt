# ============================================================
#  ADX ssp_bid 优化  v6 Scheme 2 — 中期改进版（sparklyr）
#
#  目标：通过多天合并 + 层级收缩（hierarchical shrinkage）
#        系统性降低 -1 fallback，同时控制稳定性与利润风险。
#  改动：
#    - 默认只跑 dsp_id=616（可覆盖）
#    - 训练期 cells 跨天合并，作为基准
#    - dsp_bid tier 增至 20，cell 门槛降至 20
#    - 在 V6 稳定化后，对样本少 / unstable 的 segment-tier
#      向粗粒度父级（drop fandian/hour/pkg/os）收缩
#    - 输出 shrunk_from_parent 标志，供生产表做保守 cap
#
#  用法：
#    Rscript opt_v6_spark_cluster_scheme2.R [master] [output_dir] [train_start] [train_end] [oos_date] [stability_threshold] [baseline_cap] [dsp_id]
#
#  示例：
#    Rscript opt_v6_spark_cluster_scheme2.R yarn output_all/optimization_v6_scheme2_616 20260713 20260715 20260716 0.35 0.75 616
# ============================================================

library(sparklyr)
library(dplyr)
library(dbplyr)
library(scales)
library(data.table)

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
OUTPUT_DIR   <- if (length(args) >= 2) args[2] else "output_all/optimization_v6_scheme2_616"
START_DATE   <- if (length(args) >= 3) args[3] else stop("必须提供 train_start（yyyyMMdd）")
END_DATE     <- if (length(args) >= 4) args[4] else stop("必须提供 train_end（yyyyMMdd）")
OOS_DATE     <- if (length(args) >= 5) args[5] else stop("必须提供 oos_date（yyyyMMdd）")
if (length(args) >= 6) STABILITY_THRESHOLD <- as.numeric(args[6])
if (length(args) >= 7) BASELINE_DEV_CAP    <- as.numeric(args[7])
DSP_ID       <- if (length(args) >= 8) as.integer(args[8]) else 616L

if (!grepl("^hdfs://", OUTPUT_DIR)) {
  dir.create(OUTPUT_DIR, showWarnings = FALSE, recursive = TRUE)
}

message(sprintf("Scheme 2 目标 dsp_id: %s", DSP_ID))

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

# ── Hive 配置 ──────────────────────────────────────────────
HIVE_RESP_TABLE    <- Sys.getenv("ADX_HIVE_RESP_TABLE",    "ods_tmp.adx_media_resp_hi")
HIVE_IMP_TABLE     <- Sys.getenv("ADX_HIVE_IMP_TABLE",     "ods.adx_imp_hi")
HIVE_PARTITION_COL <- Sys.getenv("ADX_HIVE_PARTITION_COL", "data_date")
HIVE_REAL_DSP_ID   <- Sys.getenv("ADX_HIVE_REAL_DSP_ID",   "136")

# ── 超参数（Scheme 2 调整点）────────────────────────────────
N_DSP_BINS    <- 20L
N_SSP_BINS    <- 10L
MIN_N_CELL    <- 20L
FINE_GRID_N   <- 50L
BETA_K        <- 50

STABILITY_THRESHOLD <- 0.35
BASELINE_DEV_CAP    <- 0.75
HIERARCHY_SHRINK_N  <- 500L   # segment-tier 合并样本低于此则尝试父级收缩

SEG_FULL <- c("dsp_id", "os_label", "pkg_name", "hour_group", "fandian_ratio")
SEG_LEVELS <- list(
  full    = SEG_FULL,
  no_fd   = c("dsp_id", "os_label", "pkg_name", "hour_group"),
  no_hour = c("dsp_id", "os_label", "pkg_name"),
  no_pkg  = c("dsp_id", "os_label"),
  no_os   = c("dsp_id"),
  global  = character(0)
)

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

# ── 从 Hive 两表（resp + imp）读取并构造 label ───────────────
load_day <- function(date_val, name) {
  message(sprintf("  Reading %s from Hive tables %s x %s partition %s = %s ...",
                  name, HIVE_RESP_TABLE, HIVE_IMP_TABLE, HIVE_PARTITION_COL, date_val))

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
    select(request_id, dsp_id, os_label, pkg_name, hour_group,
           ssp_bid, dsp_bid, fandian_ratio, win, effective_revenue)

  clean_name <- paste0(name, "_clean")
  sdf_register(sdf, clean_name)
  message(sprintf("  %s records: %s", name, comma(sdf_nrow(sdf))))
  sdf
}

# ── Spark 分桶聚合（cells）──────────────────────────────────
aggregate_cells_spark <- function(view_name) {
  seg_cols <- paste(SEG_FULL, collapse = ", ")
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
    N_SSP_BINS, paste(c(SEG_FULL, "dsp_bin"), collapse = ", "),
    seg_cols, seg_cols, MIN_N_CELL
  )
  sdf_sql(sc, query)
}

# ════════════════════════════════════════════════════════════
#  数据读取：读入所有训练日并聚合
# ════════════════════════════════════════════════════════════
train_cells_list <- list()

for (d_s in TRAIN_DATE_STR) {
  message(sprintf("\n── 读取并聚合训练数据 %s ──────────────────────", d_s))
  view_name <- paste0("dt_", d_s)
  sdf_d <- load_day(d_s, view_name)
  cells_d <- aggregate_cells_spark(paste0(view_name, "_clean")) |>
    collect() |>
    as.data.table()
  setnames(cells_d, "cell_n", "n")
  sdf_unpersist(sdf_d)
  train_cells_list[[d_s]] <- cells_d
  message(sprintf("  %s full cells: %d", d_s, nrow(cells_d)))
}

# 合并所有训练日 cells 作为基准
merge_cells <- function(cells_list) {
  all <- rbindlist(cells_list, use.names = TRUE, fill = TRUE)
  all[, .(
    n      = sum(n),
    wins   = sum(wins),
    ssp_mid = weighted.mean(ssp_mid, n),
    eff_rev = weighted.mean(eff_rev, n),
    dsp_lo  = min(dsp_lo, na.rm = TRUE),
    dsp_hi  = max(dsp_hi, na.rm = TRUE)
  ), by = c(SEG_FULL, "dsp_bin", "ssp_bin")]
}

cells_merged <- merge_cells(train_cells_list)
message(sprintf("\n  合并后 cells: %d", nrow(cells_merged)))

# OOS 验证数据
message("\n── 读取 OOS 验证数据 ────────────────────────────")
sdf_oos <- load_day(OOS_DATE_STR, "dt_oos")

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

# 通用：按任意 segment 列集合计算推荐
compute_recs_by_seg <- function(train_cells, seg_cols) {
  if (length(seg_cols) == 0) {
    # global 层级：按 dsp_bin 聚合
    agg <- train_cells[, .(
      n = sum(n), wins = sum(wins),
      ssp_mid = weighted.mean(ssp_mid, n),
      eff_rev = weighted.mean(eff_rev, n),
      dsp_lo = min(dsp_lo), dsp_hi = max(dsp_hi)
    ), by = .(dsp_bin, ssp_bin)]
    agg[, p0 := sum(wins) / sum(n)]
    agg[, win_rate := beta_shrink(wins, n, p0)]
    key_by <- "dsp_bin"
  } else {
    setDT(train_cells)
    train_cells <- train_cells[order(dsp_id, os_label, pkg_name, hour_group, fandian_ratio, dsp_bin, ssp_mid)]
    seg_prior <- train_cells[, .(seg_n = sum(n), seg_wins = sum(wins)), by = seg_cols]
    seg_prior[, p0 := seg_wins / seg_n]
    train_cells <- merge(train_cells, seg_prior[, c(seg_cols, "p0"), with = FALSE], by = seg_cols)
    train_cells[, win_rate := beta_shrink(wins, n, p0)]
    agg <- train_cells
    key_by <- c(seg_cols, "dsp_bin")
  }

  seg_list <- if (length(seg_cols) == 0) {
    list(global = agg)
  } else {
    split(agg, by = seg_cols)
  }

  policy_list <- list()
  for (seg_name in names(seg_list)) {
    seg_dt <- seg_list[[seg_name]]
    if (nrow(seg_dt) == 0) next

    tier_opt <- list()
    for (tb in sort(unique(seg_dt$dsp_bin))) {
      cc <- seg_dt[dsp_bin == tb][order(ssp_mid)]
      if (nrow(cc) < 3) next
      eff_rev <- mean(cc$eff_rev, na.rm = TRUE)
      if (is.na(eff_rev)) next
      curve_i <- fit_isotonic_curve(cc$ssp_mid, cc$win_rate)
      opt <- argmax_profit(curve_i, eff_rev)
      cur_ssp_mid <- as.numeric(median(rep(cc$ssp_mid, times = pmax(cc$n, 1L))))
      out_row <- data.table(
        dsp_bin = tb, eff_rev = eff_rev,
        opt_ssp = opt$opt_ssp, opt_wr = opt$opt_wr,
        train_n = sum(cc$n),
        dsp_lo = min(cc$dsp_lo, na.rm = TRUE),
        dsp_hi = max(cc$dsp_hi, na.rm = TRUE),
        cur_ssp_mid = cur_ssp_mid
      )
      if (length(seg_cols) > 0) {
        for (col in seg_cols) out_row[, (col) := seg_dt[1, get(col)]]
      }
      tier_opt[[as.character(tb)]] <- out_row
    }
    if (length(tier_opt) == 0) next

    policy <- rbindlist(tier_opt, fill = TRUE)
    policy <- enforce_monotone(policy, "dsp_bin", "opt_ssp")
    policy_list[[length(policy_list) + 1]] <- policy
  }

  rec <- rbindlist(policy_list, fill = TRUE)
  rec[, wr_at_opt := opt_wr]
  rec
}

fit_daily_opts <- function(cells_day, seg_keys) {
  if (is.null(cells_day) || nrow(cells_day) == 0) return(NULL)
  setDT(cells_day)

  opts_list <- list()
  for (i in seq_len(nrow(seg_keys))) {
    seg_i <- as.data.table(seg_keys[i, , drop = FALSE])
    cc_seg <- cells_day[seg_i, on = SEG_FULL, nomatch = NULL]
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

# ════════════════════════════════════════════════════════════
#  Step 3  R 中拟合基准 + 跨天稳定化 + 层级收缩
# ════════════════════════════════════════════════════════════
message("\n── Step 3: R 中拟合 + V6 稳定化 + 层级收缩 ─────")

# 3.1 全 segment 基准推荐（基于合并 cells）
base_rec <- compute_recs_by_seg(cells_merged, SEG_FULL)
setnames(base_rec, "opt_ssp", "opt_ssp_v5")
setDT(base_rec)
message(sprintf("  全 segment 基准推荐条目: %d", nrow(base_rec)))

# 3.2 每日最优价（用于稳定性）
seg_keys_full <- unique(base_rec[, ..SEG_FULL])
daily_opts_list <- lapply(names(train_cells_list), function(d_s) {
  opts <- fit_daily_opts(train_cells_list[[d_s]], seg_keys_full)
  if (!is.null(opts)) opts[, train_date := d_s]
  opts
})
daily_opts <- rbindlist(Filter(Negate(is.null), daily_opts_list), use.names = TRUE, fill = TRUE)
message(sprintf("  共拟合 %d 个训练日的每日最优价", length(unique(daily_opts$train_date))))

# 3.3 跨天稳定性收缩
apply_stability <- function(pol, daily_opts, threshold) {
  pol[, opt_ssp := opt_ssp_v5]
  pol[, v6_shrink_weight := 0.0]
  pol[, v6_stability_flag := "stable"]
  if (nrow(daily_opts) == 0) return(pol)

  opts_summary <- daily_opts[!is.na(opt_ssp_day), .(
    cons_ssp = mean(opt_ssp_day),
    rel_diff = 2 * max(abs(opt_ssp_day - mean(opt_ssp_day))) / pmax(mean(opt_ssp_day), 1),
    n_days = .N
  ), by = c(SEG_FULL, "dsp_bin")][n_days >= 2]

  if (nrow(opts_summary) == 0) return(pol)

  pol[opts_summary, on = c(SEG_FULL, "dsp_bin"), `:=`(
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

# 3.4 层级收缩：对 train_n 小或 unstable 的 tier 向父级收缩
message("  计算父级推荐表...")
parent_recs <- lapply(names(SEG_LEVELS)[-1], function(lvl) {
  seg_cols <- SEG_LEVELS[[lvl]]
  rec <- compute_recs_by_seg(cells_merged, seg_cols)
  if (nrow(rec) == 0) return(NULL)
  rec[, level := lvl]
  rec
})
parent_recs <- rbindlist(Filter(function(x) !is.null(x) && nrow(x) > 0, parent_recs), fill = TRUE)
message(sprintf("  父级推荐条目: %d", nrow(parent_recs)))

# 为每个 full segment-tier 找最合适的父级价格
find_parent_price <- function(child_row, parent_dt) {
  if (nrow(parent_dt) == 0) return(list(price = NA_real_, level = NA_character_))
  # 匹配 dsp_bid 范围重叠最多
  parent_dt[, overlap := pmax(0, pmin(child_row$dsp_hi, dsp_hi) - pmax(child_row$dsp_lo, dsp_lo))]
  best <- parent_dt[which.max(overlap)]
  if (best$overlap <= 0) {
    # 无重叠则找最近 tier
    parent_dt[, center_dist := abs((dsp_lo + dsp_hi) / 2 - (child_row$dsp_lo + child_row$dsp_hi) / 2)]
    best <- parent_dt[which.min(center_dist)]
  }
  list(price = best$opt_ssp, level = best$level)
}

pol[, shrunk_from_parent := "none"]
need_shrink <- pol$train_n < HIERARCHY_SHRINK_N | pol$v6_stability_flag == "unstable"
message(sprintf("  需要层级收缩的条目: %d / %d", sum(need_shrink), nrow(pol)))

for (i in which(need_shrink)) {
  child_row <- pol[i]
  # 按粒度从细到粗尝试
  for (lvl in c("no_fd", "no_hour", "no_pkg", "no_os", "global")) {
    seg_cols <- SEG_LEVELS[[lvl]]
    # 构造父级 key
    parent_sub <- parent_recs[level == lvl]
    if (length(seg_cols) > 0) {
      for (col in seg_cols) {
        parent_sub <- parent_sub[get(col) == child_row[[col]]]
      }
    }
    if (nrow(parent_sub) == 0) next
    best <- find_parent_price(child_row, parent_sub)
    if (!is.na(best$price)) {
      set(pol, i, "opt_ssp", best$price)
      set(pol, i, "shrunk_from_parent", lvl)
      break
    }
  }
}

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
pol[, opt_ssp := cummax(opt_ssp_orig), by = SEG_FULL]
pol[, opt_ssp_orig := NULL]

stab_diag <- pol[, .(
  n = .N,
  pct_stable   = mean(v6_stability_flag == "stable"),
  pct_moderate = mean(v6_stability_flag == "moderate"),
  pct_unstable = mean(v6_stability_flag == "unstable"),
  pct_capped   = mean(v6_baseline_capped),
  pct_shrunk   = mean(shrunk_from_parent != "none")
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
  group_by(across(all_of(c(SEG_FULL, "dsp_bin")))) |>
  summarise(
    local_n       = n(),
    local_ssp_mid = mean(ssp_bid),
    local_wr      = mean(as.double(win)),
    eff_rev       = mean(effective_revenue),
    .groups       = "drop"
  ) |>
  ungroup()

local_stats_nearest <- oos_eval |>
  group_by(across(all_of(c(SEG_FULL, "dsp_bin")))) |>
  mutate(rn = row_number(ssp_dist)) |>
  ungroup() |>
  filter(rn <= MIN_LOCAL_N) |>
  group_by(across(all_of(c(SEG_FULL, "dsp_bin")))) |>
  summarise(
    local_n       = n(),
    local_ssp_mid = mean(ssp_bid),
    local_wr      = mean(as.double(win)),
    eff_rev       = mean(effective_revenue),
    .groups       = "drop"
  ) |>
  ungroup()

band_local  <- as.data.table(collect(local_stats_band))
nearest_local <- as.data.table(collect(local_stats_nearest))

local_stats_dt <- band_local[local_n >= MIN_LOCAL_N]
missing_keys <- fsetdiff(nearest_local[, c(SEG_FULL, "dsp_bin"), with = FALSE],
                         local_stats_dt[, c(SEG_FULL, "dsp_bin"), with = FALSE])
if (nrow(missing_keys) > 0) {
  local_stats_dt <- rbindlist(list(local_stats_dt, nearest_local[missing_keys, on = c(SEG_FULL, "dsp_bin")]),
                              use.names = TRUE, fill = TRUE)
}

local_stats <- sdf_copy_to(sc, local_stats_dt, name = "local_stats_final", overwrite = TRUE)

oos_eval_local <- oos_eval |>
  inner_join(
    local_stats |> select(all_of(c(SEG_FULL, "dsp_bin")), local_wr),
    by = c(SEG_FULL, "dsp_bin")
  ) |>
  mutate(
    proxy_opt_profit = local_wr * (effective_revenue - opt_ssp),
    uplift_i         = proxy_opt_profit - cur_profit
  )

oos_summary <- oos_eval_local |>
  group_by(across(all_of(c(SEG_FULL, "dsp_bin")))) |>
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
  inner_join(local_stats, by = c(SEG_FULL, "dsp_bin")) |>
  inner_join(
    rec_sdf |>
      select(all_of(c(SEG_FULL, "dsp_bin")), opt_ssp,
             rec_dsp_lo = dsp_lo, rec_dsp_hi = dsp_hi),
    by = c(SEG_FULL, "dsp_bin")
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

pol_df <- pol |> as.data.frame()
lookup_local <- lookup_local |>
  left_join(pol_df |> select(dsp_id, os_label, pkg_name, hour_group, fandian_ratio, dsp_bin,
                             v6_stability_flag, v6_shrink_weight, v6_baseline_capped,
                             shrunk_from_parent),
            by = c("dsp_id", "os_label", "pkg_name", "hour_group", "fandian_ratio", "dsp_tier" = "dsp_bin"))

message("  推荐查找表 Top 30：")
print(head(lookup_local, 30))

fwrite(lookup_local, file.path(OUTPUT_DIR, "lookup_table_v6_spark_cluster.csv"))
message(sprintf("  本地 CSV 已写入 → %s", file.path(OUTPUT_DIR, "lookup_table_v6_spark_cluster.csv")))

oos_total   <- lookup_local |> summarise(total = sum(holdout提升_总量, na.rm = TRUE)) |> pull(total)
oos_pct_pos <- lookup_local |> summarise(p = mean(holdout提升_总量 > 0, na.rm = TRUE)) |> pull(p)
message(sprintf("\n  OOS 总 uplift: %s", comma(round(oos_total))))
message(sprintf("  正 uplift 条目比例: %.1f%%", oos_pct_pos * 100))

try(sdf_unpersist(lookup_sdf), silent = TRUE)
spark_disconnect(sc)
message("\n✅ v6 Scheme 2 分析完毕")
