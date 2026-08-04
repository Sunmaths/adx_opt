# ============================================================
#  ADX ssp_bid 优化  v6 — Spark Edition (sparklyr)
#
#  基于 opt_v6.R 的 Spark 扩展版本，采用 "data.table 做 cells 聚合 +
#  Spark 做 OOS 广播 range join + R 做曲线拟合/稳定化"。
#  本版本不做图，只输出 CSV 汇总，用于在本地快速验证正确性。
#
#  用法（本地模式 correctness 测试）：
#    Rscript opt_v6_spark.R
#
#  切换到集群：取消下面 yarn 配置注释，并把 spark_connect 改为 yarn。
#
#  训练：dt_0620 + dt_0621
#  验证：dt_0622
# ============================================================

library(sparklyr)
library(dplyr)
library(dbplyr)
library(scales)
library(data.table)

options(sparklyr.simple.errors = TRUE)

# sparklyr 没有 sdf_unpersist，封装一个
sdf_unpersist <- function(x) {
  try(sdf_persist(x, storage.level = "NONE"), silent = TRUE)
}

OUTPUT_DIR <- "output_all/optimization_v6_spark"
dir.create(OUTPUT_DIR, showWarnings = FALSE, recursive = TRUE)

# ── 超参数 ─────────────────────────────────────────────────
N_DSP_BINS    <- 5L
N_SSP_BINS    <- 10L
MIN_N_CELL    <- 50L
MIN_SEG_N     <- 1000L
HOLDOUT_RATIO <- 0.30
FINE_GRID_N   <- 50L
BETA_K        <- 50
SEED_SALT     <- 2024L

STABILITY_THRESHOLD <- 0.35
BASELINE_DEV_CAP    <- 0.75

SEG <- c("dsp_id", "os_label", "pkg_name", "hour_group", "fandian_ratio")

TRAIN_0620 <- "dt_0620.csv"
TRAIN_0621 <- "dt_0621.csv"
VALID_0622 <- "dt_0622.csv"

# ── 用 fread 把原始 CSV 预处理成无行号、无表头的 clean CSV ────
CLEAN_DIR <- "output_all/optimization_v6_spark/.cache"
dir.create(CLEAN_DIR, showWarnings = FALSE, recursive = TRUE)
CLEAN_0620 <- file.path(CLEAN_DIR, "dt_0620_clean.csv")
CLEAN_0621 <- file.path(CLEAN_DIR, "dt_0621_clean.csv")
CLEAN_0622 <- file.path(CLEAN_DIR, "dt_0622_clean.csv")

prepare_for_spark <- function(raw_path, clean_path) {
  if (file.exists(clean_path)) {
    message(sprintf("  使用已存在的 clean 文件: %s", clean_path))
    return(clean_path)
  }
  message(sprintf("  用 fread 预处理: %s -> %s", raw_path, clean_path))
  dt <- fread(raw_path, sep = "|", header = FALSE, showProgress = FALSE,
              select = c(2L, 3L, 4L, 10L, 11L, 8L, 9L, 15L, 21L))
  setnames(dt, c("request_id", "data_hour", "dsp_id", "pkg_name", "os",
                 "ssp_bid", "dsp_bid", "fandian_ratio", "label"))
  fwrite(dt, clean_path, sep = "|", col.names = FALSE, row.names = FALSE,
         quote = FALSE, showProgress = FALSE)
  rm(dt); invisible(gc(verbose = FALSE))
  clean_path
}

message("── 预处理 CSV（只需首次运行）────────────────────")
prepare_for_spark(TRAIN_0620, CLEAN_0620)
prepare_for_spark(TRAIN_0621, CLEAN_0621)
prepare_for_spark(VALID_0622, CLEAN_0622)

# Spark 连接在 OOS 阶段前启动（见下文）

# base_segments 将在 0621 cells 聚合后由训练数据自身产出
# （不再依赖外部的 V5 基准表，以便 SEG 能带上 fandian_ratio）

# ── 读取本地 CSV 并标准化 ───────────────────────────────────
read_adx_csv <- function(sc, clean_path, name) {
  message(sprintf("  Reading %s into Spark ...", clean_path))

  cols_9 <- list(
    request_id      = "character",
    data_hour       = "integer",
    dsp_id          = "integer",
    pkg_name        = "character",
    os              = "integer",
    ssp_bid         = "double",
    dsp_bid         = "double",
    fandian_ratio   = "double",
    label           = "integer"
  )

  sdf <- spark_read_csv(sc, name = name, path = clean_path,
                        delimiter = "|", header = FALSE, infer_schema = FALSE,
                        columns = cols_9)

  sdf <- sdf |>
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
}

# 用 broadcast semi-join 把全量数据过滤到 V5 基准 segment（避免 sort-merge OOM）
filter_to_base_segments <- function(view_name) {
  join_cond <- paste(sprintf("a.%s = b.%s", SEG, SEG), collapse = " AND ")
  query <- sprintf(
    "SELECT /*+ BROADCAST(b) */ a.* FROM %s a LEFT SEMI JOIN base_segs b ON %s",
    view_name, join_cond
  )
  sdf_sql(sc, query)
}

add_holdout_flag <- function(sdf) {
  sdf |>
    mutate(
      row_hash = sql(sprintf(
        "pmod(abs(hash(concat_ws('|', dsp_id, os_label, pkg_name, hour_group, fandian_ratio, request_id)) + %d), 1000000)",
        SEED_SALT
      )),
      is_holdout = row_hash / 1000000.0 < HOLDOUT_RATIO
    ) |>
    select(-row_hash)
}

# ── Spark 分桶聚合（cells）──────────────────────────────────
aggregate_cells <- function(sdf) {
  sdf |>
    filter(!is.na(ssp_bid), ssp_bid > 0, !is.na(dsp_bid), dsp_bid > 0, !is.na(fandian_ratio)) |>
    group_by(across(all_of(SEG))) |>
    mutate(dsp_bin = ntile(dsp_bid, N_DSP_BINS)) |>
    ungroup() |>
    group_by(across(all_of(c(SEG, "dsp_bin")))) |>
    mutate(ssp_bin = ntile(ssp_bid, N_SSP_BINS)) |>
    ungroup() |>
    filter(!is.na(dsp_bin), !is.na(ssp_bin)) |>
    group_by(across(all_of(c(SEG, "dsp_bin", "ssp_bin")))) |>
    summarise(
      n       = n(),
      wins    = sum(as.integer(win)),
      ssp_mid = mean(ssp_bid),
      eff_rev = mean(if_else(win, effective_revenue, NA_real_)),
      dsp_lo  = min(dsp_bid),
      dsp_hi  = max(dsp_bid)
    ) |>
    ungroup()
}

# ════════════════════════════════════════════════════════════
# ════════════════════════════════════════════════════════════
#  data.table 分桶聚合（本地内存足够，避免 Spark 聚合 OOM）
# ════════════════════════════════════════════════════════════
ntile_dt <- function(x, n) {
  if (all(is.na(x))) return(rep(NA_integer_, length(x)))
  ranks <- frank(x, ties.method = "first", na.last = "keep")
  m <- sum(!is.na(x))
  if (m == 0) return(rep(NA_integer_, length(x)))
  sz <- m / n
  b <- floor((ranks - 1) / sz) + 1L
  b[b > n] <- as.integer(n)
  b
}

aggregate_cells_dt <- function(clean_path) {
  message(sprintf("  fread 读取 %s ...", clean_path))
  dt <- fread(clean_path, sep = "|", header = FALSE, showProgress = FALSE,
              select = c(2L, 3L, 4L, 5L, 6L, 7L, 8L, 9L),
              col.names = c("data_hour", "dsp_id", "pkg_name", "os",
                            "ssp_bid", "dsp_bid", "fandian_ratio", "label"))

  dt[, win := (label == 1L)]
  dt[, effective_revenue := dsp_bid * (1 - fandian_ratio)]
  dt[, os_label := fcase(os == 1L, "Android", os == 2L, "iOS", default = "Other")]
  dt[, hour_group := fcase(
    data_hour %between% c(0, 6),  "夜间(0-6)",
    data_hour %between% c(7, 12), "上午(7-12)",
    data_hour %between% c(13, 18), "下午(13-18)",
    default                        = "晚间(19-23)"
  )]

  dt <- dt[!is.na(ssp_bid) & ssp_bid > 0 &
           !is.na(dsp_bid) & dsp_bid > 0 &
           !is.na(fandian_ratio)]
  message(sprintf("  有效记录数: %s", comma(nrow(dt))))

  message("  计算 dsp_bin / ssp_bin ...")
  dt[, dsp_bin := ntile_dt(dsp_bid, N_DSP_BINS), by = SEG]
  dt[, ssp_bin := ntile_dt(ssp_bid, N_SSP_BINS), by = c(SEG, "dsp_bin")]

  cells <- dt[!is.na(dsp_bin) & !is.na(ssp_bin),
              .(n = .N,
                wins = sum(win),
                ssp_mid = mean(ssp_bid),
                eff_rev = mean(effective_revenue[win == TRUE], na.rm = TRUE),
                dsp_lo = min(dsp_bid),
                dsp_hi = max(dsp_bid)),
              by = c(SEG, "dsp_bin", "ssp_bin")]
  cells <- cells[n >= MIN_N_CELL & !is.na(eff_rev)]
  setorderv(cells, c(SEG, "dsp_bin", "ssp_bin"))
  rm(dt); invisible(gc(verbose = FALSE))
  cells[]
}

# ════════════════════════════════════════════════════════════
#  数据读取 + Step 1 按 V5 基准 segment 过滤
#  按日处理，读完即释放，避免同时驻留多份全量数据
# ════════════════════════════════════════════════════════════
message("── 读取并聚合 0621 训练数据 ──────────────────────")
cells_0621 <- aggregate_cells_dt(CLEAN_0621)
base_segments <- unique(cells_0621[, ..SEG])
message(sprintf("  0621 full cells: %d, segments: %d", nrow(cells_0621), nrow(base_segments)))

message("\n── 读取并聚合 0620 训练数据 ──────────────────────")
cells_0620 <- aggregate_cells_dt(CLEAN_0620)
cells_0620 <- cells_0620[base_segments, on = SEG, nomatch = NULL]
message(sprintf("  0620 full cells: %d", nrow(cells_0620)))

# ── Spark 连接（只为 OOS 阶段保留）──────────────────────────
message("\n── 启动 Spark（用于 0622 OOS 验证）───────────────")
conf <- spark_config()
conf$spark.master <- "local[*]"
conf$spark.driver.memory <- "40g"
conf$spark.driver.maxResultSize <- "4g"
conf$spark.serializer <- "org.apache.spark.serializer.KryoSerializer"
conf$spark.kryo.registrationRequired <- "false"
conf$spark.sql.adaptive.enabled <- "true"
conf$spark.sql.adaptive.coalescePartitions.enabled <- "true"
conf$spark.sql.shuffle.partitions <- "16"
conf$spark.sql.files.maxPartitionBytes <- "67108864"
conf$spark.sql.files.openCostInBytes <- "4194304"

# 集群模式（取消注释后使用 yarn）
# conf$spark.master <- "yarn"
# conf$spark.submit.deployMode <- "client"
# conf$spark.executor.memory   <- "8g"
# conf$spark.executor.cores    <- 4
# conf$spark.executor.instances <- 20

sc <- spark_connect(master = conf$spark.master, config = conf)

# 0622 验证数据
message("\n── 读取 0622 验证数据 ────────────────────────────")
sdf_0622 <- read_adx_csv(sc, CLEAN_0622, "dt_0622")
message(sprintf("  0622 记录数: %s", comma(sdf_nrow(tbl(sc, "dt_0622_clean")))))

# DEBUG: 检查某个 segment-tier 的行数是否与 R 版一致
debug_cnt <- tbl(sc, "dt_0622_clean") |>
  filter(dsp_id == 612, os_label == "Android", pkg_name == "cn.daje.remoter",
         hour_group == "上午(7-12)", dsp_bid >= 2661, dsp_bid <= 49492) |>
  sdf_nrow()
message(sprintf("  DEBUG cn.daje.remoter tier5 count: %s", comma(debug_cnt)))

# 0622 的 elastic filter 在 Step 4 通过 rec_sdf inner_join 实现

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

# 0620 与 0621 cells 已在前面按日聚合并收集到 R

# ════════════════════════════════════════════════════════════
#  Step 3  R 中拟合基准 + 跨天稳定化
# ════════════════════════════════════════════════════════════
message("\n── Step 3: R 中拟合 + V6 稳定化 ──────────────────")

base_rec <- compute_base_recommendations(cells_0621)
setnames(base_rec, "opt_ssp", "opt_ssp_v5")
setDT(base_rec)
message(sprintf("  0621 基准推荐条目: %d", nrow(base_rec)))

opts_20 <- fit_daily_opts(cells_0620, base_segments)
opts_21 <- fit_daily_opts(cells_0621, base_segments)

setDT(base_rec)
pol <- base_rec
pol[, opt_ssp_20 := NA_real_]
pol[, opt_ssp_21 := NA_real_]

if (!is.null(opts_20)) {
  pol[opts_20, on = c(SEG, "dsp_bin"), opt_ssp_20 := i.opt_ssp_day]
}
if (!is.null(opts_21)) {
  pol[opts_21, on = c(SEG, "dsp_bin"), opt_ssp_21 := i.opt_ssp_day]
}

# 跨天稳定性收缩
pol[, opt_ssp := opt_ssp_v5]
pol[, v6_shrink_weight := 0.0]
pol[, v6_stability_flag := "stable"]

has_both <- pol[!is.na(opt_ssp_20) & !is.na(opt_ssp_21)]
has_both[, rel_diff := abs(opt_ssp_20 - opt_ssp_21) / pmax((opt_ssp_20 + opt_ssp_21) / 2, 1)]
has_both[, cons_ssp := (opt_ssp_20 + opt_ssp_21) / 2]

has_both[rel_diff > STABILITY_THRESHOLD * 2, `:=`(
  v6_shrink_weight = 1.0,
  v6_stability_flag = "unstable",
  opt_ssp = cons_ssp
)]

has_both[rel_diff > STABILITY_THRESHOLD & rel_diff <= STABILITY_THRESHOLD * 2, `:=`(
  v6_shrink_weight = (rel_diff - STABILITY_THRESHOLD) / STABILITY_THRESHOLD,
  v6_stability_flag = "moderate",
  opt_ssp = (1 - v6_shrink_weight) * opt_ssp_v5 + v6_shrink_weight * cons_ssp
)]

pol[has_both, on = c(SEG, "dsp_bin"),
    `:=`(opt_ssp = i.opt_ssp,
         v6_shrink_weight = i.v6_shrink_weight,
         v6_stability_flag = i.v6_stability_flag)]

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
#  Step 4  Spark 中做 0622 out-of-time 反事实验证
# ════════════════════════════════════════════════════════════
message("\n── Step 4: Spark 中做 0622 OOS 验证 ──────────────")

rec_sdf <- sdf_copy_to(sc, as.data.frame(pol[, .(dsp_id, os_label, pkg_name, hour_group, fandian_ratio,
                                                   dsp_bin, opt_ssp, dsp_lo, dsp_hi)]),
                       name = "v6_recommendations", overwrite = TRUE)

LOCAL_BAND  <- 0.10
MIN_LOCAL_N <- 30L

# 用 broadcast + range join 把 0622 匹配到推荐 tier，避免 sort-merge OOM
oos_query <- "
  SELECT /*+ BROADCAST(r) */ a.*, r.dsp_bin, r.opt_ssp,
         CASE WHEN a.win THEN a.effective_revenue - a.ssp_bid ELSE 0 END AS cur_profit,
         ABS(a.ssp_bid - r.opt_ssp) AS ssp_dist,
         ABS(a.ssp_bid - r.opt_ssp) / GREATEST(r.opt_ssp, 1) AS rel_dist
  FROM dt_0622_clean a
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

fwrite(lookup_local, file.path(OUTPUT_DIR, "lookup_table_v6_spark.csv"))
message(sprintf("  本地 CSV 已写入 → %s", file.path(OUTPUT_DIR, "lookup_table_v6_spark.csv")))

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
