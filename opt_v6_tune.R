# ============================================================
#  V6 超参数调优脚本（基于缓存）
#
#  加载 cache_v6_data.R 生成的 RDS，直接跑 Step 6 查找表构建与
#  out-of-time 验证，方便快速迭代超参数。
#
#  用法示例：
#    Rscript opt_v6_tune.R output_all/optimization_v6/tune_v1 \
#      0.05 0.30 0.25 0.05 20 10 5 1 200 100 1 1 1
#
#  参数顺序：
#    1. output_dir
#    2. SMOOTH_BW
#    3. BASELINE_DEV_CAP
#    4. STABILITY_THRESHOLD
#    5. INTERIOR_MARGIN
#    6. HIER_K_GLOBAL
#    7. HIER_K_SEG
#    8. HIER_K_TIER
#    9. RELAX_COVERAGE (0/1)
#   10. MIN_VAL_SEG_N
#   11. MIN_VAL_TIER_N
#   12. USE_CROSS_DAY_SHRINK (0/1)
#   13. USE_BASELINE_CAP (0/1)
#   14. USE_INTERIOR_SAFEGUARD (0/1)
#   15. DAY21_WEIGHT (0-1, 0621 在合并 cells 时的样本权重，0.5=等权，1.0=只用 0621)
# ============================================================

library(data.table)
library(scales)
library(parallel)

# ── 默认参数 ────────────────────────────────────────────────
args <- commandArgs(trailingOnly = TRUE)

OUTPUT_DIR        <- if (length(args) >= 1)  args[1] else "output_all/optimization_v6/tune_default"
SMOOTH_BW         <- if (length(args) >= 2)  as.numeric(args[2]) else 0.05
BASELINE_DEV_CAP  <- if (length(args) >= 3)  as.numeric(args[3]) else 0.30
STABILITY_THRESHOLD <- if (length(args) >= 4) as.numeric(args[4]) else 0.25
INTERIOR_MARGIN   <- if (length(args) >= 5)  as.numeric(args[5]) else 0.05
HIER_K_GLOBAL     <- if (length(args) >= 6)  as.numeric(args[6]) else 20
HIER_K_SEG        <- if (length(args) >= 7)  as.numeric(args[7]) else 10
HIER_K_TIER       <- if (length(args) >= 8)  as.numeric(args[8]) else 5
RELAX_COVERAGE    <- if (length(args) >= 9)  as.integer(args[9])  else 0L
MIN_VAL_SEG_N     <- if (length(args) >= 10) as.integer(args[10]) else 200L
MIN_VAL_TIER_N    <- if (length(args) >= 11) as.integer(args[11]) else 100L
USE_CROSS_DAY_SHRINK  <- if (length(args) >= 12) as.integer(args[12]) else 1L
USE_BASELINE_CAP      <- if (length(args) >= 13) as.integer(args[13]) else 1L
USE_INTERIOR_SAFEGUARD <- if (length(args) >= 14) as.integer(args[14]) else 1L
DAY21_WEIGHT          <- if (length(args) >= 15) as.numeric(args[15]) else 0.5

FINE_GRID_N <- 50
SEED        <- 2024
LOCAL_BAND  <- 0.10
MIN_LOCAL_N <- 30L

dir.create(OUTPUT_DIR, showWarnings = FALSE, recursive = TRUE)

# ── 加载缓存 ────────────────────────────────────────────────
cache_path <- "output_all/optimization_v6/.cache/v6_data_cache.rds"
if (!file.exists(cache_path)) stop("缓存不存在，请先运行 cache_v6_data.R")
cache <- readRDS(cache_path)

# 提取需要的数据后删除大缓存对象，避免 fork 时序列化 12GB 列表
SEG        <- cache$SEG
N_DSP_BINS <- cache$N_DSP_BINS
N_SSP_BINS <- cache$N_SSP_BINS
MIN_N_CELL <- cache$MIN_N_CELL
MIN_SEG_N  <- cache$MIN_SEG_N
SEED       <- cache$SEED

dt_val       <- cache$dt_val
all_cells    <- cache$all_cells
cells_0620   <- cache$cells_0620
cells_0621   <- cache$cells_0621
seg_dsp_brks <- cache$seg_dsp_brks
elastic_segs <- cache$elastic_segs
p_global     <- cache$p_global

rm(cache); invisible(gc(verbose = FALSE))

# 按 recency 加权合并两日的 cells
w20 <- 1 - DAY21_WEIGHT
w21 <- DAY21_WEIGHT
if (w20 != 1) cells_0620[, `:=`(n = n * w20, wins = wins * w20)]
if (w21 != 1) cells_0621[, `:=`(n = n * w21, wins = wins * w21)]

all_cells <- rbindlist(list(cells_0620, cells_0621), use.names = TRUE, fill = TRUE)
all_cells <- all_cells[, .(
  n       = sum(n),
  wins    = sum(wins),
  ssp_mid = weighted.mean(ssp_mid, n),
  eff_rev = weighted.mean(eff_rev, n)
), by = c(SEG, "dsp_bin", "ssp_bin")]
p_global <- all_cells[, sum(wins) / sum(n)]

# ── 辅助函数 ────────────────────────────────────────────────

seg_seed <- function(seg_key) {
  abs(sum(utf8ToInt(paste(seg_key, collapse = "|"))) + SEED) %% .Machine$integer.max
}

hierarchical_shrink <- function(wins, n, p_global, p_seg, p_tier,
                                  n_seg, n_tier,
                                  k_global = HIER_K_GLOBAL,
                                  k_seg    = HIER_K_SEG,
                                  k_tier   = HIER_K_TIER) {
  prec_global <- 1
  prec_seg    <- sqrt(pmax(n_seg, 1)) / 10
  prec_tier   <- sqrt(pmax(n_tier, 1)) / 5

  w_sum <- prec_global + prec_seg + prec_tier
  w0 <- prec_global / w_sum
  w1 <- prec_seg    / w_sum
  w2 <- prec_tier   / w_sum

  p_prior <- w0 * p_global + w1 * p_seg + w2 * p_tier

  K_eff <- max(k_global, 100 / (1 + log1p(n)))

  (wins + p_prior * K_eff) / (n + K_eff)
}

fit_smoothed_isotonic <- function(ssp_pts, wr_pts, grid = FINE_GRID_N, smooth_bw = SMOOTH_BW) {
  ord <- order(ssp_pts)
  x <- ssp_pts[ord]; y <- wr_pts[ord]
  iso <- isoreg(x, y)
  y_iso <- iso$yf

  if (length(x) >= 5 && smooth_bw > 0) {
    bw <- smooth_bw * diff(range(x))
    if (bw > 0) {
      y_smooth <- ksmooth(x, y_iso, kernel = "normal", bandwidth = bw, x.points = x)$y
      iso2 <- isoreg(x, y_smooth)
      y_final <- pmin(pmax(iso2$yf, 0), 1)
    } else {
      y_final <- pmin(pmax(y_iso, 0), 1)
    }
  } else {
    y_final <- pmin(pmax(y_iso, 0), 1)
  }

  lo <- x[1]; hi <- x[length(x)]
  if (lo >= hi) return(data.table(ssp = x, win_rate = y_final))

  grid_x <- seq(lo, hi, length.out = grid)
  grid_y <- approx(x, y_final, xout = grid_x, method = "linear", rule = 2)$y
  grid_y <- pmin(pmax(grid_y, 0), 1)

  for (i in 2:length(grid_y)) {
    if (grid_y[i] > grid_y[i - 1]) grid_y[i] <- grid_y[i - 1]
  }
  data.table(ssp = grid_x, win_rate = grid_y)
}

argmax_profit_penalized <- function(curve, eff_rev, cur_ssp_mid, lambda = 0) {
  base_profit <- curve$win_rate * (eff_rev - curve$ssp)
  if (lambda > 0 && cur_ssp_mid > 0) {
    penalty <- lambda * (curve$ssp / cur_ssp_mid - 1)^2
  } else {
    penalty <- 0
  }
  p <- base_profit - penalty
  i <- which.max(p)
  list(opt_ssp = curve$ssp[i], opt_wr = curve$win_rate[i],
       opt_profit = base_profit[i], penalty = penalty[i])
}

apply_baseline_cap <- function(opt_ssp, cur_ssp_mid, cap = BASELINE_DEV_CAP) {
  if (!USE_BASELINE_CAP || cur_ssp_mid <= 0 || is.na(cur_ssp_mid)) return(opt_ssp)
  lower <- cur_ssp_mid * (1 - cap)
  upper <- cur_ssp_mid * (1 + cap)
  pmin(pmax(opt_ssp, lower), upper)
}

interior_safeguard <- function(opt_ssp, grid_ssp, margin = INTERIOR_MARGIN) {
  if (!USE_INTERIOR_SAFEGUARD) return(opt_ssp)
  lo <- min(grid_ssp); hi <- max(grid_ssp)
  if (lo >= hi) return(opt_ssp)
  rng <- hi - lo
  interior <- grid_ssp[grid_ssp > lo + margin * rng & grid_ssp < hi - margin * rng]
  if (length(interior) == 0) return(opt_ssp)
  if (opt_ssp <= lo + margin * rng || opt_ssp >= hi - margin * rng) {
    interior[which.min(abs(interior - opt_ssp))]
  } else {
    opt_ssp
  }
}

enforce_monotone <- function(d, tier_col = "dsp_bin", price_col = "opt_ssp") {
  if (nrow(d) == 0) return(d)
  setorderv(d, tier_col)
  cum_max <- cummax(d[[price_col]])
  set(d, j = price_col, value = cum_max)
  d[]
}

local_bucket_stats <- function(dh_tb, ssp_brks, opt_ssp) {
  if (length(ssp_brks) < 2 || nrow(dh_tb) == 0) return(NULL)
  dh_tb[, ssp_bin := cut(ssp_bid, breaks = ssp_brks, include.lowest = TRUE, labels = FALSE)]
  binned <- dh_tb[!is.na(ssp_bin), .(
    n        = .N,
    ssp_mid  = as.numeric(median(ssp_bid)),
    eff_rev  = mean(effective_revenue, na.rm = TRUE),
    eff_rev_win = mean(effective_revenue[win == TRUE], na.rm = TRUE)
  ), by = ssp_bin]
  if (nrow(binned) == 0) return(NULL)
  binned[, dist := abs(ssp_mid - opt_ssp)]
  binned[order(dist)][1]
}

fit_daily_tier_opts <- function(cells) {
  if (is.null(cells) || nrow(cells) == 0) return(NULL)
  opts <- list()
  for (tb in sort(unique(cells$dsp_bin))) {
    cc <- cells[dsp_bin == tb][order(ssp_mid)]
    if (nrow(cc) < 3) next
    eff_rev <- mean(cc$eff_rev)
    curve_i <- fit_smoothed_isotonic(cc$ssp_mid, cc$win_rate)
    opt <- argmax_profit_penalized(curve_i, eff_rev, cur_ssp_mid = mean(cc$ssp_mid), lambda = 0)
    opt$opt_ssp <- interior_safeguard(opt$opt_ssp, curve_i$ssp)
    opts[[as.character(tb)]] <- data.table(dsp_bin = tb, opt_ssp = opt$opt_ssp)
  }
  if (length(opts) == 0) return(NULL)
  rbindlist(opts)
}

# ── Step 6: 构建查找表 ──────────────────────────────────────
message("\n── Step 6: 构建 (流量段 × dsp_tier) 查找表 ────────")
message(sprintf("  超参数：SMOOTH_BW=%.3f BASELINE_CAP=%.2f STABILITY_THR=%.2f INTERIOR_MARGIN=%.2f",
                SMOOTH_BW, BASELINE_DEV_CAP, STABILITY_THRESHOLD, INTERIOR_MARGIN))
message(sprintf("  RELAX_COVERAGE=%d CROSS_SHRINK=%d BASELINE_CAP=%d INTERIOR=%d",
                RELAX_COVERAGE, USE_CROSS_DAY_SHRINK, USE_BASELINE_CAP, USE_INTERIOR_SAFEGUARD))

n_cores <- max(1L, detectCores() - 1L)
message(sprintf("  使用核心数: %d", n_cores))

all_surfaces <- mclapply(seq_len(nrow(elastic_segs)), function(i) {
  tryCatch({
    setDTthreads(1)
    seg_i <- elastic_segs[i]
    seg_key <- paste(unlist(seg_i[, ..SEG]), collapse = "|")

    cells <- all_cells[seg_i, on = SEG, nomatch = NULL]
    if (nrow(cells) < N_DSP_BINS) return(NULL)

    dh <- dt_val[seg_i, on = SEG, nomatch = NULL][
      !is.na(ssp_bid) & ssp_bid > 0 & !is.na(dsp_bid) & dsp_bid > 0 & !is.na(fandian_ratio)
    ]

    dsp_brks <- seg_dsp_brks[[seg_key]]
    if (is.null(dsp_brks) || length(dsp_brks) < 2) return(NULL)

    p_seg <- cells[, sum(wins) / sum(n)]
    n_seg <- cells[, sum(n)]

    tier_stats <- cells[, .(n_tier = sum(n), p_tier = sum(wins) / sum(n)), by = dsp_bin]
    cells <- tier_stats[cells, on = .(dsp_bin)]
    cells[, win_rate := hierarchical_shrink(wins, n, p_global, p_seg, p_tier,
                                            n_seg = n_seg, n_tier = n_tier)]

    # 跨天稳定性
    day_opts <- NULL
    if (USE_CROSS_DAY_SHRINK) {
      cells_20 <- cells_0620[seg_i, on = SEG, nomatch = NULL]
      cells_21 <- cells_0621[seg_i, on = SEG, nomatch = NULL]
      if (!is.null(cells_20) && !is.null(cells_21) &&
          nrow(cells_20) >= 3 && nrow(cells_21) >= 3) {
        opts_20 <- fit_daily_tier_opts(cells_20)
        opts_21 <- fit_daily_tier_opts(cells_21)
        if (!is.null(opts_20) && !is.null(opts_21)) {
          day_opts <- merge(opts_20, opts_21, by = "dsp_bin", suffixes = c("_20", "_21"), all = TRUE)
          day_opts[, rel_diff := abs(opt_ssp_20 - opt_ssp_21) / pmax((opt_ssp_20 + opt_ssp_21) / 2, 1)]
        }
      }
    }

    cur_ssp_mid_tier <- cells[, .(cur_ssp_mid = weighted.mean(ssp_mid, wins, na.rm = TRUE)), by = dsp_bin]

    tier_opt <- list()
    for (tb in sort(unique(cells$dsp_bin))) {
      cc <- cells[dsp_bin == tb][order(ssp_mid)]
      if (nrow(cc) < 3) next
      eff_rev <- mean(cc$eff_rev)

      cur_ssp_mid_i <- cur_ssp_mid_tier[dsp_bin == tb, cur_ssp_mid]
      if (length(cur_ssp_mid_i) == 0 || is.na(cur_ssp_mid_i) || cur_ssp_mid_i <= 0) {
        cur_ssp_mid_i <- cc[, weighted.mean(ssp_mid, n)]
      }

      curve_i <- fit_smoothed_isotonic(cc$ssp_mid, cc$win_rate)
      opt <- argmax_profit_penalized(curve_i, eff_rev, cur_ssp_mid = cur_ssp_mid_i, lambda = 0)
      opt_ssp_pre <- opt$opt_ssp

      opt_ssp_adj <- interior_safeguard(opt$opt_ssp, curve_i$ssp)
      interior_adj <- !isTRUE(all.equal(opt_ssp_adj, opt$opt_ssp))

      opt_ssp_cap <- apply_baseline_cap(opt_ssp_adj, cur_ssp_mid_i)
      baseline_capped <- !isTRUE(all.equal(opt_ssp_cap, opt_ssp_adj))

      sw <- 0
      stab_flag <- "stable"
      opt_ssp_final <- opt_ssp_cap
      if (USE_CROSS_DAY_SHRINK && !is.null(day_opts) && tb %in% day_opts$dsp_bin) {
        rd <- day_opts[dsp_bin == tb, rel_diff]
        if (!is.na(rd)) {
          if (rd > STABILITY_THRESHOLD * 2) {
            sw <- 1; stab_flag <- "unstable"
          } else if (rd > STABILITY_THRESHOLD) {
            sw <- (rd - STABILITY_THRESHOLD) / STABILITY_THRESHOLD
            stab_flag <- "moderate"
          }
          if (sw > 0) {
            cons_ssp <- median(c(day_opts[dsp_bin == tb, opt_ssp_20],
                                 day_opts[dsp_bin == tb, opt_ssp_21]), na.rm = TRUE)
            opt_ssp_final <- (1 - sw) * opt_ssp_cap + sw * cons_ssp
          }
        }
      }

      tier_opt[[as.character(tb)]] <- data.table(
        dsp_bin = tb, eff_rev = eff_rev,
        opt_ssp = opt_ssp_final, opt_ssp_pre_shrink = opt_ssp_pre,
        opt_wr = opt$opt_wr,
        train_n = sum(cc$n), cur_ssp_mid = cur_ssp_mid_i,
        interior_adj = interior_adj, baseline_capped = baseline_capped,
        v6_stability_flag = stab_flag, v6_shrink_weight = sw
      )
    }
    if (length(tier_opt) == 0) return(NULL)
    policy <- rbindlist(tier_opt)
    policy <- enforce_monotone(policy, "dsp_bin", "opt_ssp")

    # holdout / 验证评估
    dh[, dsp_bin := cut(dsp_bid, breaks = dsp_brks, include.lowest = TRUE, labels = FALSE)]

    result <- list()
    for (tb in sort(unique(policy$dsp_bin))) {
      pol <- policy[dsp_bin == tb]
      if (nrow(pol) == 0) next
      opt_ssp_i <- pol$opt_ssp

      dh_tb <- dh[dsp_bin == tb]
      has_val <- nrow(dh) >= MIN_VAL_SEG_N && nrow(dh_tb) >= MIN_VAL_TIER_N

      cur_profit_req <- NA_real_
      cur_wr <- NA_real_
      cur_ssp_mid <- NA_real_
      wr_at_opt <- NA_real_
      eff_rev_h <- NA_real_
      opt_profit_req <- NA_real_
      uplift_req <- NA_real_
      se_uplift <- NA_real_
      z_val <- NA_real_
      n_h <- 0L
      local_ssp_mid <- NA_real_
      local_n <- 0L
      uplift_total <- NA_real_

      if (has_val) {
        cur_profit <- (dh_tb$effective_revenue - dh_tb$ssp_bid) * as.integer(dh_tb$win)
        cur_profit_req <- mean(cur_profit, na.rm = TRUE)
        cur_wr <- mean(dh_tb$win)
        cur_ssp_mid <- as.numeric(median(dh_tb$ssp_bid[dh_tb$win == TRUE], na.rm = TRUE))

        cc <- cells[dsp_bin == tb][order(ssp_mid)]
        curve_i <- fit_smoothed_isotonic(cc$ssp_mid, cc$win_rate)
        wr_at_opt <- curve_i[which.min(abs(ssp - opt_ssp_i)), win_rate]
        if (length(wr_at_opt) == 0 || is.na(wr_at_opt)) wr_at_opt <- NA_real_

        ssp_brks <- sort(unique(c(cc$ssp_mid)))
        local_stats <- local_bucket_stats(dh_tb, ssp_brks, opt_ssp_i)
        if (!is.null(local_stats)) {
          eff_rev_h <- local_stats$eff_rev
          local_ssp_mid <- local_stats$ssp_mid
          local_n <- local_stats$n
        }

        if (!is.na(wr_at_opt)) {
          proxy_opt_profit <- wr_at_opt * (dh_tb$effective_revenue - opt_ssp_i)
          uplift_i <- proxy_opt_profit - cur_profit
          opt_profit_req <- mean(proxy_opt_profit, na.rm = TRUE)
          uplift_req     <- mean(uplift_i, na.rm = TRUE)
          se_uplift      <- sd(uplift_i, na.rm = TRUE) / sqrt(nrow(dh_tb))
          z_val          <- if (se_uplift > 0) uplift_req / se_uplift else 0
          n_h            <- nrow(dh_tb)
          uplift_total   <- uplift_req * n_h
        }
      }

      # 如果 RELAX_COVERAGE==0 且没有验证数据，跳过该 tier
      if (!RELAX_COVERAGE && !has_val) next

      result[[length(result) + 1]] <- data.table(
        dsp_id     = seg_i$dsp_id,
        os_label   = seg_i$os_label,
        pkg_name   = seg_i$pkg_name,
        hour_group = seg_i$hour_group,
        fandian_ratio = seg_i$fandian_ratio,
        dsp_bin    = tb,
        dsp_lo     = min(dh_tb$dsp_bid, na.rm = TRUE),
        dsp_hi     = max(dh_tb$dsp_bid, na.rm = TRUE),
        eff_rev    = eff_rev_h,
        local_ssp_mid = local_ssp_mid,
        local_n    = local_n,
        n_train    = pol$train_n,
        n_holdout  = n_h,
        cur_ssp_mid    = cur_ssp_mid,
        opt_ssp        = opt_ssp_i,
        opt_ssp_pre_shrink = pol$opt_ssp_pre_shrink,
        cur_wr         = cur_wr,
        wr_at_opt      = wr_at_opt,
        cur_profit_req = cur_profit_req,
        opt_profit_req = opt_profit_req,
        uplift_req     = uplift_req,
        se_uplift      = se_uplift,
        z_val          = z_val,
        uplift_total   = uplift_total,
        interior_adj   = pol$interior_adj,
        baseline_capped = pol$baseline_capped,
        v6_stability_flag = pol$v6_stability_flag,
        v6_shrink_weight  = pol$v6_shrink_weight
      )
    }
    if (length(result) == 0) return(NULL)
    rbindlist(result)
  }, error = function(e) {
    message(sprintf("  ERROR in segment %d (%s): %s", i,
                    paste(seg_key, collapse = "|"), conditionMessage(e)))
    return(NULL)
  })
}, mc.cores = n_cores)

lookup_dt <- rbindlist(all_surfaces, fill = TRUE)

if (nrow(lookup_dt) == 0) stop("查找表为空，请检查超参数或数据。")

# 可靠性等级
lookup_dt[, reliability := fcase(
  z_val >= 2,         "可靠",
  z_val >= 1,         "谨慎",
  default             = "不可信"
)]

setorder(lookup_dt, -uplift_total, na.last = TRUE)
message(sprintf("  查找表条目数: %d", nrow(lookup_dt)))

# ── 稳定性诊断 ──────────────────────────────────────────────
 stab_diag <- lookup_dt[, .(
  n = .N,
  pct_interior = mean(interior_adj, na.rm = TRUE),
  pct_capped   = mean(baseline_capped, na.rm = TRUE),
  pct_stable   = mean(v6_stability_flag == "stable", na.rm = TRUE),
  pct_moderate = mean(v6_stability_flag == "moderate", na.rm = TRUE),
  pct_unstable = mean(v6_stability_flag == "unstable", na.rm = TRUE)
)]
message("\n  V6 稳定性诊断：")
print(stab_diag)

# 跨天价格变异（收缩前）
daily_cv <- lookup_dt[!is.na(opt_ssp_pre_shrink) & opt_ssp_pre_shrink > 0, .(
  cv = sd(opt_ssp_pre_shrink, na.rm = TRUE) / pmax(mean(opt_ssp_pre_shrink, na.rm = TRUE), 1)
), by = SEG]
mean_daily_cv <- mean(daily_cv$cv, na.rm = TRUE)
message(sprintf("  收缩前跨 tier 价格变异 (mean CV): %.3f", mean_daily_cv))

# ── 推荐输出（与 V5 对齐的列名）─────────────────────────────
message("\n── Step 7: 推荐输出 ──────────────────────────────")

recommend <- lookup_dt[, .(
  dsp_id          = dsp_id,
  os_label        = os_label,
  pkg_name        = pkg_name,
  hour_group      = hour_group,
  fandian_ratio   = fandian_ratio,
  dsp_tier        = dsp_bin,
  dsp_bid_范围    = sprintf("[%s, %s]", comma(round(dsp_lo)), comma(round(dsp_hi))),
  当前ssp_bid     = round(cur_ssp_mid, 1),
  最优ssp_bid     = round(opt_ssp, 1),
  n_train         = n_train,
  n_holdout       = n_holdout,
  局部ssp_mid     = round(local_ssp_mid, 1),
  局部样本量      = local_n,
  局部eff_rev     = round(eff_rev, 1),
  当前赢价率      = sprintf("%.1f%%", 100 * cur_wr),
  最优期望赢价率  = sprintf("%.1f%%", 100 * wr_at_opt),
  当前实现利润_req = round(cur_profit_req, 2),
  最优实现利润_req = round(opt_profit_req, 2),
  holdout提升_req  = round(uplift_req, 4),
  holdout提升_总量 = round(uplift_total, 0),
  提升se          = round(se_uplift, 2),
  提升z值         = round(z_val, 2),
  可靠性等级      = reliability,
  v6_stability_flag,
  v6_shrink_weight,
  v6_interior_adjusted = interior_adj,
  v6_baseline_capped   = baseline_capped
)]

fwrite(recommend, file.path(OUTPUT_DIR, "lookup_table_v6.csv"))
message(sprintf("  查找表已写入 → %s", file.path(OUTPUT_DIR, "lookup_table_v6.csv")))

# ── Out-of-time 反事实验证（使用缓存的 dt_val）───────────────
message("\n── Step 8: Out-of-time 反事实验证 ────────────────")

# 解析 range
range_mat <- regmatches(recommend$dsp_bid_范围, gregexpr("[0-9]+", recommend$dsp_bid_范围))
rec_eval <- recommend[, .(rec_id = .I, dsp_id, os_label, pkg_name, hour_group, fandian_ratio,
                           dsp_lo = as.numeric(sapply(range_mat, `[`, 1)),
                           dsp_hi = as.numeric(sapply(range_mat, `[`, 2)),
                           opt_ssp = 最优ssp_bid)]
rec_eval <- rec_eval[!is.na(dsp_lo) & !is.na(dsp_hi) & !is.na(opt_ssp)]

seg_keys <- unique(rec_eval[, ..SEG])
oos_results <- list()

for (i in seq_len(nrow(seg_keys))) {
  seg_row <- seg_keys[i]
  rec_sub <- rec_eval[seg_row, on = SEG, nomatch = NULL]
  if (nrow(rec_sub) == 0) next

  test_sub <- dt_val[seg_row, on = SEG, nomatch = NULL]
  if (nrow(test_sub) == 0) next

  for (r in seq_len(nrow(rec_sub))) {
    rr <- rec_sub[r]
    hit <- test_sub[dsp_bid >= rr$dsp_lo & dsp_bid <= rr$dsp_hi]
    if (nrow(hit) < 100L) next

    opt <- rr$opt_ssp
    hit[, baseline_profit := as.integer(win) * (effective_revenue - ssp_bid)]
    hit[, ssp_dist := abs(ssp_bid - opt)]
    hit[, rel_dist := ssp_dist / pmax(opt, 1)]

    local_rows <- hit[rel_dist <= LOCAL_BAND]
    if (nrow(local_rows) < MIN_LOCAL_N) {
      setorderv(hit, "ssp_dist")
      local_rows <- hit[1:min(MIN_LOCAL_N, .N)]
    }

    wr_at_opt <- mean(local_rows$win, na.rm = TRUE)
    hit[, proxy_profit := wr_at_opt * (effective_revenue - opt)]
    hit[, uplift_i := proxy_profit - baseline_profit]

    oos_results[[length(oos_results) + 1]] <- data.table(
      rec_id         = rr$rec_id,
      opt_ssp        = opt,
      local_n        = nrow(local_rows),
      local_wr       = wr_at_opt,
      test_n         = nrow(hit),
      baseline_total = sum(hit$baseline_profit),
      proxy_total    = sum(hit$proxy_profit),
      uplift_total   = sum(hit$uplift_i),
      uplift_per_req = mean(hit$uplift_i),
      se_uplift      = sd(hit$uplift_i) / sqrt(nrow(hit)),
      z_val          = ifelse(sd(hit$uplift_i) > 0,
                              mean(hit$uplift_i) / (sd(hit$uplift_i) / sqrt(nrow(hit))),
                              0)
    )
  }
}

oos_dt <- rbindlist(oos_results, use.names = TRUE)
message(sprintf("  OOS 有效验证条目数: %d", nrow(oos_dt)))
message(sprintf("  OOS 总 uplift: %s", comma(round(sum(oos_dt$uplift_total)))))
message(sprintf("  OOS 每请求平均 uplift: %.4f", weighted.mean(oos_dt$uplift_per_req, oos_dt$test_n)))
message(sprintf("  OOS uplift > 0 条目: %d (%.1f%%)",
                sum(oos_dt$uplift_total > 0),
                100 * mean(oos_dt$uplift_total > 0)))

# ── 保存汇总指标 ────────────────────────────────────────────
summary_dt <- data.table(
  output_dir          = OUTPUT_DIR,
  smooth_bw           = SMOOTH_BW,
  baseline_cap        = BASELINE_DEV_CAP,
  stability_threshold = STABILITY_THRESHOLD,
  interior_margin     = INTERIOR_MARGIN,
  hier_k_global       = HIER_K_GLOBAL,
  hier_k_seg          = HIER_K_SEG,
  hier_k_tier         = HIER_K_TIER,
  relax_coverage      = RELAX_COVERAGE,
  use_cross_shrink    = USE_CROSS_DAY_SHRINK,
  use_baseline_cap    = USE_BASELINE_CAP,
  use_interior        = USE_INTERIOR_SAFEGUARD,
  n_lookup            = nrow(lookup_dt),
  n_eval_train        = sum(!is.na(lookup_dt$uplift_total)),
  n_positive_train    = sum(lookup_dt$uplift_total > 0, na.rm = TRUE),
  pct_positive_train  = round(100 * mean(lookup_dt$uplift_total > 0, na.rm = TRUE), 2),
  reported_uplift_train = round(sum(lookup_dt$uplift_total, na.rm = TRUE), 0),
  n_oos               = nrow(oos_dt),
  n_positive_oos      = sum(oos_dt$uplift_total > 0),
  pct_positive_oos    = round(100 * mean(oos_dt$uplift_total > 0), 2),
  total_uplift_oos    = round(sum(oos_dt$uplift_total), 0),
  avg_uplift_per_req_oos = round(weighted.mean(oos_dt$uplift_per_req, oos_dt$test_n), 4),
  pct_interior        = round(100 * stab_diag$pct_interior, 2),
  pct_capped          = round(100 * stab_diag$pct_capped, 2),
  pct_stable          = round(100 * stab_diag$pct_stable, 2),
  pct_moderate        = round(100 * stab_diag$pct_moderate, 2),
  pct_unstable        = round(100 * stab_diag$pct_unstable, 2),
  mean_daily_cv       = round(mean_daily_cv, 4)
)

fwrite(summary_dt, file.path(OUTPUT_DIR, "tune_summary.csv"))
fwrite(oos_dt, file.path(OUTPUT_DIR, "oos_validation.csv"))

message("\n── 汇总 ──────────────────────────────────────────")
print(summary_dt[, .(n_lookup, n_oos, reported_uplift_train, total_uplift_oos,
                     pct_positive_oos, avg_uplift_per_req_oos, pct_capped, pct_unstable)])
message(sprintf("  详细结果 → %s", OUTPUT_DIR))
