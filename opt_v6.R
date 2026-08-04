# ============================================================
#  V6 后处理稳定化：在 0621 训练推荐基础上，加入跨天稳定性约束。
#
#  思路：
#    1. 用 0621 的 cells 按 V5 方法（isotonic + Beta k=50）拟合基准推荐价；
#    2. 对每个 (segment, dsp_tier) 分别用 0620 和 0621 的 cells
#       再求出每日最优价；
#    3. 若两日最优价差异 > STABILITY_THRESHOLD，向中位数收缩；
#    4. 可选基线偏离 cap 与跨 tier 单调约束；
#    5. 在 0622 上做 out-of-time 反事实验证。
#
#  流量段维度 SEG 已加入 fandian_ratio，便于线上直接按返点比例匹配。
# ============================================================

library(data.table)
library(scales)
library(parallel)

# ── 可调整超参数 ────────────────────────────────────────────
STABILITY_THRESHOLD  <- 0.35
BASELINE_DEV_CAP     <- 0.75
USE_BASELINE_CAP     <- TRUE
USE_CROSS_TIER_MONO  <- TRUE
BETA_K               <- 50

OUTPUT_DIR <- "output_all/optimization_v6"
args <- commandArgs(trailingOnly = TRUE)
if (length(args) >= 1) STABILITY_THRESHOLD <- as.numeric(args[1])
if (length(args) >= 2) BASELINE_DEV_CAP    <- as.numeric(args[2])
if (length(args) >= 3) OUTPUT_DIR          <- args[3]

dir.create(OUTPUT_DIR, showWarnings = FALSE, recursive = TRUE)

SEG <- c("dsp_id", "os_label", "pkg_name", "hour_group", "fandian_ratio")
FINE_GRID_N <- 50
LOCAL_BAND  <- 0.10
MIN_LOCAL_N <- 30L

# ── 加载缓存 ────────────────────────────────────────────────
cache_path <- "output_all/optimization_v6/.cache/v6_data_cache.rds"
cache <- readRDS(cache_path)

dt_val       <- cache$dt_val
cells_0620   <- cache$cells_0620
cells_0621   <- cache$cells_0621
elastic_segs <- cache$elastic_segs
SEG          <- cache$SEG   # 与缓存保持一致（含 fandian_ratio）

rm(cache); invisible(gc(verbose = FALSE))

# ── V5 风格曲线拟合与 argmax ────────────────────────────────
fit_isotonic_v5 <- function(ssp_pts, wr_pts, grid = FINE_GRID_N) {
  ord <- order(ssp_pts)
  x <- ssp_pts[ord]; y <- wr_pts[ord]
  iso <- isoreg(x, y)
  lo <- x[1]; hi <- x[length(x)]
  if (lo >= hi) return(data.table(ssp = x, win_rate = pmin(pmax(y, 0), 1)))
  grid_x <- seq(lo, hi, length.out = grid)
  grid_y <- approx(x, iso$yf, xout = grid_x, method = "constant", f = 0, rule = 2)$y
  data.table(ssp = grid_x, win_rate = pmin(pmax(grid_y, 0), 1))
}

beta_shrink <- function(wins, n, p0, k = BETA_K) {
  (wins + p0 * k) / (n + k)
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

# 用 0621 cells 构造 V5 风格的基准推荐表（含 fandian_ratio 维度）
compute_base_recommendations <- function(train_cells) {
  setDT(train_cells)
  train_cells <- train_cells[order(dsp_id, os_label, pkg_name, hour_group, fandian_ratio, dsp_bin, ssp_mid)]

  seg_keys <- unique(train_cells[, ..SEG])
  policy_list <- list()

  for (i in seq_len(nrow(seg_keys))) {
    seg_i <- seg_keys[i]
    cc_seg <- train_cells[seg_i, on = SEG, nomatch = NULL]
    if (nrow(cc_seg) == 0) next

    p0 <- cc_seg[, sum(wins) / sum(n)]
    cc_seg[, win_rate := beta_shrink(wins, n, p0)]

    tier_opt <- list()
    for (tb in sort(unique(cc_seg$dsp_bin))) {
      cc <- cc_seg[dsp_bin == tb][order(ssp_mid)]
      if (nrow(cc) < 3) next
      eff_rev <- mean(cc$eff_rev, na.rm = TRUE)
      if (is.na(eff_rev)) next
      curve_i <- fit_isotonic_v5(cc$ssp_mid, cc$win_rate)
      opt <- argmax_profit(curve_i, eff_rev)

      # 当前 ssp_bid 中位数：用 cell 样本量加权
      cur_ssp_mid <- as.numeric(median(rep(cc$ssp_mid, times = pmax(cc$n, 1L))))

      tier_opt[[as.character(tb)]] <- data.table(
        dsp_bin = tb, eff_rev = eff_rev,
        opt_ssp = opt$opt_ssp, opt_wr = opt$opt_wr,
        train_n = sum(cc$n), dsp_lo = min(cc$dsp_lo, na.rm = TRUE),
        dsp_hi = max(cc$dsp_hi, na.rm = TRUE), cur_ssp_mid = cur_ssp_mid
      )
    }
    if (length(tier_opt) == 0) next

    policy <- rbindlist(tier_opt)
    policy <- enforce_monotone(policy, "dsp_bin", "opt_ssp")
    policy[, (SEG) := as.list(seg_i[, ..SEG])]
    policy_list[[length(policy_list) + 1]] <- policy
  }

  rec <- rbindlist(policy_list, fill = TRUE)
  rec[, wr_at_opt := opt_wr]
  rec[, dsp_bid_范围 := paste0("[", round(dsp_lo), ", ", round(dsp_hi), "]")]
  rec[]
}

# ── 构造 0621 基准推荐表 ────────────────────────────────────
message("── 用 0621 cells 构造基准推荐表 ──────────────────")
base <- compute_base_recommendations(cells_0621)
setnames(base, "opt_ssp", "opt_ssp_v5")
setnames(base, "dsp_bin", "dsp_tier")
setkeyv(base, SEG)
message(sprintf("  基准推荐条目: %d", nrow(base)))

# 对单日 cells 计算每个 tier 的 V5 最优价
fit_daily_opts <- function(cells_day, seg_i) {
  if (is.null(cells_day) || nrow(cells_day) == 0) return(NULL)
  cc_seg <- cells_day[seg_i, on = SEG, nomatch = NULL]
  if (nrow(cc_seg) == 0) return(NULL)
  p0 <- cc_seg[, sum(wins) / sum(n)]
  cc_seg[, win_rate := beta_shrink(wins, n, p0)]

  opts <- list()
  for (tb in sort(unique(cc_seg$dsp_bin))) {
    cc <- cc_seg[dsp_bin == tb][order(ssp_mid)]
    if (nrow(cc) < 3) next
    eff_rev <- mean(cc$eff_rev, na.rm = TRUE)
    if (is.na(eff_rev)) next
    curve_i <- fit_isotonic_v5(cc$ssp_mid, cc$win_rate)
    opt <- argmax_profit(curve_i, eff_rev)
    opts[[as.character(tb)]] <- data.table(dsp_bin = tb, opt_ssp_day = opt$opt_ssp)
  }
  if (length(opts) == 0) return(NULL)
  rbindlist(opts)
}

# ── 计算每日最优价并合并 ────────────────────────────────────
message("── 计算 0620/0621 每日最优价 ─────────────────────")

setkeyv(base, SEG)
seg_keys <- unique(base[, ..SEG])

all_pol <- mclapply(seq_len(nrow(seg_keys)), function(i) {
  tryCatch({
    setDTthreads(1)
    seg_i <- seg_keys[i]

    base_sub <- base[seg_i, on = SEG, nomatch = NULL]
    if (nrow(base_sub) == 0) return(NULL)

    opts_20 <- fit_daily_opts(cells_0620, seg_i)
    opts_21 <- fit_daily_opts(cells_0621, seg_i)

    base_sub <- base_sub[, c(SEG, "dsp_tier", "dsp_bid_范围",
                             "dsp_lo", "dsp_hi", "cur_ssp_mid", "opt_ssp_v5"), with = FALSE]

    if (!is.null(opts_20)) {
      setnames(opts_20, "opt_ssp_day", "opt_ssp_20")
      base_sub <- merge(base_sub, opts_20[, .(dsp_bin, opt_ssp_20)],
                         by.x = "dsp_tier", by.y = "dsp_bin", all.x = TRUE)
    } else {
      base_sub[, opt_ssp_20 := NA_real_]
    }

    if (!is.null(opts_21)) {
      setnames(opts_21, "opt_ssp_day", "opt_ssp_21")
      base_sub <- merge(base_sub, opts_21[, .(dsp_bin, opt_ssp_21)],
                         by.x = "dsp_tier", by.y = "dsp_bin", all.x = TRUE)
    } else {
      base_sub[, opt_ssp_21 := NA_real_]
    }

    base_sub[]
  }, error = function(e) {
    message(sprintf("  ERROR segment %d: %s", i, conditionMessage(e)))
    NULL
  })
}, mc.cores = max(1L, detectCores() - 1L))

pol <- rbindlist(all_pol, fill = TRUE)
message(sprintf("  基准条目: %d", nrow(pol)))

# ── 应用稳定性约束 ──────────────────────────────────────────
message("\n── 应用 V6 稳定性约束 ────────────────────────────")

pol[, opt_ssp := opt_ssp_v5]
pol[, v6_shrink_weight := 0.0]
pol[, v6_stability_flag := "stable"]

# 只对同时有两日最优价的 tier 做收缩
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

# 合并回 pol
pol[has_both, on = c(SEG, "dsp_tier"),
    `:=`(opt_ssp = i.opt_ssp,
         v6_shrink_weight = i.v6_shrink_weight,
         v6_stability_flag = i.v6_stability_flag)]

# 基线偏离 cap
pol[, v6_baseline_capped := FALSE]
if (USE_BASELINE_CAP) {
  pol[!is.na(cur_ssp_mid) & cur_ssp_mid > 0, capped := pmin(pmax(opt_ssp,
      cur_ssp_mid * (1 - BASELINE_DEV_CAP)), cur_ssp_mid * (1 + BASELINE_DEV_CAP))]
  pol[, v6_baseline_capped := !is.na(capped) & abs(capped - opt_ssp) > 1e-6]
  pol[!is.na(capped), opt_ssp := capped]
  pol[, capped := NULL]
}

# 跨 tier 单调约束
if (USE_CROSS_TIER_MONO) {
  pol[, opt_ssp_orig := opt_ssp]
  pol <- pol[order(dsp_tier)]
  pol[, opt_ssp := cummax(opt_ssp_orig), by = SEG]
  pol[, opt_ssp_orig := NULL]
}

# 稳定性诊断
stab_diag <- pol[, .(
  n = .N,
  pct_stable   = mean(v6_stability_flag == "stable"),
  pct_moderate = mean(v6_stability_flag == "moderate"),
  pct_unstable = mean(v6_stability_flag == "unstable"),
  pct_capped   = mean(v6_baseline_capped)
)]
print(stab_diag)

# 跨天变异
daily_cv <- pol[!is.na(opt_ssp_20) & !is.na(opt_ssp_21), .(
  cv = sd(c(opt_ssp_20, opt_ssp_21)) / pmax(mean(c(opt_ssp_20, opt_ssp_21)), 1)
), by = SEG]
message(sprintf("  跨天最优价 mean CV (by segment): %.3f", mean(daily_cv$cv)))

# ── 输出新查找表（基础列，后续合并 OOS 指标）───────────────
lookup_out <- pol[, .(
  rec_id = .I,
  dsp_id, os_label, pkg_name, hour_group, fandian_ratio,
  dsp_tier,
  dsp_bid_范围,
  当前ssp_bid = round(cur_ssp_mid, 1),
  最优ssp_bid = round(opt_ssp, 1),
  v6_stability_flag,
  v6_shrink_weight,
  v6_baseline_capped
)]

# ── Out-of-time 验证 ────────────────────────────────────────
message("\n── Out-of-time 反事实验证（0622）──────────────────")

rec_eval <- pol[, .(rec_id = .I, dsp_id, os_label, pkg_name, hour_group, fandian_ratio,
                     dsp_lo, dsp_hi, opt_ssp)]
rec_eval <- rec_eval[!is.na(dsp_lo) & !is.na(dsp_hi) & !is.na(opt_ssp)]

seg_keys_eval <- unique(rec_eval[, ..SEG])
oos_results <- list()

for (i in seq_len(nrow(seg_keys_eval))) {
  seg_row <- seg_keys_eval[i]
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

    se_u <- sd(hit$uplift_i) / sqrt(nrow(hit))
    oos_results[[length(oos_results) + 1]] <- data.table(
      rec_id = rr$rec_id,
      uplift_total = sum(hit$uplift_i),
      uplift_per_req = mean(hit$uplift_i),
      se_uplift = se_u,
      z_val = if (se_u > 0) mean(hit$uplift_i) / se_u else 0,
      test_n = nrow(hit)
    )
  }
}

oos_dt <- rbindlist(oos_results, use.names = TRUE)

# 合并 OOS 指标并输出与 V5 validate 脚本兼容的查找表
if (nrow(oos_dt) > 0) {
  oos_sub <- oos_dt[, .(rec_id, uplift_total, uplift_per_req, se_uplift, z_val, test_n)]
  setkey(lookup_out, rec_id)
  setkey(oos_sub, rec_id)
  lookup_out <- oos_sub[lookup_out]
} else {
  warning("OOS 反事实验证未匹配到任何有效条目，OOS 指标将留空")
  lookup_out[, `:=`(uplift_total = NA_real_, uplift_per_req = NA_real_,
                    se_uplift = NA_real_, z_val = NA_real_, test_n = 0L)]
}

lookup_out[, `:=`(
  n_train = NA_integer_,
  n_holdout = test_n,
  局部ssp_mid = NA_real_,
  局部样本量 = NA_integer_,
  局部eff_rev = NA_real_,
  当前赢价率 = NA_real_,
  最优期望赢价率 = NA_real_,
  当前实现利润_req = NA_real_,
  最优实现利润_req = NA_real_,
  holdout提升_req = round(uplift_per_req, 4),
  holdout提升_总量 = scales::comma(round(uplift_total, 0)),
  提升se = round(se_uplift, 2),
  提升z值 = round(z_val, 2),
  可靠性等级 = fcase(z_val >= 2, "可靠",
                    z_val >= 1, "谨慎",
                    default = "不可信")
)]

out_cols <- c(SEG, "dsp_tier",
              "dsp_bid_范围", "当前ssp_bid", "最优ssp_bid", "n_train", "n_holdout",
              "局部ssp_mid", "局部样本量", "局部eff_rev", "当前赢价率", "最优期望赢价率",
              "当前实现利润_req", "最优实现利润_req", "holdout提升_req", "holdout提升_总量",
              "提升se", "提升z值", "可靠性等级",
              "v6_stability_flag", "v6_shrink_weight", "v6_baseline_capped")
fwrite(lookup_out[, ..out_cols], file.path(OUTPUT_DIR, "lookup_table_v6.csv"))
message(sprintf("\n  查找表已写入 → %s", file.path(OUTPUT_DIR, "lookup_table_v6.csv")))
message(sprintf("  OOS 有效条目: %d", nrow(oos_dt)))
message(sprintf("  OOS 总 uplift: %s", comma(round(sum(oos_dt$uplift_total)))))
message(sprintf("  OOS 每请求 uplift: %.4f", weighted.mean(oos_dt$uplift_per_req, oos_dt$test_n)))
message(sprintf("  OOS uplift > 0 比例: %.1f%%", 100 * mean(oos_dt$uplift_total > 0)))

summary_dt <- data.table(
  output_dir = OUTPUT_DIR,
  stability_threshold = STABILITY_THRESHOLD,
  baseline_cap = BASELINE_DEV_CAP,
  n_lookup = nrow(pol),
  n_oos = nrow(oos_dt),
  total_uplift_oos = round(sum(oos_dt$uplift_total), 0),
  avg_uplift_per_req_oos = round(weighted.mean(oos_dt$uplift_per_req, oos_dt$test_n), 4),
  pct_positive_oos = round(100 * mean(oos_dt$uplift_total > 0), 2),
  pct_stable = round(100 * stab_diag$pct_stable, 2),
  pct_moderate = round(100 * stab_diag$pct_moderate, 2),
  pct_unstable = round(100 * stab_diag$pct_unstable, 2),
  pct_capped = round(100 * stab_diag$pct_capped, 2)
)

fwrite(summary_dt, file.path(OUTPUT_DIR, "post_summary.csv"))
message("\n── 汇总 ──────────────────────────────────────────")
print(summary_dt)
message(sprintf("  详细结果 → %s", OUTPUT_DIR))
