# ============================================================
#  ADX ssp_bid 优化  v6
#
#  基于 v5 的稳定性增强版，重点解决 verify_assumptions.R 发现的统计抖动问题：
#
#    1. 多日训练 — 用 dt_0620 + dt_0621 训练，dt_0622 做真实 out-of-time 验证。
#    2. 层次 Beta 收缩 — 全局 → 流量段 → (流量段 × dsp_tier) 三级先验，
#       替代固定 BETA_K。
#    3. 平滑 isotonic 需求曲线 — 在 isotonic 后加小带宽平滑并再强制单调。
#    4. 基线偏离约束 — 推荐价相对当前 ssp_bid 中位数不超过 ±30%。
#    5. 内部最优保护 — 最优价落在历史 ssp_bid 边界 5% 内时，回拉到内部网格。
#    6. 跨天价格稳定性 — 0620/0621 分别求最优价，差异 >25% 时向中位数收缩。
#    7. 保留 v5 的 holdout 行级评估、局部 eff_rev、z 值与可靠性等级。
#
#  利润模型（同 v5）：
#    effective_revenue = dsp_bid * (1 - fandian_ratio)
#    net profit        = effective_revenue - ssp_bid
#
#  流量段维度：
#    SEG = c("dsp_id", "os_label", "pkg_name", "hour_group")
# ============================================================

library(data.table)
library(ggplot2)
library(scales)
library(forcats)
library(parallel)
library(openxlsx)

# 允许外部覆盖训练/验证文件与输出目录
if (!exists("TRAIN_FILES"))     TRAIN_FILES   <- c("dt_0620.csv", "dt_0621.csv")
if (!exists("VALIDATION_FILE")) VALIDATION_FILE <- "dt_0622.csv"
if (!exists("OUTPUT_DIR"))      OUTPUT_DIR    <- "output_all/optimization_v6"

dir.create(OUTPUT_DIR, showWarnings = FALSE, recursive = TRUE)

# ── 超参数 ─────────────────────────────────────────────────
N_DSP_BINS    <- 5     # dsp_bid 分位桶数（外层）
N_SSP_BINS    <- 10    # ssp_bid 子桶数（内层，每个 dsp_tier 内）
MIN_N_CELL    <- 50    # 每格最小样本数
MIN_SEG_N     <- 1000  # 流量段最小样本数
FINE_GRID_N   <- 50    # 曲线寻优的细网格点数
SEED          <- 2024  # 基础随机种子

# V6 新增稳定性超参数
SMOOTH_BW          <- 0.05  # isotonic 后平滑带宽（ssp 范围的倍数，0=不平滑）
BASELINE_DEV_CAP   <- 0.30  # 推荐价相对当前 ssp 中位数的最大偏离
STABILITY_THRESHOLD<- 0.25  # 跨天最优价相对差异阈值
INTERIOR_MARGIN    <- 0.05  # 内部最优安全边界（ssp 范围的 5%）
HIER_K_GLOBAL      <- 20    # 全局先验等效样本量
HIER_K_SEG         <- 10    # segment 先验等效样本量
HIER_K_TIER        <- 5     # (segment × tier) 先验等效样本量

# ── 辅助函数 ────────────────────────────────────────────────

# 按流量段 key 生成确定性种子，保证并行划分可复现
seg_seed <- function(seg_key) {
  abs(sum(utf8ToInt(paste(seg_key, collapse = "|"))) + SEED) %% .Machine$integer.max
}

# 段内按行随机 70/30 切分 train / holdout（仅用于 Step 5 可视化）
split_train_holdout <- function(d, seg_key) {
  n <- nrow(d)
  if (n < MIN_SEG_N) return(list(train = d[0], holdout = d[0]))
  set.seed(seg_seed(seg_key))
  is_holdout <- runif(n) < 0.30
  list(train = d[is_holdout == FALSE], holdout = d[is_holdout == TRUE])
}

# 层次 Beta 收缩：三级先验混合（global / segment / tier）
hierarchical_shrink <- function(wins, n, p_global, p_seg, p_tier,
                                  n_seg, n_tier,
                                  k_global = HIER_K_GLOBAL,
                                  k_seg    = HIER_K_SEG,
                                  k_tier   = HIER_K_TIER) {
  # 精度权重：用 sqrt(支持样本量) 作为各层可靠度代理
  prec_global <- 1
  prec_seg    <- sqrt(pmax(n_seg, 1)) / 10
  prec_tier   <- sqrt(pmax(n_tier, 1)) / 5

  w_sum <- prec_global + prec_seg + prec_tier
  w0 <- prec_global / w_sum
  w1 <- prec_seg    / w_sum
  w2 <- prec_tier   / w_sum

  p_prior <- w0 * p_global + w1 * p_seg + w2 * p_tier

  # 数据越丰富，先验强度越弱
  K_eff <- max(10, 100 / (1 + log1p(n)))

  (wins + p_prior * K_eff) / (n + K_eff)
}

# 平滑 isotonic 曲线 + 强制单调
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

  # 最终单调性强制
  for (i in 2:length(grid_y)) {
    if (grid_y[i] > grid_y[i - 1]) grid_y[i] <- grid_y[i - 1]
  }
  data.table(ssp = grid_x, win_rate = grid_y)
}

# logistic 参数曲线拟合 + 细网格（fallback 到平滑 isotonic）
fit_logistic_curve <- function(ssp_bid_vec, win_vec, ssp_pts, wr_pts,
                               grid = FINE_GRID_N) {
  if (length(ssp_bid_vec) >= 30 &&
      sum(win_vec) >= 5 && sum(!win_vec) >= 5) {
    fit <- tryCatch(
      suppressWarnings(glm(win_vec ~ ssp_bid_vec, family = binomial())),
      error = function(e) NULL
    )
    if (!is.null(fit) && fit$converged &&
        !is.na(unname(coef(fit)[2])) && coef(fit)[2] < 0) {
      lo <- min(ssp_pts); hi <- max(ssp_pts)
      grid_x <- seq(lo, hi, length.out = grid)
      grid_y <- predict(fit, newdata = data.frame(ssp_bid_vec = grid_x),
                        type = "response")
      grid_y <- pmin(pmax(grid_y, 0), 1)
      return(list(curve = data.table(ssp = grid_x, win_rate = grid_y), ok = TRUE))
    }
  }
  list(curve = fit_smoothed_isotonic(ssp_pts, wr_pts, grid), ok = FALSE)
}

# 带基线偏离惩罚的 argmax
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

# 基线偏离硬约束：±BASELINE_DEV_CAP
apply_baseline_cap <- function(opt_ssp, cur_ssp_mid, cap = BASELINE_DEV_CAP) {
  if (cur_ssp_mid <= 0 || is.na(cur_ssp_mid)) return(opt_ssp)
  lower <- cur_ssp_mid * (1 - cap)
  upper <- cur_ssp_mid * (1 + cap)
  pmin(pmax(opt_ssp, lower), upper)
}

# 内部最优保护：边界处回拉到内部网格
interior_safeguard <- function(opt_ssp, grid_ssp, margin = INTERIOR_MARGIN) {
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

# 跨 dsp_tier 单调约束：高 tier 推荐价不低于低 tier
enforce_monotone <- function(d, tier_col = "dsp_bin", price_col = "opt_ssp") {
  if (nrow(d) == 0) return(d)
  setorderv(d, tier_col)
  cum_max <- cummax(d[[price_col]])
  set(d, j = price_col, value = cum_max)
  d[]
}

# 在 holdout/验证集里找最接近 opt_ssp 的 ssp 桶，返回该桶局部信息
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

# 为单天数据构造细胞表（供 cross-day 稳定性与主训练共用）
build_cells <- function(d, dsp_brks, p0_seg = NULL) {
  if (nrow(d) < MIN_SEG_N / 2) return(NULL)

  dsp_brks <- unique(dsp_brks)
  if (length(dsp_brks) < 2) return(NULL)
  d[, dsp_bin := cut(dsp_bid, breaks = dsp_brks, include.lowest = TRUE, labels = FALSE)]
  d[, ssp_bin := {
    brks <- unique(quantile(ssp_bid, probs = seq(0, 1, 1 / N_SSP_BINS), na.rm = TRUE))
    if (length(brks) < 2) NA_integer_
    else as.integer(cut(ssp_bid, breaks = brks, include.lowest = TRUE, labels = FALSE))
  }, by = dsp_bin]

  p0 <- if (is.null(p0_seg)) mean(d$win) else p0_seg

  cells <- d[!is.na(dsp_bin) & !is.na(ssp_bin), .(
    n       = .N,
    wins    = sum(win),
    ssp_mid = as.numeric(median(ssp_bid)),
    eff_rev = mean(effective_revenue[win == TRUE], na.rm = TRUE)
  ), by = .(dsp_bin, ssp_bin)][n >= MIN_N_CELL & !is.na(eff_rev)]
  if (nrow(cells) == 0) return(NULL)
  cells[, win_rate := beta_shrink(wins, n, p0)]
  cells[]
}

# 固定 Beta 收缩（build_cells 内部使用；主流程使用 hierarchical_shrink）
beta_shrink <- function(wins, n, p0, k = 50) {
  (wins + p0 * k) / (n + k)
}

# 对单天 cells 拟合 tier 级别曲线并返回最优点（用于跨天稳定性）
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

# 训练日级别的 cell 聚合（只保留需要的列，供多日 merge）
compute_day_cells <- function(dt_day, elastic_segs, seg_key_cols = SEG) {
  cells_list <- list()
  brks_list <- list()
  for (i in seq_len(nrow(elastic_segs))) {
    seg_i <- elastic_segs[i]
    d <- dt_day[seg_i, on = seg_key_cols, nomatch = NULL]
    if (nrow(d) < MIN_SEG_N / 2) next
    dsp_brks <- unique(quantile(d$dsp_bid, probs = seq(0, 1, 1 / N_DSP_BINS), na.rm = TRUE))
    cells <- build_cells(d, dsp_brks, p0_seg = NULL)
    if (is.null(cells)) next
    cells[, (seg_key_cols) := as.list(seg_i[, ..seg_key_cols])]
    cells_list[[length(cells_list) + 1]] <- cells
    # 用 segment key 字符串作为 breaks 列表名（仅使用 SEG 维度）
    key_str <- do.call(paste, c(seg_i[, ..seg_key_cols], sep = "|"))
    brks_list[[key_str]] <- dsp_brks
  }
  list(
    cells = if (length(cells_list) > 0) rbindlist(cells_list, use.names = TRUE, fill = TRUE) else NULL,
    brks  = brks_list
  )
}

# 合并两个训练日的 dsp_brks：对对应分位点取平均
combine_brks <- function(brks_a, brks_b) {
  keys <- union(names(brks_a), names(brks_b))
  out <- list()
  for (k in keys) {
    a <- brks_a[[k]]
    b <- brks_b[[k]]
    if (is.null(a) && is.null(b)) next
    if (is.null(a)) { out[[k]] <- b; next }
    if (is.null(b)) { out[[k]] <- a; next }
    # 对齐长度：取较短者，按索引平均
    len <- min(length(a), length(b))
    merged <- unique(sort(c(a[seq_len(len)], b[seq_len(len)])))
    out[[k]] <- merged
  }
  out
}

# 根据 cells 的 wins 权重估算 tier 级别当前 ssp 中位数
weighted_median_by_wins <- function(cells, by_col = "dsp_bin", val_col = "ssp_mid", w_col = "wins") {
  cells[, .(cur_ssp_mid = weighted.mean(get(val_col), get(w_col), na.rm = TRUE)), by = by_col]
}

# ════════════════════════════════════════════════════════════
#  数据读取（健壮化，逐日处理以控制内存）
# ════════════════════════════════════════════════════════════

read_one_file <- function(path) {
  message("  Reading ", basename(path), " ...")
  raw_dt <- fread(path, sep = "|", header = FALSE, showProgress = FALSE)

  expected_cols <- c("request_id", "data_hour", "dsp_id", "adsolt_id",
                     "adsolt_type", "app_id", "ssp_bid", "dsp_bid",
                     "pkg_name", "os", "city_id", "brand", "bidfloor_ratio",
                     "fandian_ratio", "ssp_final_price", "dsp_final_price",
                     "if_ssp_cost", "if_dsp_cost", "dsp_bid_price", "label")

  if (ncol(raw_dt) == length(expected_cols) + 1L) {
    first_col <- raw_dt[[1]]
    if (is.numeric(first_col) || is.integer(first_col)) {
      dt <- raw_dt[, -1]
      setnames(dt, expected_cols)
      message("    检测到前导行号列，已自动跳过。")
    } else {
      stop(sprintf("%s: 首列非数字索引", path))
    }
  } else if (ncol(raw_dt) == length(expected_cols)) {
    dt <- raw_dt
    setnames(dt, expected_cols)
  } else {
    stop(sprintf("%s: 列数异常", path))
  }

  dt[, .(request_id, data_hour, dsp_id, pkg_name, os,
         ssp_bid, dsp_bid, fandian_ratio, label)]
}

preprocess <- function(dt, date_label) {
  dt[, win := (label == 1L)]
  dt[, effective_revenue := dsp_bid * (1 - fandian_ratio)]
  dt[, os_label := fcase(
    os == 1L, "Android",
    os == 2L, "iOS",
    default  = "Other"
  )]
  dt[, hour_group := fcase(
    data_hour %between% c(0,  6),  "夜间(0-6)",
    data_hour %between% c(7,  12), "上午(7-12)",
    data_hour %between% c(13, 18), "下午(13-18)",
    default                        = "晚间(19-23)"
  )]
  dt[, data_date := date_label]
  dt[!is.na(ssp_bid) & ssp_bid > 0 &
     !is.na(dsp_bid) & dsp_bid > 0 &
     !is.na(fandian_ratio) &
     !is.na(effective_revenue)]
}

SEG <- c("dsp_id", "os_label", "pkg_name", "hour_group")

# ── 0620：用于诊断、弹性段筛选，并聚合 cells ──
message("── 读取训练日 0620 ───────────────────────────────")
if (!file.exists(TRAIN_FILES[1])) stop(sprintf("训练文件不存在: %s", TRAIN_FILES[1]))
dt <- preprocess(read_one_file(TRAIN_FILES[1]), "0620")
setDT(dt)
setkeyv(dt, SEG)
message(sprintf("  0620 有效记录数: %s", scales::comma(nrow(dt))))

save_plot <- function(p, name, w = 11, h = 6.5) {
  path <- file.path(OUTPUT_DIR, paste0(name, ".png"))
  ggsave(path, p, width = w, height = h, dpi = 150)
  message("  Saved → ", path)
}

theme_adx <- function() {
  theme_minimal(base_size = 12) +
    theme(plot.title    = element_text(face = "bold", size = 14),
          plot.subtitle = element_text(colour = "grey50"),
          legend.position = "bottom")
}


# ════════════════════════════════════════════════════════════
#  Step 1  数据验证（基于 0620 训练数据）
# ════════════════════════════════════════════════════════════
message("\n── Step 1: 数据验证 ──────────────────────────────")

message(sprintf("  0620 整体赢价率: %.2f%%", mean(dt$win) * 100))
message(sprintf("  0620 有效记录数: %s", scales::comma(nrow(dt))))


# ════════════════════════════════════════════════════════════
#  Step 2  输单原因分解
# ════════════════════════════════════════════════════════════
message("\n── Step 2: 输单原因分解 ──────────────────────────")

dt[win == FALSE, loss_type := fcase(
  is.na(dsp_bid) | is.na(ssp_bid) | is.na(fandian_ratio), "C_数据缺失",
  effective_revenue < ssp_bid,                         "A_DSP出价不足",
  effective_revenue >= ssp_bid,                        "B_竞争超价"
)]

loss_summary <- dt[win == FALSE, .(count = .N, pct = .N / sum(!dt$win)),
                   by = loss_type][order(-count)]
loss_summary[, pct := scales::percent(pct, accuracy = 0.1)]
print(loss_summary)

dt[, is_type_b := (win == FALSE & !is.na(dsp_bid) & !is.na(ssp_bid) & !is.na(fandian_ratio) &
                     effective_revenue >= ssp_bid)]
dt[is_type_b == TRUE, opportunity_profit := effective_revenue - ssp_bid]

type_b_seg <- dt[is_type_b == TRUE, .(
  b_count            = .N,
  total_oppty_profit = sum(opportunity_profit, na.rm = TRUE)
), by = SEG]

win_seg <- dt[win == TRUE & !is.na(dsp_bid) & !is.na(ssp_bid) & !is.na(fandian_ratio), .(
  win_count     = .N,
  actual_profit = sum(effective_revenue - ssp_bid, na.rm = TRUE)
), by = SEG]

seg_combined <- merge(win_seg, type_b_seg, by = SEG, all = TRUE)
seg_combined[is.na(actual_profit),      actual_profit      := 0]
seg_combined[is.na(total_oppty_profit), total_oppty_profit := 0]
seg_combined[, oppty_ratio := total_oppty_profit / pmax(actual_profit, 1)]
setorder(seg_combined, -total_oppty_profit)

top20 <- seg_combined[!is.na(pkg_name)][1:min(20, .N)]
top20_long <- melt(
  top20[, .(seg = paste(dsp_id, os_label, substr(pkg_name, 1, 18), hour_group, sep = "|"),
            actual_profit, total_oppty_profit)],
  id.vars = "seg", variable.name = "type", value.name = "profit"
)
p_oppty <- ggplot(top20_long,
                  aes(x = fct_reorder(seg, profit, .fun = sum), y = profit, fill = type)) +
  geom_col(position = "stack") +
  coord_flip() +
  scale_y_continuous(labels = scales::comma) +
  scale_fill_manual(values = c("actual_profit" = "#4285f4",
                               "total_oppty_profit" = "#fbbc04"),
                    labels = c("已实现利润", "类型B机会利润(上界)")) +
  labs(title = "Top 20 流量段：已实现利润 vs 类型B机会利润（上界）",
       subtitle = "注意：Type B 机会利润假设可回收，实为乐观上界",
       x = NULL, y = "利润", fill = NULL) +
  theme_adx()
save_plot(p_oppty, "01_actual_vs_opportunity_profit", h = 8)


# ════════════════════════════════════════════════════════════
#  Step 3  赢价利润分析
# ════════════════════════════════════════════════════════════
message("\n── Step 3: 赢价利润分析 ──────────────────────────")

win_dt <- dt[win == TRUE & !is.na(dsp_bid) & !is.na(ssp_bid) & !is.na(fandian_ratio) &
               dsp_bid > 0 & ssp_bid > 0]
win_dt[, adx_profit := effective_revenue - ssp_bid]
win_dt[, take_rate  := adx_profit / effective_revenue]

message(sprintf("  赢价记录: %s 条", scales::comma(nrow(win_dt))))
message(sprintf("  平均 ADX 利润/次: %.2f", mean(win_dt$adx_profit)))
message(sprintf("  平均抽成率: %.2f%%", mean(win_dt$take_rate) * 100))

p_profit_dist <- ggplot(win_dt[adx_profit <= quantile(adx_profit, 0.99)],
                        aes(adx_profit)) +
  geom_histogram(aes(y = after_stat(density)), bins = 80,
                 fill = "#4285f4", alpha = 0.7) +
  geom_density(colour = "#1a73e8", linewidth = 0.9) +
  geom_vline(xintercept = median(win_dt$adx_profit),
             linetype = "dashed", colour = "#ea4335") +
  scale_x_continuous(labels = scales::comma) +
  labs(title    = "赢价单次 ADX 利润分布（effective_revenue − ssp_bid）",
       subtitle = paste0("中位数: ", round(median(win_dt$adx_profit))),
       x = "ADX 利润", y = "Density") +
  theme_adx()
save_plot(p_profit_dist, "02_win_profit_distribution")


# ════════════════════════════════════════════════════════════
#  Step 4  ssp_bid 自然变动检验
# ════════════════════════════════════════════════════════════
message("\n── Step 4: ssp_bid 自然变动检验 ──────────────────")

ssp_variation <- dt[!is.na(ssp_bid) & ssp_bid > 0, .(
  n_total  = .N,
  win_rate = mean(win),
  ssp_cv   = sd(ssp_bid) / mean(ssp_bid),
  p90_p10  = quantile(ssp_bid, 0.90) / quantile(ssp_bid, 0.10)
), by = SEG][n_total >= MIN_SEG_N][order(-ssp_cv)]

elastic_segs <- ssp_variation[ssp_cv > 0.15 & p90_p10 > 1.5]
message(sprintf("  总流量段: %d，变动充分（CV>0.15）: %d",
                nrow(ssp_variation), nrow(elastic_segs)))


# ════════════════════════════════════════════════════════════
#  Step 5  训练日 cells 聚合（跳过可视化以控制内存）
# ════════════════════════════════════════════════════════════
message("\n── Step 5: 聚合 0620/0621 训练 cells ─────────────")

res_0620 <- compute_day_cells(dt, elastic_segs)
cells_0620 <- res_0620$cells
brks_0620  <- res_0620$brks
rm(dt, res_0620); gc(verbose = FALSE)

message("\n── 读取训练日 0621 并聚合 cells ──────────────────")
if (!file.exists(TRAIN_FILES[2])) stop(sprintf("训练文件不存在: %s", TRAIN_FILES[2]))
dt_day <- preprocess(read_one_file(TRAIN_FILES[2]), "0621")
setDT(dt_day)
setkeyv(dt_day, SEG)
message(sprintf("  0621 有效记录数: %s", scales::comma(nrow(dt_day))))

res_0621 <- compute_day_cells(dt_day, elastic_segs)
cells_0621 <- res_0621$cells
brks_0621  <- res_0621$brks
rm(dt_day, res_0621); gc(verbose = FALSE)

if (is.null(cells_0620) || is.null(cells_0621)) {
  stop("训练日 cells 聚合失败，请检查数据与 MIN_SEG_N 设置。")
}

# 合并两日的 cells
all_cells <- rbindlist(list(cells_0620, cells_0621), use.names = TRUE, fill = TRUE)
all_cells <- all_cells[, .(
  n       = sum(n),
  wins    = sum(wins),
  ssp_mid = weighted.mean(ssp_mid, n),
  eff_rev = weighted.mean(eff_rev, n)
), by = c(SEG, "dsp_bin", "ssp_bin")]

# 合并 dsp_brks
seg_dsp_brks <- combine_brks(brks_0620, brks_0621)

message(sprintf("  0620 cells: %s", scales::comma(nrow(cells_0620))))
message(sprintf("  0621 cells: %s", scales::comma(nrow(cells_0621))))
message(sprintf("  合并后 cells: %s", scales::comma(nrow(all_cells))))

# 读取验证日（真实 out-of-time），保留原始行用于行级评估
message("\n── 读取验证数据 ──────────────────────────────────")
if (!file.exists(VALIDATION_FILE)) stop(sprintf("验证文件不存在: %s", VALIDATION_FILE))
dt_val <- preprocess(read_one_file(VALIDATION_FILE), "0622")
setDT(dt_val)
setkeyv(dt_val, SEG)
message(sprintf("  验证日总有效记录数: %s", scales::comma(nrow(dt_val))))


# ════════════════════════════════════════════════════════════
#  Step 6  全量查找表构建（20+21 训练，22 真实 out-of-time 验证）
# ════════════════════════════════════════════════════════════
message("\n── Step 6: 构建 (流量段 × dsp_tier) 查找表（V6 稳定性约束）──")

n_cores <- max(1L, detectCores() - 1L)
message(sprintf("  使用核心数: %d", n_cores))

# 全局先验，只需计算一次
p_global <- all_cells[, sum(wins) / sum(n)]

all_surfaces <- mclapply(seq_len(nrow(elastic_segs)), function(i) {
  tryCatch({
    setDTthreads(1)
    seg_i <- elastic_segs[i]
    seg_key <- c(seg_i$dsp_id, seg_i$os_label, seg_i$pkg_name, seg_i$hour_group)
    seg_key_str <- paste(seg_key, collapse = "|")

    cells <- all_cells[seg_i, on = SEG, nomatch = NULL]
    if (nrow(cells) < N_DSP_BINS) return(NULL)

    dh <- dt_val[.(seg_i$dsp_id, seg_i$os_label, seg_i$pkg_name, seg_i$hour_group)
                ][!is.na(ssp_bid) & ssp_bid > 0 & !is.na(dsp_bid) & dsp_bid > 0 & !is.na(fandian_ratio)]
    if (nrow(dh) < 200) return(NULL)

    dsp_brks <- seg_dsp_brks[[seg_key_str]]
    if (is.null(dsp_brks) || length(dsp_brks) < 2) return(NULL)

    # 层次先验
    p_seg <- cells[, sum(wins) / sum(n)]
    n_seg <- cells[, sum(n)]

    tier_stats <- cells[, .(n_tier = sum(n), p_tier = sum(wins) / sum(n)), by = dsp_bin]
    cells <- tier_stats[cells, on = .(dsp_bin)]
    cells[, win_rate := hierarchical_shrink(wins, n, p_global, p_seg, p_tier,
                                            n_seg = n_seg, n_tier = n_tier)]

    # ── 跨天稳定性：0620 vs 0621 分别求最优价 ────────────────
    cells_20 <- cells_0620[seg_i, on = SEG, nomatch = NULL]
    cells_21 <- cells_0621[seg_i, on = SEG, nomatch = NULL]

    day_opts <- NULL
    if (!is.null(cells_20) && !is.null(cells_21) &&
        nrow(cells_20) >= 3 && nrow(cells_21) >= 3) {
      opts_20 <- fit_daily_tier_opts(cells_20)
      opts_21 <- fit_daily_tier_opts(cells_21)
      if (!is.null(opts_20) && !is.null(opts_21)) {
        day_opts <- merge(opts_20, opts_21, by = "dsp_bin", suffixes = c("_20", "_21"), all = TRUE)
        day_opts[, rel_diff := abs(opt_ssp_20 - opt_ssp_21) / pmax((opt_ssp_20 + opt_ssp_21) / 2, 1)]
      }
    }

    # 当前 ssp_bid 中位数（按 tier，用 wins 加权近似）
    cur_ssp_mid_tier <- cells[, .(cur_ssp_mid = weighted.mean(ssp_mid, wins, na.rm = TRUE)), by = dsp_bin]

    # ── 每个 dsp_tier 拟合平滑 isotonic 曲线 + V6 稳定性调整 ─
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

      # 1) 内部最优保护
      opt_ssp_adj <- interior_safeguard(opt$opt_ssp, curve_i$ssp)
      interior_adj <- !isTRUE(all.equal(opt_ssp_adj, opt$opt_ssp))

      # 2) 基线偏离约束
      opt_ssp_cap <- apply_baseline_cap(opt_ssp_adj, cur_ssp_mid_i, cap = BASELINE_DEV_CAP)
      baseline_capped <- !isTRUE(all.equal(opt_ssp_cap, opt_ssp_adj))

      # 3) 跨天稳定性收缩
      sw <- 0
      stab_flag <- "stable"
      opt_ssp_final <- opt_ssp_cap
      if (!is.null(day_opts) && tb %in% day_opts$dsp_bin) {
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
        opt_ssp = opt_ssp_final, opt_wr = opt$opt_wr,
        train_n = sum(cc$n), cur_ssp_mid = cur_ssp_mid_i,
        interior_adj = interior_adj, baseline_capped = baseline_capped,
        v6_stability_flag = stab_flag, v6_shrink_weight = sw
      )
    }
    if (length(tier_opt) == 0) return(NULL)
    policy <- rbindlist(tier_opt)

    # 跨 tier 单调约束
    policy <- enforce_monotone(policy, "dsp_bin", "opt_ssp")

    # ── 验证集：评估推荐价的真实提升 ─────────────────────────
    dh[, dsp_bin := cut(dsp_bid, breaks = dsp_brks, include.lowest = TRUE, labels = FALSE)]

    result <- list()
    for (tb in sort(unique(policy$dsp_bin))) {
      pol <- policy[dsp_bin == tb]
      if (nrow(pol) == 0) next
      opt_ssp_i <- pol$opt_ssp

      dh_tb <- dh[dsp_bin == tb]
      if (nrow(dh_tb) < 100) next

      cur_profit <- (dh_tb$effective_revenue - dh_tb$ssp_bid) * as.integer(dh_tb$win)
      cur_profit_req <- mean(cur_profit, na.rm = TRUE)
      cur_wr <- mean(dh_tb$win)
      cur_ssp_mid <- as.numeric(median(dh_tb$ssp_bid[dh_tb$win == TRUE], na.rm = TRUE))

      cc <- cells[dsp_bin == tb][order(ssp_mid)]
      if (nrow(cc) < 3) next
      curve_i <- fit_smoothed_isotonic(cc$ssp_mid, cc$win_rate)
      wr_at_opt <- curve_i[which.min(abs(ssp - opt_ssp_i)), win_rate]
      if (length(wr_at_opt) == 0 || is.na(wr_at_opt)) next

      ssp_brks <- sort(unique(c(cc$ssp_mid)))
      local_stats <- local_bucket_stats(dh_tb, ssp_brks, opt_ssp_i)
      if (is.null(local_stats)) next
      eff_rev_h <- local_stats$eff_rev
      if (is.na(eff_rev_h)) next

      proxy_opt_profit <- wr_at_opt * (dh_tb$effective_revenue - opt_ssp_i)
      uplift_i <- proxy_opt_profit - cur_profit

      opt_profit_req <- mean(proxy_opt_profit, na.rm = TRUE)
      uplift_req     <- mean(uplift_i, na.rm = TRUE)
      se_uplift      <- sd(uplift_i, na.rm = TRUE) / sqrt(nrow(dh_tb))
      z_val          <- if (se_uplift > 0) uplift_req / se_uplift else 0
      n_h            <- nrow(dh_tb)

      result[[length(result) + 1]] <- data.table(
        dsp_id     = seg_i$dsp_id,
        os_label   = seg_i$os_label,
        pkg_name   = seg_i$pkg_name,
        hour_group = seg_i$hour_group,
        dsp_bin    = tb,
        dsp_lo     = min(dh_tb$dsp_bid),
        dsp_hi     = max(dh_tb$dsp_bid),
        eff_rev    = eff_rev_h,
        local_ssp_mid = local_stats$ssp_mid,
        local_n    = local_stats$n,
        n_train    = pol$train_n,
        n_holdout  = n_h,
        cur_ssp_mid    = cur_ssp_mid,
        opt_ssp        = opt_ssp_i,
        cur_wr         = cur_wr,
        wr_at_opt      = wr_at_opt,
        cur_profit_req = cur_profit_req,
        opt_profit_req = opt_profit_req,
        uplift_req     = uplift_req,
        se_uplift      = se_uplift,
        z_val          = z_val,
        uplift_total   = uplift_req * n_h,
        interior_adj   = pol$interior_adj,
        baseline_capped = pol$baseline_capped,
        v6_stability_flag = pol$v6_stability_flag,
        v6_shrink_weight  = pol$v6_shrink_weight
      )
    }
    if (length(result) == 0) return(NULL)
    out <- rbindlist(result)
    out[uplift_total > 0]
  }, error = function(e) {
    message(sprintf("  ERROR in segment %d (%s): %s", i,
                    paste(seg_key, collapse = "|"), conditionMessage(e)))
    return(NULL)
  })
}, mc.cores = n_cores)

lookup_dt <- rbindlist(all_surfaces, fill = TRUE)

# 可靠性等级：z>2 可靠，1~2 谨慎，<1 不可信
lookup_dt[, reliability := fcase(
  z_val >= 2,         "可靠",
  z_val >= 1,         "谨慎",
  default             = "不可信"
)]
setorder(lookup_dt, -uplift_total)
message(sprintf("  查找表条目数: %d  (流量段 × dsp_tier)", nrow(lookup_dt)))

# V6 稳定性诊断
stab_diag <- lookup_dt[, .(
  n = .N,
  pct_interior = mean(interior_adj),
  pct_capped   = mean(baseline_capped),
  pct_stable   = mean(v6_stability_flag == "stable"),
  pct_moderate = mean(v6_stability_flag == "moderate"),
  pct_unstable = mean(v6_stability_flag == "unstable")
)]
message("\n  V6 稳定性诊断：")
print(stab_diag)


# ════════════════════════════════════════════════════════════
#  Step 7  推荐输出
# ════════════════════════════════════════════════════════════
message("\n── Step 7: 推荐输出 ──────────────────────────────")

recommend <- lookup_dt[, .(
  dsp_id,
  os_label,
  pkg_name,
  hour_group,
  dsp_tier          = dsp_bin,
  dsp_bid_范围      = paste0("[", round(dsp_lo), ", ", round(dsp_hi), "]"),
  当前ssp_bid       = round(cur_ssp_mid, 1),
  最优ssp_bid       = round(opt_ssp, 1),
  n_train           = n_train,
  n_holdout         = n_holdout,
  局部ssp_mid       = round(local_ssp_mid, 1),
  局部样本量        = local_n,
  局部eff_rev       = round(eff_rev, 1),
  当前赢价率        = scales::percent(cur_wr, accuracy = 0.1),
  最优期望赢价率    = scales::percent(wr_at_opt, accuracy = 0.1),
  当前实现利润_req  = round(cur_profit_req, 2),
  最优实现利润_req  = round(opt_profit_req, 2),
  holdout提升_req   = round(uplift_req, 2),
  holdout提升_总量  = round(uplift_total, 0),
  提升se            = round(se_uplift, 2),
  提升z值           = round(z_val, 2),
  可靠性等级        = reliability,
  v6_stability_flag = v6_stability_flag,
  v6_shrink_weight  = round(v6_shrink_weight, 2),
  v6_interior_adjusted = interior_adj,
  v6_baseline_capped   = baseline_capped
)]

message("  推荐查找表 Top 30：")
print(head(recommend, 30))
fwrite(recommend, file.path(OUTPUT_DIR, "lookup_table_v6.csv"))

# 气泡图：横轴 holdout 提升/req，纵轴提升总量，颜色=可靠性
p_bubble <- ggplot(
  lookup_dt[1:min(100, .N)],
  aes(x = uplift_req, y = uplift_total, size = n_holdout, colour = reliability)
) +
  geom_point(alpha = 0.7) +
  geom_hline(yintercept = median(lookup_dt$uplift_total, na.rm = TRUE),
             linetype = "dashed", colour = "grey60") +
  geom_vline(xintercept = 0, colour = "grey80") +
  scale_x_continuous(labels = scales::comma) +
  scale_y_continuous(labels = scales::comma) +
  scale_size_continuous(range = c(2, 10), labels = scales::comma) +
  scale_colour_manual(values = c("可靠" = "#34a853", "谨慎" = "#fbbc04",
                                 "不可信" = "#ea4335")) +
  labs(title    = "v6 调价推荐气泡图（22 号 out-of-time 实测提升）",
       subtitle = "绿色=可靠(z>2)、黄色=谨慎、红色=不可信(z<1)；右上绿色 = 优先放量",
       x = "利润提升/次", y = "利润提升总量",
       size = "验证样本量", colour = "可靠性") +
  theme_adx()
save_plot(p_bubble, "05_v6_recommend_bubble", w = 11, h = 7)

write.xlsx(recommend, file = file.path(OUTPUT_DIR, "recommend.xlsx"))
message(sprintf("  查找表已写入 → %s", file.path(OUTPUT_DIR, "lookup_table_v6.csv")))


# ════════════════════════════════════════════════════════════
#  Step 8  可靠性诊断报告
# ════════════════════════════════════════════════════════════
message("\n── Step 8: 可靠性诊断 ────────────────────────────")

diag_dt <- lookup_dt[, .(
  seg = paste(dsp_id, os_label, substr(pkg_name, 1, 16), hour_group, sep = "|"),
  dsp_bin, n_train, n_holdout,
  调价幅度 = round(opt_ssp - cur_ssp_mid, 1),
  调价比   = round(opt_ssp / pmax(cur_ssp_mid, 1), 2),
  uplift_req, z_val, reliability,
  v6_stability_flag, v6_shrink_weight, interior_adj, baseline_capped
)]
fwrite(diag_dt, file.path(OUTPUT_DIR, "diagnostics.csv"))

p_diag <- ggplot(lookup_dt,
                 aes(x = z_val, y = uplift_total, size = n_holdout)) +
  geom_point(aes(colour = reliability), alpha = 0.7) +
  geom_vline(xintercept = c(1, 2), linetype = "dashed",
             colour = c("grey70", "#ea4335")) +
  scale_x_continuous(breaks = seq(-2, 10, by = 1)) +
  scale_y_continuous(labels = scales::comma) +
  scale_size_continuous(range = c(1, 8), labels = scales::comma) +
  scale_colour_manual(values = c("可靠" = "#34a853", "谨慎" = "#fbbc04",
                                 "不可信" = "#ea4335")) +
  annotate("text", x = 2.3, y = max(lookup_dt$uplift_total, na.rm = TRUE) * 0.9,
           label = "z=2 可靠线", colour = "#ea4335", hjust = 0, size = 3.5) +
  labs(title    = "v6 可靠性诊断：22 号提升量 vs 统计显著性",
       subtitle = "建议仅对 z>2（绿色）条目放量；z<1（红色）多为小样本噪声",
       x = "提升 z 值", y = "22 号利润提升总量",
       size = "验证样本量", colour = "可靠性") +
  theme_adx()
save_plot(p_diag, "06_diagnostics", w = 11, h = 7)

# 终端汇总
rel_summary <- lookup_dt[, .(条目数 = .N,
                             平均holdout样本量 = round(mean(n_holdout)),
                             总提升量 = round(sum(uplift_total))),
                         by = reliability][order(-reliability)]
setnames(rel_summary, "reliability", "可靠性")
print(rel_summary)

total_uplift_reliable <- lookup_dt[reliability == "可靠", sum(uplift_total)]
total_uplift_all      <- lookup_dt[, sum(uplift_total)]
message(sprintf("\n  预期总利润增量（仅可靠条目 z>2）: %s", scales::comma(round(total_uplift_reliable))))
message(sprintf("  预期总利润增量（全部条目，含不可信）: %s", scales::comma(round(total_uplift_all))))
message(sprintf("  其中 %.0f%% 的提升量来自 z>2 的可靠条目 —— 建议仅对这部分放量。",
                100 * total_uplift_reliable / pmax(total_uplift_all, 1)))
message("\n✅ v6 优化分析完毕 → ", OUTPUT_DIR)
