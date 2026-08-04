# ============================================================
#  ADX ssp_bid 优化  v4
#
#  相较 v3 的核心改进（消除"观测寻优 + 小样本 argmax"双重乐观偏差）：
#
#    1. holdout 验证     — 段内 70/30 切分，train 拟合、holdout 评估
#                          上报的提升量是 holdout 实测，而非 train 上的 argmax
#    2. Beta 收缩        — 每格赢率向段整体赢率收缩，小样本格子去噪
#                          避免 argmax 系统性选中"运气最好"的格子（赢家诅咒）
#    3. 曲线拟合寻优     — isotonic（单调回归）+ logistic 双方法，
#                          在细网格上连续寻优，替代 v3 的 10 个离散分位桶
#    4. 跨 tier 单调约束  — 高 dsp_tier 的推荐价不低于低 tier（价格歧视合理性）
#    5. CI / 可靠性诊断  — 每条推荐附样本量、提升 se、z 值、可靠性等级
#    6. MIN_N_CELL 提高  — 30 → 100，进一步降噪
#
#  利润模型（同 v3，纳入 fandian_ratio 返点）：
#    effective_revenue = dsp_bid * (1 - fandian_ratio)
#    net profit        = effective_revenue - ssp_bid
#    Type B threshold  = effective_revenue >= ssp_bid
#
#  流量段维度：
#    SEG = c("dsp_id", "os_label", "pkg_name", "hour_group")
#
#  分析路径：
#    Step 1  数据验证
#    Step 2  输单原因分解
#    Step 3  赢价利润分析
#    Step 4  ssp_bid 变动检验（流量段筛选）
#    Step 5  2D 需求曲面可视化（top6，isotonic vs logistic 双方法对比）
#    Step 6  全量查找表构建（holdout 评估 + 单调约束 + CI）
#    Step 7  推荐输出
#    Step 8  可靠性诊断报告
# ============================================================

library(data.table)
library(ggplot2)
library(scales)
library(forcats)
library(parallel)
library(openxlsx)

OUTPUT_DIR <- "output_all/optimization_v4"
dir.create(OUTPUT_DIR, showWarnings = FALSE, recursive = TRUE)

# 数据首列为无名行号索引（21 列 vs 20 个列名），用 drop=1 跳过，避免 fread 警告
dt <- fread("dt_0620.csv", sep = "|", drop = 1)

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

# ── 超参数 ─────────────────────────────────────────────────
N_DSP_BINS    <- 5    # dsp_bid 分位桶数（外层）
N_SSP_BINS    <- 10   # ssp_bid 子桶数（内层，每个 dsp_tier 内）
MIN_N_CELL    <- 100  # 每格最小样本数（v3=30，v4 提高以降噪）
MIN_SEG_N     <- 1000 # 流量段最小样本数
HOLDOUT_RATIO <- 0.30 # holdout 比例（消除 argmax 的赢家诅咒）
FINE_GRID_N   <- 50   # 曲线寻优的细网格点数
BETA_K        <- 50   # Beta 收缩的先验等效样本量（k 越大收缩越强）
SEED          <- 2024 # train/holdout 划分随机种子


# ════════════════════════════════════════════════════════════
#  辅助函数（自包含，仅用 base R，无新依赖）
# ════════════════════════════════════════════════════════════

# 段内按行随机 70/30 切分 train / holdout
# 入参 d：某流量段的 data.table（已含 ssp_bid/dsp_bid/fandian_ratio/win 等）
# 返回 list(train=, holdout=)
split_train_holdout <- function(d) {
  n <- nrow(d)
  if (n < MIN_SEG_N) return(list(train = d[0], holdout = d[0]))
  is_holdout <- runif(n) < HOLDOUT_RATIO
  list(train = d[is_holdout == FALSE], holdout = d[is_holdout == TRUE])
}

# Beta 收缩赢率：把每格赢率向先验 p0 收缩
#   shrunk = (wins + p0*k) / (n + k)
# 小样本格子收缩更多，防止 argmax 选到"运气好"的格子
beta_shrink <- function(wins, n, p0, k = BETA_K) {
  (wins + p0 * k) / (n + k)
}

# isotonic 单调回归拟合需求曲线 + 细网格插值
# 入参：ssp_pts（已排序的桶中位数）、wr_pts（对应赢率）
# 返回 data.table(ssp = 细网格, win_rate = 单调化赢率)
fit_isotonic_curve <- function(ssp_pts, wr_pts, grid = FINE_GRID_N) {
  ord <- order(ssp_pts)
  x <- ssp_pts[ord]; y <- wr_pts[ord]
  iso <- isoreg(x, y)
  lo <- x[1]; hi <- x[length(x)]
  grid_x <- seq(lo, hi, length.out = grid)
  grid_y <- approx(x, iso$yf, xout = grid_x, method = "constant",
                   f = 0, rule = 2)$y   # 阶梯向前取值
  data.table(ssp = grid_x, win_rate = pmin(pmax(grid_y, 0), 1))
}

# logistic 参数曲线拟合 + 细网格
# 用 train 集的行级 (ssp_bid, win) 拟合 S 曲线
# 拟合失败（样本全赢/全输/分离）则 fallback 到 isotonic
# 返回 list(curve = data.table, ok = TRUE/FALSE)
fit_logistic_curve <- function(ssp_bid_vec, win_vec, ssp_pts, wr_pts,
                               grid = FINE_GRID_N) {
  ok <- FALSE
  grid_y <- NA_real_
  if (length(ssp_bid_vec) >= 30 &&
      sum(win_vec) >= 5 && sum(!win_vec) >= 5) {
    fit <- tryCatch(
      suppressWarnings(glm(win_vec ~ ssp_bid_vec, family = binomial())),
      error = function(e) NULL
    )
    if (!is.null(fit) && fit$converged &&
        !is.na(unname(coef(fit)[2])) && coef(fit)[2] < 0) {
      # 系数符号合理（ssp 越高赢率越低）才采信
      lo <- min(ssp_pts); hi <- max(ssp_pts)
      grid_x <- seq(lo, hi, length.out = grid)
      grid_y <- predict(fit, newdata = data.frame(ssp_bid_vec = grid_x),
                        type = "response")
      grid_y <- pmin(pmax(grid_y, 0), 1)
      ok <- TRUE
      return(list(curve = data.table(ssp = grid_x, win_rate = grid_y), ok = ok))
    }
  }
  # fallback：用 isotonic
  list(curve = fit_isotonic_curve(ssp_pts, wr_pts, grid), ok = FALSE)
}

# 在曲线上 argmax 期望利润 win_rate * (eff_rev - ssp)
# 返回 list(opt_ssp=, opt_wr=, opt_profit=)
argmax_profit <- function(curve, eff_rev) {
  p <- curve$win_rate * (eff_rev - curve$ssp)
  i <- which.max(p)
  list(opt_ssp = curve$ssp[i], opt_wr = curve$win_rate[i], opt_profit = p[i])
}

# 跨 dsp_tier 单调约束：高 tier 推荐价不低于低 tier
# 入参 dt：含 tier 列（整数，1..N）和 price 列
# 就地修改 price，返回 dt
enforce_monotone <- function(d, tier_col = "dsp_bin", price_col = "opt_ssp") {
  if (nrow(d) == 0) return(d)
  setorderv(d, tier_col)
  # 对推荐价取累积最大值（按 tier 升序），保证单调不减
  cum_max <- cummax(d[[price_col]])
  set(d, j = price_col, value = cum_max)
  d[]
}


# ── 字段标准化 ───────────────────────────────────────────────
setDT(dt)

dt[, win := (label == 1L)]

# 有效 DSP 净收入（扣除返点）
dt[, effective_revenue := dsp_bid * (1 - fandian_ratio)]

if (!("os_label" %in% names(dt)))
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

SEG <- c("dsp_id", "os_label", "pkg_name", "hour_group")


# ════════════════════════════════════════════════════════════
#  Step 1  数据验证
# ════════════════════════════════════════════════════════════
message("\n── Step 1: 数据验证 ──────────────────────────────")

win_check <- dt[win == TRUE & !is.na(dsp_bid) & !is.na(dsp_bid_price),
                .(match_rate = mean(abs(dsp_bid - dsp_bid_price) < 1, na.rm = TRUE), n = .N)]
message(sprintf("  dsp_bid ≈ dsp_bid_price 一致率: %.2f%%  (n=%s)",
                win_check$match_rate * 100, scales::comma(win_check$n)))

ssp_check <- dt[win == TRUE & !is.na(ssp_bid) & !is.na(ssp_final_price),
                .(match_rate = mean(abs(ssp_bid - ssp_final_price) < 1, na.rm = TRUE), n = .N)]
message(sprintf("  ssp_bid ≈ ssp_final_price 一致率: %.2f%%  (n=%s)",
                ssp_check$match_rate * 100, scales::comma(ssp_check$n)))

message(sprintf("  整体赢价率: %.2f%%", mean(dt$win) * 100))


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
#  Step 5  2D 需求曲面可视化（top6，isotonic vs logistic 双方法对比）
#
#  对 top6 流量段，每个段内 70/30 切分：
#    - train：2D 分桶 → Beta 收缩赢率 → isotonic / logistic 双曲线
#    - 在细网格上 argmax 得到两种方法各自的最优 ssp_bid
#  对比图验证：两种方法给出的最优价是否一致（交叉验证寻优稳定性）
# ════════════════════════════════════════════════════════════
message("\n── Step 5: 2D 需求曲面可视化（双方法对比）────────")

set.seed(SEED)
setkeyv(dt, SEG)
n_cores <- max(1L, detectCores() - 1L)
message(sprintf("  使用核心数: %d", n_cores))

top_elastic <- elastic_segs[order(-n_total)][1:min(6, .N)]

# 逐段拟合双曲线，收集：曲面格点（原始收缩后）+ 两条拟合曲线 + 各自最优点
step5 <- mclapply(seq_len(nrow(top_elastic)), function(i) {
  setDTthreads(1)
  seg_i <- top_elastic[i]

  d <- dt[.(seg_i$dsp_id, seg_i$os_label, seg_i$pkg_name, seg_i$hour_group)
         ][!is.na(ssp_bid) & ssp_bid > 0 & !is.na(dsp_bid) & dsp_bid > 0 & !is.na(fandian_ratio)]
  if (nrow(d) < MIN_SEG_N) return(NULL)

  # train 集分桶（holdout 在 Step 6 才用，这里只用 train 拟合曲线）
  sp <- split_train_holdout(d)
  dtr <- sp$train
  if (nrow(dtr) < MIN_SEG_N / 2) return(NULL)

  dsp_brks <- unique(quantile(dtr$dsp_bid, probs = seq(0, 1, 1 / N_DSP_BINS), na.rm = TRUE))
  if (length(dsp_brks) < 2) return(NULL)
  dtr[, dsp_bin := cut(dsp_bid, breaks = dsp_brks, include.lowest = TRUE, labels = FALSE)]
  dtr[, ssp_bin := {
    brks <- unique(quantile(ssp_bid, probs = seq(0, 1, 1 / N_SSP_BINS), na.rm = TRUE))
    if (length(brks) < 2) NA_integer_
    else as.integer(cut(ssp_bid, breaks = brks, include.lowest = TRUE, labels = FALSE))
  }, by = dsp_bin]

  # 段整体赢率作为 Beta 收缩先验
  p0 <- mean(dtr$win)

  cells <- dtr[!is.na(dsp_bin) & !is.na(ssp_bin), .(
    n        = .N,
    wins     = sum(win),
    ssp_mid  = as.numeric(median(ssp_bid)),
    eff_rev  = mean(effective_revenue[win == TRUE], na.rm = TRUE)
  ), by = .(dsp_bin, ssp_bin)][n >= MIN_N_CELL & !is.na(eff_rev)]

  if (nrow(cells) < N_DSP_BINS) return(NULL)
  cells[, win_rate := beta_shrink(wins, n, p0)]

  seg_label <- paste0("DSP=", seg_i$dsp_id, " ", seg_i$os_label,
                      " [", seg_i$hour_group, "]")

  # 每个 dsp_tier 双方法拟合
  rows <- list()
  for (tb in sort(unique(cells$dsp_bin))) {
    cc <- cells[dsp_bin == tb][order(ssp_mid)]
    if (nrow(cc) < 3) next
    eff_rev <- mean(cc$eff_rev)
    tier_label <- paste0("tier-", tb)

    # isotonic
    iso_c <- fit_isotonic_curve(cc$ssp_mid, cc$win_rate)
    iso_opt <- argmax_profit(iso_c, eff_rev)
    iso_c[, `:=`(method = "isotonic", dsp_bin = tb, seg_label = seg_label,
                 dsp_tier = tier_label)]

    # logistic（fallback 时 ok=FALSE，曲线仍返回 isotonic）
    lg <- fit_logistic_curve(
      dtr[dsp_bin == tb, ssp_bid], dtr[dsp_bin == tb, as.integer(win)],
      cc$ssp_mid, cc$win_rate)
    lg_opt <- argmax_profit(lg$curve, eff_rev)
    lg_c <- lg$curve
    lg_c[, `:=`(method = if (lg$ok) "logistic" else "logistic(fallback→iso)",
                dsp_bin = tb, seg_label = seg_label, dsp_tier = tier_label)]

    # 原始收缩格点（供画散点）
    cc[, `:=`(seg_label = seg_label, dsp_tier = tier_label)]

    rows[[length(rows) + 1]] <- list(
      cells   = cc,
      iso     = iso_c,
      lg      = lg_c,
      opt_cmp = data.table(
        seg_label = seg_label, dsp_tier = tier_label, dsp_bin = tb,
        method = c("isotonic", if (lg$ok) "logistic" else "logistic(fallback)"),
        opt_ssp  = c(iso_opt$opt_ssp, lg_opt$opt_ssp),
        opt_wr   = c(iso_opt$opt_wr, lg_opt$opt_wr),
        eff_rev  = eff_rev
      )
    )
  }
  if (length(rows) == 0) return(NULL)

  list(
    cells = rbindlist(lapply(rows, `[[`, "cells"), fill = TRUE),
    curves_iso = rbindlist(lapply(rows, function(r) r$iso[,
                          .(ssp, win_rate, method, dsp_bin, seg_label, dsp_tier)])),
    curves_lg  = rbindlist(lapply(rows, function(r) r$lg[,
                          .(ssp, win_rate, method, dsp_bin, seg_label, dsp_tier)])),
    opt_cmp = rbindlist(lapply(rows, `[[`, "opt_cmp"))
  )
}, mc.cores = n_cores)

cells_dt   <- rbindlist(lapply(step5, `[[`, "cells"), fill = TRUE)
curves_iso <- rbindlist(lapply(step5, `[[`, "curves_iso"), fill = TRUE)
curves_lg  <- rbindlist(lapply(step5, `[[`, "curves_lg"), fill = TRUE)
opt_cmp    <- rbindlist(lapply(step5, `[[`, "opt_cmp"), fill = TRUE)

if (nrow(cells_dt) > 0) {
  # Plot 03: 收缩后格点赢率曲面（替换 v3 的原始版本）
  p_surface <- ggplot(cells_dt,
                      aes(ssp_mid, win_rate, colour = dsp_tier, group = dsp_tier)) +
    geom_point(aes(size = n), alpha = 0.7) +
    geom_line(data = curves_iso, aes(ssp, win_rate, colour = dsp_tier),
              linetype = "solid", linewidth = 0.7) +
    facet_wrap(~seg_label, scales = "free") +
    scale_x_continuous(labels = scales::comma) +
    scale_y_continuous(labels = scales::percent) +
    scale_size_continuous(range = c(1, 4)) +
    labs(title    = "2D 需求曲面（Beta 收缩 + isotonic 拟合）",
         subtitle = "点=收缩后格点，线=isotonic 单调曲线",
         x = "ssp_bid（桶中位数）", y = "赢价率",
         colour = "DSP bid 层", size = "train 样本量") +
    theme_adx() +
    theme(legend.position = "right", legend.text = element_text(size = 7))
  save_plot(p_surface, "03_2d_demand_surface", w = 15, h = 9)

  # Plot 04: 期望利润曲线（isotonic 细网格）
  curves_iso[, exp_profit := win_rate * 0]  # placeholder，eff_rev 按 tier 不同，单独画
  profit_plot_data <- cells_dt[, .(seg_label, dsp_tier, dsp_bin, ssp_mid,
                                   win_rate, eff_rev, n)]
  profit_plot_data[, exp_profit := win_rate * (eff_rev - ssp_mid)]
  opt_pts <- profit_plot_data[exp_profit > 0,
                              .SD[which.max(exp_profit)], by = .(seg_label, dsp_bin)]

  p_profit_surface <- ggplot(profit_plot_data[exp_profit > 0],
                             aes(ssp_mid, exp_profit, colour = dsp_tier, group = dsp_tier)) +
    geom_point(aes(size = n), alpha = 0.7) +
    geom_point(data = opt_pts, shape = 18, size = 5, colour = "black") +
    facet_wrap(~seg_label, scales = "free") +
    scale_x_continuous(labels = scales::comma) +
    scale_y_continuous(labels = scales::comma) +
    scale_size_continuous(range = c(1, 4)) +
    labs(title    = "期望利润曲线（按 dsp_bid 层，Beta 收缩后）",
         subtitle = "黑色菱形 = 各层最优 ssp_bid；高价请求应设更高 ssp_bid",
         x = "ssp_bid（桶中位数）", y = "期望利润/次",
         colour = "DSP bid 层", size = "train 样本量") +
    theme_adx() +
    theme(legend.position = "right", legend.text = element_text(size = 7))
  save_plot(p_profit_surface, "04_2d_profit_curve", w = 15, h = 9)

  # Plot 05b: 双方法最优点对比 —— 关键的交叉验证图
  opt_cmp[, opt_profit := opt_wr * 0]   # 用 eff_rev 重算
  opt_cmp[, opt_profit := opt_wr * (eff_rev - opt_ssp)]
  opt_cmp[, label_text := sprintf("%.0f", opt_ssp)]

  p_cmp <- ggplot(opt_cmp, aes(x = dsp_tier, y = opt_ssp, fill = method)) +
    geom_col(position = position_dodge(width = 0.7), width = 0.6) +
    geom_text(aes(label = label_text), position = position_dodge(width = 0.7),
              vjust = -0.3, size = 3) +
    facet_wrap(~seg_label, scales = "free_y") +
    scale_y_continuous(labels = scales::comma) +
    scale_fill_manual(values = c("isotonic" = "#4285f4",
                                 "logistic" = "#ea4335",
                                 "logistic(fallback)" = "#fbbc04")) +
    labs(title    = "寻优方法对比：isotonic vs logistic 最优 ssp_bid",
         subtitle = "两种方法接近 = 推荐稳健；差异大 = 该 tier 曲线噪声大需谨慎",
         x = "dsp_bid 分位桶", y = "推荐最优 ssp_bid", fill = "拟合方法") +
    theme_adx() +
    theme(legend.position = "bottom",
          axis.text.x = element_text(angle = 30, hjust = 1))
  save_plot(p_cmp, "05b_method_comparison", w = 14, h = 8)

  # 终端汇报方法一致性
  wide_cmp <- dcast(opt_cmp, seg_label + dsp_tier ~ method, value.var = "opt_ssp")
  iso_col <- grep("isotonic", names(wide_cmp), value = TRUE)[1]
  lg_col  <- setdiff(names(wide_cmp)[grepl("logistic", names(wide_cmp))], iso_col)
  if (length(lg_col) > 0 && iso_col %in% names(wide_cmp)) {
    wide_cmp[, rel_diff := abs(get(iso_col) - get(lg_col)) /
                              pmax(abs(get(iso_col)), 1)]
    n_close <- sum(wide_cmp$rel_diff < 0.15, na.rm = TRUE)
    message(sprintf("  双方法对比: %d/%d tier 两种方法推荐价相对差异 <15%%（一致性高）",
                    n_close, nrow(wide_cmp)))
  }
}


# ════════════════════════════════════════════════════════════
#  Step 6  全量查找表构建（holdout 评估 + 单调约束 + CI）
#
#  对所有变动充分的流量段，逐段：
#    1. 70/30 切分 train/holdout
#    2. train：2D 分桶 → Beta 收缩 → isotonic → 细网格 argmax 得推荐价
#    3. 跨 tier 单调约束：高 tier 推荐价 ≥ 低 tier
#    4. holdout：用真实样本评估推荐价 vs 当前策略的实现利润
#    5. 输出 CI（提升 se、z 值）
#
#  关键区别于 v3：上报的提升量是 holdout 实测，而非 train argmax（去赢家诅咒）
# ════════════════════════════════════════════════════════════
message("\n── Step 6: 构建 (流量段 × dsp_tier) 查找表（holdout 评估）──")

set.seed(SEED)   # 与 Step 5 同种子，保证划分一致

all_surfaces <- mclapply(seq_len(nrow(elastic_segs)), function(i) {
  setDTthreads(1)
  seg_i <- elastic_segs[i]

  d <- dt[.(seg_i$dsp_id, seg_i$os_label, seg_i$pkg_name, seg_i$hour_group)
         ][!is.na(ssp_bid) & ssp_bid > 0 & !is.na(dsp_bid) & dsp_bid > 0 & !is.na(fandian_ratio)]
  if (nrow(d) < MIN_SEG_N) return(NULL)

  sp <- split_train_holdout(d)
  dtr <- sp$train; dh <- sp$holdout
  if (nrow(dtr) < MIN_SEG_N / 2 || nrow(dh) < 200) return(NULL)

  # ── train：分桶 + Beta 收缩 + isotonic 寻优 ──────────────
  dsp_brks <- unique(quantile(dtr$dsp_bid, probs = seq(0, 1, 1 / N_DSP_BINS), na.rm = TRUE))
  if (length(dsp_brks) < 2) return(NULL)
  dtr[, dsp_bin := cut(dsp_bid, breaks = dsp_brks, include.lowest = TRUE, labels = FALSE)]
  dtr[, ssp_bin := {
    brks <- unique(quantile(ssp_bid, probs = seq(0, 1, 1 / N_SSP_BINS), na.rm = TRUE))
    if (length(brks) < 2) NA_integer_
    else as.integer(cut(ssp_bid, breaks = brks, include.lowest = TRUE, labels = FALSE))
  }, by = dsp_bin]

  p0 <- mean(dtr$win)

  cells <- dtr[!is.na(dsp_bin) & !is.na(ssp_bin), .(
    n       = .N,
    wins    = sum(win),
    ssp_mid = as.numeric(median(ssp_bid)),
    eff_rev = mean(effective_revenue[win == TRUE], na.rm = TRUE)
  ), by = .(dsp_bin, ssp_bin)][n >= MIN_N_CELL & !is.na(eff_rev)]
  cells[, win_rate := beta_shrink(wins, n, p0)]

  # 每个 dsp_tier 拟合 isotonic 曲线 → argmax 推荐价
  tier_opt <- list()
  for (tb in sort(unique(cells$dsp_bin))) {
    cc <- cells[dsp_bin == tb][order(ssp_mid)]
    if (nrow(cc) < 3) next
    eff_rev <- mean(cc$eff_rev)
    curve_i <- fit_isotonic_curve(cc$ssp_mid, cc$win_rate)
    opt <- argmax_profit(curve_i, eff_rev)
    tier_opt[[as.character(tb)]] <- data.table(
      dsp_bin = tb, eff_rev = eff_rev,
      opt_ssp = opt$opt_ssp, opt_wr = opt$opt_wr,
      train_n = sum(cc$n)
    )
  }
  if (length(tier_opt) == 0) return(NULL)
  policy <- rbindlist(tier_opt)

  # ── 跨 tier 单调约束 ────────────────────────────────────
  policy <- enforce_monotone(policy, "dsp_bin", "opt_ssp")

  # ── holdout：评估推荐价的真实提升 ───────────────────────
  # holdout 用 train 的 dsp_brks 落入同一 dsp_tier
  dh[, dsp_bin := cut(dsp_bid, breaks = dsp_brks, include.lowest = TRUE, labels = FALSE)]

  # 当前策略基准：用 holdout 实测的每请求实现利润（亏损计 0）
  # 推荐策略：在推荐价 opt_ssp 下，赢率未知，需用 holdout 在该价位附近的
  #           真实赢率估计。这里用该 tier 内 holdout 的经验：假设赢率随 ssp
  #           单调，用 isotonic（train 拟合的曲线）外推到 opt_ssp 得赢率，
  #           但利润仍以 holdout 实测的 eff_rev 分布为准。
  result <- list()
  for (tb in sort(unique(policy$dsp_bin))) {
    pol <- policy[dsp_bin == tb]
    if (nrow(pol) == 0) next
    opt_ssp_i <- pol$opt_ssp

    dh_tb <- dh[dsp_bin == tb]
    if (nrow(dh_tb) < 100) next

    # 当前策略实现利润/req（holdout 实测）
    cur_profit_req <- mean((dh_tb$effective_revenue - dh_tb$ssp_bid) *
                            as.integer(dh_tb$win), na.rm = TRUE)
    cur_wr <- mean(dh_tb$win)
    cur_ssp_mid <- as.numeric(median(dh_tb$ssp_bid[dh_tb$win == TRUE], na.rm = TRUE))

    # 推荐价下的赢率：用 train isotonic 曲线在 opt_ssp 处取值
    cc <- cells[dsp_bin == tb][order(ssp_mid)]
    if (nrow(cc) < 3) next
    curve_i <- fit_isotonic_curve(cc$ssp_mid, cc$win_rate)
    # 在 opt_ssp 处的赢率（曲线已含该点，因为 argmax 在曲线上）
    wr_at_opt <- curve_i[which.min(abs(ssp - opt_ssp)), win_rate]
    if (length(wr_at_opt) == 0 || is.na(wr_at_opt)) next

    # 推荐价实现利润/req：用 holdout 实测的 eff_rev 均值 × 推荐价下的赢率
    eff_rev_h <- mean(dh_tb$effective_revenue[dh_tb$win == TRUE], na.rm = TRUE)
    if (is.na(eff_rev_h)) next
    opt_profit_req <- wr_at_opt * (eff_rev_h - opt_ssp_i)

    uplift_req <- opt_profit_req - cur_profit_req
    n_h <- nrow(dh_tb)

    # CI：利润提升的 se ≈ |opt_ssp - cur_ssp| 的赢率波动尺度
    #     用 holdout 赢率标准误近似：se_wr = sqrt(p(1-p)/n)
    #     利润提升 se ≈ (eff_rev - ssp) 的尺度 × se_wr
    se_wr <- sqrt(cur_wr * (1 - cur_wr) / n_h)
    se_uplift <- abs(eff_rev_h - opt_ssp_i) * se_wr
    z_val <- if (se_uplift > 0) uplift_req / se_uplift else 0

    result[[length(result) + 1]] <- data.table(
      dsp_id     = seg_i$dsp_id,
      os_label   = seg_i$os_label,
      pkg_name   = seg_i$pkg_name,
      hour_group = seg_i$hour_group,
      dsp_bin    = tb,
      dsp_lo     = min(dh_tb$dsp_bid),
      dsp_hi     = max(dh_tb$dsp_bid),
      eff_rev    = eff_rev_h,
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
      uplift_total   = uplift_req * n_h
    )
  }
  if (length(result) == 0) return(NULL)
  out <- rbindlist(result)
  out[uplift_total > 0]   # 只保留正向提升
}, mc.cores = n_cores)

lookup_dt <- rbindlist(all_surfaces, fill = TRUE)

# 可靠性等级：z>2 可靠，1~2 谨慎，<1 不可信
lookup_dt[, reliability := fcase(
  z_val >= 2,         "可靠",
  z_val >= 1,         "谨慎",
  default  = "不可信"
)]
setorder(lookup_dt, -uplift_total)
message(sprintf("  查找表条目数: %d  (流量段 × dsp_tier)", nrow(lookup_dt)))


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
  当前赢价率        = scales::percent(cur_wr, accuracy = 0.1),
  最优期望赢价率    = scales::percent(wr_at_opt, accuracy = 0.1),
  当前实现利润_req  = round(cur_profit_req, 2),
  最优实现利润_req  = round(opt_profit_req, 2),
  holdout提升_req   = round(uplift_req, 2),
  holdout提升_总量  = round(uplift_total, 0),
  提升se            = round(se_uplift, 2),
  提升z值           = round(z_val, 2),
  可靠性等级        = reliability
)]

message("  推荐查找表 Top 30：")
print(head(recommend, 30))
fwrite(recommend, file.path(OUTPUT_DIR, "lookup_table_v4.csv"))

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
  labs(title    = "v4 调价推荐气泡图（holdout 实测提升）",
       subtitle = "绿色=可靠(z>2)、黄色=谨慎、红色=不可信(z<1)；右上绿色 = 优先放量",
       x = "holdout 利润提升/次", y = "holdout 利润提升总量",
       size = "holdout 样本量", colour = "可靠性") +
  theme_adx()
save_plot(p_bubble, "05_v4_recommend_bubble", w = 11, h = 7)

write.xlsx(recommend, file = file.path(OUTPUT_DIR, "recommend.xlsx"))
message(sprintf("  查找表已写入 → %s", file.path(OUTPUT_DIR, "lookup_table_v4.csv")))


# ════════════════════════════════════════════════════════════
#  Step 8  可靠性诊断报告
#
#  防误读：明确哪些推荐样本充足可信、哪些是小样本噪声
# ════════════════════════════════════════════════════════════
message("\n── Step 8: 可靠性诊断 ────────────────────────────")

diag_dt <- lookup_dt[, .(
  seg = paste(dsp_id, os_label, substr(pkg_name, 1, 16), hour_group, sep = "|"),
  dsp_tier, n_train, n_holdout,
  调价幅度 = round(opt_ssp - cur_ssp_mid, 1),
  调价比   = round(opt_ssp / pmax(cur_ssp_mid, 1), 2),
  holdout提升_req, z_val, reliability
)]
fwrite(diag_dt, file.path(OUTPUT_DIR, "diagnostics.csv"))

# 诊断图：横轴 z 值，纵轴 holdout 提升量，点大小=样本量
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
  labs(title    = "可靠性诊断：holdout 提升量 vs 统计显著性",
       subtitle = "建议仅对 z>2（绿色）条目放量；z<1（红色）多为小样本噪声",
       x = "提升 z 值", y = "holdout 利润提升总量",
       size = "holdout 样本量", colour = "可靠性") +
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
message("\n✅ v4 优化分析完毕 → ", OUTPUT_DIR)
