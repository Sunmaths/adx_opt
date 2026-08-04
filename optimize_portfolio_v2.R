# ============================================================
#  Segment-level 组合优化 v2：有界响应 + 拉格朗日对偶
#
#  设计目标：
#    - 只在观测到的价格区间内优化，不做无依据外推；
#    - 全局利润约束，允许单 segment 亏损；
#    - 通过 safety_buffer 吸收模型误差；
#    - 输出可直接用于 make_prod_table_portfolio_v2.R 的绝对推荐价。
#
#  用法：
#    Rscript optimize_portfolio_v2.R \
#      [dsp_id] [profit_metric] [profit_floor] [safety_buffer] [n_grid]
#
#  参数：
#    dsp_id         : 默认 616
#    profit_metric  : bid_bid 或 final_final，默认 bid_bid
#    profit_floor   : 全局最低总利润（默认 0）
#    safety_buffer  : 利润安全余量（默认 100）
#    n_grid         : 每 segment 网格点数（默认 21）
#
#  输出：
#    output_all/online_effect/portfolio_v2_<metric>_sb<sb>_g<grid>_dsp<dsp_id>/
#      - portfolio_recommendations.csv
#      - portfolio_train_summary.csv
#      - portfolio_test_summary.csv
#      - portfolio_action_distribution.csv
# ============================================================

library(data.table)

args <- commandArgs(trailingOnly = TRUE)
DSP_ID         <- if (length(args) >= 1) args[1] else "616"
PROFIT_METRIC  <- if (length(args) >= 2) args[2] else "bid_bid"
PROFIT_FLOOR   <- if (length(args) >= 3) as.numeric(args[3]) else 0
SAFETY_BUFFER  <- if (length(args) >= 4) as.numeric(args[4]) else 100
N_GRID         <- if (length(args) >= 5) as.integer(args[5]) else 21L

if (!PROFIT_METRIC %in% c("bid_bid", "final_final")) {
  stop("profit_metric 必须是 bid_bid 或 final_final")
}

TRAIN_DATES <- c("20260728", "20260731")
TEST_DATES  <- c("20260801")

TRADE_DIR <- file.path(
  "output_all/online_effect",
  paste0("segment_tradeoff_train_", paste(TRAIN_DATES, collapse = "_"),
         "_test_", paste(TEST_DATES, collapse = "_"), "_dsp", DSP_ID)
)

OUTPUT_DIR <- file.path(
  "output_all/online_effect",
  paste0("portfolio_v2_", PROFIT_METRIC,
         "_floor", PROFIT_FLOOR,
         "_sb", SAFETY_BUFFER,
         "_g", N_GRID,
         "_dsp", DSP_ID)
)
dir.create(OUTPUT_DIR, showWarnings = FALSE, recursive = TRUE)

seg_cols <- c("dsp_id", "os_label", "pkg_name", "hour_group", "fandian_ratio", "dsp_lo", "dsp_hi")
mono_keys <- c("dsp_id", "os_label", "pkg_name", "hour_group", "fandian_ratio")

# ── 读取训练/测试 trade-off ───────────────────────────────────
train <- fread(file.path(TRADE_DIR, "segment_tradeoff_train.csv"), encoding = "UTF-8")
test  <- fread(file.path(TRADE_DIR, "segment_tradeoff_test.csv"),  encoding = "UTF-8")

# 选择口径
pick_metric <- function(dt) {
  if (PROFIT_METRIC == "bid_bid") {
    dt[, pi0 := profit_per_req_bid_bid_control]
    dt[, pi1 := profit_per_req_bid_bid_treatment]
    dt[, r0 := revenue_per_req_bid_bid_control]
    dt[, r1 := revenue_per_req_bid_bid_treatment]
  } else {
    dt[, pi0 := profit_per_req_final_final_control]
    dt[, pi1 := profit_per_req_final_final_treatment]
    dt[, r0 := revenue_per_req_final_final_control]
    dt[, r1 := revenue_per_req_final_final_treatment]
  }
  dt[, p0 := avg_ssp_bid_control]
  dt[, p1 := avg_ssp_bid_treatment]
  dt[, w0 := win_rate_control]
  dt[, w1 := win_rate_treatment]
  dt[, n_req := (requests_control + requests_treatment) / 2]
  dt
}

train <- pick_metric(train)
test  <- pick_metric(test)

# ── 只优化有双桶观测的 segment ───────────────────────────────
opt_dt <- train[!is.na(p0) & !is.na(p1) & p0 > 0 & p1 > 0]

# 数值型 key 对齐
num_key_cols <- c("dsp_id", "fandian_ratio", "dsp_lo", "dsp_hi")
for (col in num_key_cols) {
  opt_dt[, (col) := as.numeric(get(col))]
}

# ── 每个 segment 在观测凸包内建网格 ───────────────────────────
# 价格响应：在 [p_lo, p_hi] 内线性地插值 win_rate 与 revenue；
# 区间外则 clip 到最近观测点，避免外推。
N <- nrow(opt_dt)
price_grid  <- matrix(NA_real_, nrow = N, ncol = N_GRID)
revenue_grid <- matrix(NA_real_, nrow = N, ncol = N_GRID)
profit_grid  <- matrix(NA_real_, nrow = N, ncol = N_GRID)
winrate_grid <- matrix(NA_real_, nrow = N, ncol = N_GRID)

for (i in seq_len(N)) {
  # 用 opt_dt[i, col] 取标量，避免 data.table 单行子集的 $ 行为不一致
  p_a <- opt_dt[i, p0]; w_a <- opt_dt[i, w0]; r_a <- opt_dt[i, r0]
  p_b <- opt_dt[i, p1]; w_b <- opt_dt[i, w1]; r_b <- opt_dt[i, r1]

  p_lo <- min(p_a, p_b, na.rm = TRUE)
  p_hi <- max(p_a, p_b, na.rm = TRUE)
  if (p_lo == p_hi) {
    pg <- rep(p_lo, N_GRID)
  } else {
    pg <- seq(p_lo, p_hi, length.out = N_GRID)
  }

  # 线性插值：alpha = 0 对应 p1（treatment），alpha = 1 对应 p0（control）
  # pg 被限制在 [p_lo, p_hi] = [min(p0,p1), max(p0,p1)] 内，因此 alpha 在 [0,1] 之间。
  if (p_a != p_b) {
    alpha <- (pg - p_b) / (p_a - p_b)
  } else {
    alpha <- rep(0, length(pg))
  }
  w_interp <- w_b + alpha * (w_a - w_b)
  r_interp <- r_b + alpha * (r_a - r_b)

  # 边界 sanity
  w_interp <- pmin(pmax(w_interp, 0), 1)
  r_interp <- pmax(r_interp, 0)
  pi_interp <- r_interp - pg * w_interp

  price_grid[i, ]  <- pg
  winrate_grid[i, ] <- w_interp
  revenue_grid[i, ] <- r_interp
  profit_grid[i, ]  <- pi_interp
}

# 观测凸包边界与端点指标，用于后续报告和单调性重算
opt_dt[, p_lo := pmin(p0, p1)]
opt_dt[, p_hi := pmax(p0, p1)]
opt_dt[, w_lo := ifelse(p0 < p1, w0, w1)]
opt_dt[, w_hi := ifelse(p0 < p1, w1, w0)]
opt_dt[, r_lo := ifelse(p0 < p1, r0, r1)]
opt_dt[, r_hi := ifelse(p0 < p1, r1, r0)]

# ── 拉格朗日对偶求解 ─────────────────────────────────────────
# 对每个 lambda，每个 segment 选使 revenue + lambda*profit 最大的价格
solve_lambda <- function(lambda) {
  score <- revenue_grid + lambda * profit_grid
  best_idx <- max.col(score, ties.method = "first")
  cbind(
    rec_price      = price_grid[  cbind(seq_len(N), best_idx)],
    rec_win_rate   = winrate_grid[cbind(seq_len(N), best_idx)],
    rec_revenue    = revenue_grid[cbind(seq_len(N), best_idx)],
    rec_profit     = profit_grid[ cbind(seq_len(N), best_idx)]
  )
}

total_profit <- function(lambda) {
  res <- solve_lambda(lambda)
  sum(opt_dt$n_req * res[, "rec_profit"], na.rm = TRUE)
}

target_profit <- PROFIT_FLOOR + SAFETY_BUFFER

lambda_low  <- 0
res0 <- solve_lambda(0)
profit_at_0 <- sum(opt_dt$n_req * res0[, "rec_profit"], na.rm = TRUE)

if (profit_at_0 >= target_profit) {
  best_lambda <- 0
  message(sprintf("lambda=0 已满足利润约束（利润 %.2f >= 目标 %.2f）", profit_at_0, target_profit))
} else {
  # 找上界：不断翻倍 lambda 直到满足约束
  lambda_high <- 1
  iter <- 0
  while (total_profit(lambda_high) < target_profit && iter < 30) {
    lambda_high <- lambda_high * 2
    iter <- iter + 1
  }
  if (total_profit(lambda_high) < target_profit) {
    stop(sprintf("即使 lambda=%.0f 也无法满足利润目标 %.2f", lambda_high, target_profit))
  }
  # 二分搜索：找刚好满足约束的最小 lambda
  for (iter in seq_len(50)) {
    lambda_mid <- (lambda_low + lambda_high) / 2
    if (total_profit(lambda_mid) >= target_profit) {
      lambda_high <- lambda_mid
    } else {
      lambda_low <- lambda_mid
    }
    if (lambda_high - lambda_low < 1e-6) break
  }
  best_lambda <- lambda_high
  message(sprintf("找到 lambda=%.6f，总利润 %.2f", best_lambda, total_profit(best_lambda)))
}

opt_res <- solve_lambda(best_lambda)
opt_dt[, rec_price      := opt_res[, "rec_price"]]
opt_dt[, rec_win_rate   := opt_res[, "rec_win_rate"]]
opt_dt[, rec_revenue    := opt_res[, "rec_revenue"]]
opt_dt[, rec_profit     := opt_res[, "rec_profit"]]

# ── 跨 dsp_tier 单调性后处理 ──────────────────────────────────
# 三个候选：不调整 / mono_up / mono_down
recompute_metrics <- function(price_vec) {
  # 在观测凸包内重新插值；超出凸包则 clip
  p_lo <- opt_dt$p_lo
  p_hi <- opt_dt$p_hi
  w_lo <- ifelse(opt_dt$p0 < opt_dt$p1, opt_dt$w0, opt_dt$w1)
  w_hi <- ifelse(opt_dt$p0 < opt_dt$p1, opt_dt$w1, opt_dt$w0)
  r_lo <- ifelse(opt_dt$p0 < opt_dt$p1, opt_dt$r0, opt_dt$r1)
  r_hi <- ifelse(opt_dt$p0 < opt_dt$p1, opt_dt$r1, opt_dt$r0)

  alpha <- ifelse(p_hi > p_lo,
                  pmin(pmax((price_vec - p_lo) / (p_hi - p_lo), 0), 1),
                  0)
  wr <- w_lo + alpha * (w_hi - w_lo)
  rev <- r_lo + alpha * (r_hi - r_lo)
  wr <- pmin(pmax(wr, 0), 1)
  rev <- pmax(rev, 0)
  prof <- rev - price_vec * wr
  list(
    total_profit  = sum(opt_dt$n_req * prof, na.rm = TRUE),
    total_revenue = sum(opt_dt$n_req * rev, na.rm = TRUE)
  )
}

opt_dt[, row_id := .I]
opt_dt[, rec_price_final := rec_price]

# mono_up：按 dsp_lo 升序，cummax
mono_up_dt <- opt_dt[, .(row_id = .I, rec_price_mono_up = {
  x <- rec_price
  for (k in 2:length(x)) x[k] <- max(x[k], x[k-1], na.rm = TRUE)
  x
}), by = mono_keys]
# mono_down：按 dsp_lo 降序，cummin
mono_down_dt <- opt_dt[, .(row_id = .I, rec_price_mono_down = {
  x <- rec_price
  for (k in (length(x)-1):1) x[k] <- min(x[k], x[k+1], na.rm = TRUE)
  x
}), by = mono_keys]

opt_dt <- merge(opt_dt, mono_up_dt[, .(row_id, rec_price_mono_up)], by = "row_id", all.x = TRUE)
opt_dt <- merge(opt_dt, mono_down_dt[, .(row_id, rec_price_mono_down)], by = "row_id", all.x = TRUE)

m_none <- recompute_metrics(opt_dt$rec_price)
m_up   <- recompute_metrics(opt_dt$rec_price_mono_up)
m_down <- recompute_metrics(opt_dt$rec_price_mono_down)

message(sprintf("\n跨 tier 单调性候选（训练期）：\n  不调整: 利润 %.2f, 收入 %.2f\n  mono_up: 利润 %.2f, 收入 %.2f\n  mono_down: 利润 %.2f, 收入 %.2f",
                m_none$total_profit, m_none$total_revenue,
                m_up$total_profit,   m_up$total_revenue,
                m_down$total_profit, m_down$total_revenue))

chosen <- "none"
if (m_up$total_profit >= target_profit && m_up$total_revenue >= m_down$total_revenue) {
  opt_dt[, rec_price_final := rec_price_mono_up]
  chosen <- "up"
} else if (m_down$total_profit >= target_profit) {
  opt_dt[, rec_price_final := rec_price_mono_down]
  chosen <- "down"
}
message(sprintf("选择单调性方案：%s", chosen))

# 基于最终价格重新计算训练期指标
opt_dt[, rec_frac_final := ifelse(p_hi > p_lo,
                                   pmin(pmax((rec_price_final - p_lo) / (p_hi - p_lo), 0), 1),
                                   0)]
# rec_frac_final 仅用于兼容性；方向定义如下
opt_dt[, rec_win_rate_final := ifelse(p_hi > p_lo,
                                       w_lo + rec_frac_final * (w_hi - w_lo),
                                       w_lo)]
opt_dt[, rec_revenue_per_req_final := ifelse(p_hi > p_lo,
                                              r_lo + rec_frac_final * (r_hi - r_lo),
                                              r_lo)]
opt_dt[, rec_profit_per_req_final := rec_revenue_per_req_final - rec_price_final * rec_win_rate_final]
opt_dt[, rec_total_profit_final  := n_req * rec_profit_per_req_final]
opt_dt[, rec_total_revenue_final := n_req * rec_revenue_per_req_final]

EPS <- 1e-9
opt_dt[, direction_vs_current := ifelse(rec_price_final < p0 - EPS, "lower",
                                         ifelse(rec_price_final > p0 + EPS, "raise", "same"))]
opt_dt[, action_vs_4d := ifelse(rec_price_final > p1 + EPS, "raise_from_4d",
                                 ifelse(rec_price_final < p1 - EPS, "lower_than_4d", "keep_4d"))]
opt_dt[, price_ratio_to_current := rec_price_final / p0]

# ── 输出推荐表 ───────────────────────────────────────────────
out_cols <- c(seg_cols,
              "n_req", "requests_control", "requests_treatment",
              "p0", "p1", "p_lo", "p_hi", "rec_price", "rec_price_final", "price_ratio_to_current",
              "w0", "w1", "rec_win_rate_final",
              "pi0", "pi1", "rec_profit_per_req_final",
              "r0", "r1", "rec_revenue_per_req_final",
              "rec_total_profit_final", "rec_total_revenue_final",
              "rec_frac_final", "direction_vs_current", "action_vs_4d",
              "best_lambda")
opt_dt[, best_lambda := best_lambda]
rec_out <- opt_dt[, ..out_cols]
fwrite(rec_out, file.path(OUTPUT_DIR, "portfolio_recommendations.csv"))

# ── 训练期汇总 ───────────────────────────────────────────────
train_summary <- data.table(
  scenario = c("全部 control（当前价）", "全部 4d 降价", "组合优化后 v2"),
  total_requests = c(
    opt_dt[, sum(n_req, na.rm = TRUE)],
    opt_dt[, sum(n_req, na.rm = TRUE)],
    opt_dt[, sum(n_req, na.rm = TRUE)]
  ),
  avg_price = c(
    opt_dt[, weighted.mean(p0, n_req, na.rm = TRUE)],
    opt_dt[, weighted.mean(p1, n_req, na.rm = TRUE)],
    opt_dt[, weighted.mean(rec_price_final, n_req, na.rm = TRUE)]
  ),
  avg_win_rate = c(
    opt_dt[, weighted.mean(w0, n_req, na.rm = TRUE)],
    opt_dt[, weighted.mean(w1, n_req, na.rm = TRUE)],
    opt_dt[, weighted.mean(rec_win_rate_final, n_req, na.rm = TRUE)]
  ),
  total_profit = c(
    opt_dt[, sum(n_req * pi0, na.rm = TRUE)],
    opt_dt[, sum(n_req * pi1, na.rm = TRUE)],
    opt_dt[, sum(rec_total_profit_final, na.rm = TRUE)]
  ),
  total_revenue = c(
    opt_dt[, sum(n_req * r0, na.rm = TRUE)],
    opt_dt[, sum(n_req * r1, na.rm = TRUE)],
    opt_dt[, sum(rec_total_revenue_final, na.rm = TRUE)]
  )
)
train_summary[, profit_per_req := total_profit / total_requests]
train_summary[, revenue_per_req := total_revenue / total_requests]
train_summary[, revenue_change_vs_control := total_revenue / train_summary[scenario == "全部 control（当前价）", total_revenue] - 1]
train_summary[, revenue_change_vs_4d := total_revenue / train_summary[scenario == "全部 4d 降价", total_revenue] - 1]

fwrite(train_summary, file.path(OUTPUT_DIR, "portfolio_train_summary.csv"))

# ── 方向分布 ─────────────────────────────────────────────────
action_dist <- opt_dt[, .(
  n_segments = .N,
  total_requests = sum(n_req, na.rm = TRUE),
  avg_rec_price = weighted.mean(rec_price_final, n_req, na.rm = TRUE),
  avg_rec_win_rate = weighted.mean(rec_win_rate_final, n_req, na.rm = TRUE),
  total_profit = sum(rec_total_profit_final, na.rm = TRUE),
  total_revenue = sum(rec_total_revenue_final, na.rm = TRUE)
), by = .(direction_vs_current, action_vs_4d)]
fwrite(action_dist, file.path(OUTPUT_DIR, "portfolio_action_distribution.csv"))

# ── 测试期评估 ───────────────────────────────────────────────
# 把训练期学到的绝对推荐价应用到测试期；测试期响应在测试凸包内插值，超出 clip
test_eval <- merge(
  rec_out[, c(..seg_cols, "rec_price_final", "price_ratio_to_current", "rec_price")],
  test,
  by = seg_cols,
  all.x = TRUE
)
# 只保留测试期也有双桶数据的 segment
test_eval <- test_eval[!is.na(p0) & !is.na(p1) & p0 > 0 & p1 > 0]

test_eval[, p_lo_test := pmin(p0, p1)]
test_eval[, p_hi_test := pmax(p0, p1)]
test_eval[, w_lo_test := ifelse(p0 < p1, w0, w1)]
test_eval[, w_hi_test := ifelse(p0 < p1, w1, w0)]
test_eval[, r_lo_test := ifelse(p0 < p1, r0, r1)]
test_eval[, r_hi_test := ifelse(p0 < p1, r1, r0)]

# 把推荐价 clip 到测试期观测凸包
test_eval[, rec_price_test := pmin(pmax(rec_price_final, p_lo_test), p_hi_test)]
test_eval[, rec_frac_test := ifelse(p_hi_test > p_lo_test,
                                    (rec_price_test - p_lo_test) / (p_hi_test - p_lo_test),
                                    0)]
test_eval[, rec_win_rate_test := w_lo_test + rec_frac_test * (w_hi_test - w_lo_test)]
test_eval[, rec_revenue_test := r_lo_test + rec_frac_test * (r_hi_test - r_lo_test)]
test_eval[, rec_win_rate_test := pmin(pmax(rec_win_rate_test, 0), 1)]
test_eval[, rec_revenue_test := pmax(rec_revenue_test, 0)]
test_eval[, rec_profit_test := rec_revenue_test - rec_price_test * rec_win_rate_test]

test_eval[, rec_total_profit_test  := n_req * rec_profit_test]
test_eval[, rec_total_revenue_test := n_req * rec_revenue_test]

test_eval[, direction_vs_current_test := ifelse(rec_price_test < p0 - EPS, "lower",
                                                 ifelse(rec_price_test > p0 + EPS, "raise", "same"))]

fwrite(test_eval, file.path(OUTPUT_DIR, "portfolio_test_segments.csv"))

test_summary <- data.table(
  scenario = c("全部 control（当前价）", "全部 4d 降价", "组合优化后 v2"),
  n_segments = c(nrow(test_eval), nrow(test_eval), nrow(test_eval)),
  total_requests = c(
    test_eval[, sum(n_req, na.rm = TRUE)],
    test_eval[, sum(n_req, na.rm = TRUE)],
    test_eval[, sum(n_req, na.rm = TRUE)]
  ),
  avg_price = c(
    test_eval[, weighted.mean(p0, n_req, na.rm = TRUE)],
    test_eval[, weighted.mean(p1, n_req, na.rm = TRUE)],
    test_eval[, weighted.mean(rec_price_test, n_req, na.rm = TRUE)]
  ),
  avg_win_rate = c(
    test_eval[, weighted.mean(w0, n_req, na.rm = TRUE)],
    test_eval[, weighted.mean(w1, n_req, na.rm = TRUE)],
    test_eval[, weighted.mean(rec_win_rate_test, n_req, na.rm = TRUE)]
  ),
  total_profit = c(
    test_eval[, sum(n_req * pi0, na.rm = TRUE)],
    test_eval[, sum(n_req * pi1, na.rm = TRUE)],
    test_eval[, sum(rec_total_profit_test, na.rm = TRUE)]
  ),
  total_revenue = c(
    test_eval[, sum(n_req * r0, na.rm = TRUE)],
    test_eval[, sum(n_req * r1, na.rm = TRUE)],
    test_eval[, sum(rec_total_revenue_test, na.rm = TRUE)]
  )
)
test_summary[, profit_per_req := total_profit / total_requests]
test_summary[, revenue_per_req := total_revenue / total_requests]
test_summary[, revenue_change_vs_control := total_revenue / test_summary[scenario == "全部 control（当前价）", total_revenue] - 1]
test_summary[, revenue_change_vs_4d := total_revenue / test_summary[scenario == "全部 4d 降价", total_revenue] - 1]

fwrite(test_summary, file.path(OUTPUT_DIR, "portfolio_test_summary.csv"))

# ── 覆盖率说明 ───────────────────────────────────────────────
coverage_msg <- sprintf(
  "训练期 segment 数: %d；在测试期有双桶数据的 segment 数: %d；测试期请求覆盖率: %.1f%%",
  nrow(rec_out),
  nrow(test_eval),
  100 * test_eval[, sum(n_req, na.rm = TRUE)] / test[, sum(n_req, na.rm = TRUE)]
)
message(paste0("\n", coverage_msg))

# ── 打印结果 ─────────────────────────────────────────────────
message("\n=== 训练期组合优化汇总 (v2) ===")
print(train_summary, row.names = FALSE)
message("\n=== 测试期组合优化汇总 (v2) ===")
print(test_summary, row.names = FALSE)
message("\n── 训练期方向分布 ──")
print(action_dist, row.names = FALSE)
message(sprintf("\n结果保存：%s", OUTPUT_DIR))
message("\n✅ 完成")
