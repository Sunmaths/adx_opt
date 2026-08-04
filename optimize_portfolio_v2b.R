# ============================================================
#  Segment-level 组合优化 v2b：多点响应 + 拉格朗日对偶
#
#  输入：build_response_points.R 产出的 response_points.csv
#  输出：绝对推荐价、训练期汇总、测试期汇总
#
#  用法：
#    Rscript optimize_portfolio_v2b.R \
#      [response_points_dir] [test_segment_level_csv] [profit_floor] [safety_buffer] [n_grid]
#
#  参数：
#    response_points_dir : 默认 output_all/online_effect/response_points_20260728_20260731_20260801_dsp616
#    test_csv            : 默认 output_all/online_effect/segment_effect_20260803_dsp616/segment_level_20260803.csv
#    profit_floor        : 默认 0
#    safety_buffer       : 默认 100
#    n_grid              : 默认 41
# ============================================================

library(data.table)

args <- commandArgs(trailingOnly = TRUE)
RESP_DIR    <- if (length(args) >= 1) args[1] else "output_all/online_effect/response_points_20260728_20260731_20260801_dsp616"
TEST_PATH   <- if (length(args) >= 2) args[2] else "output_all/online_effect/segment_effect_20260803_dsp616/segment_level_20260803.csv"
PROFIT_FLOOR  <- if (length(args) >= 3) as.numeric(args[3]) else 0
SAFETY_BUFFER <- if (length(args) >= 4) as.numeric(args[4]) else 100
N_GRID        <- if (length(args) >= 5) as.integer(args[5]) else 41L

METRIC <- "bid_bid"  # 固定 bid_bid，可扩展

seg_cols <- c("dsp_id", "os_label", "pkg_name", "hour_group", "fandian_ratio", "dsp_lo", "dsp_hi")
mono_keys <- c("dsp_id", "os_label", "pkg_name", "hour_group", "fandian_ratio")

DSP_ID <- as.integer(gsub(".*_dsp", "", RESP_DIR))

OUTPUT_DIR <- file.path(
  "output_all/online_effect",
  paste0("portfolio_v2b_", METRIC,
         "_floor", PROFIT_FLOOR,
         "_sb", SAFETY_BUFFER,
         "_g", N_GRID,
         "_dsp", DSP_ID)
)
dir.create(OUTPUT_DIR, showWarnings = FALSE, recursive = TRUE)

# ── 读取响应点与 current price ───────────────────────────────
resp <- fread(file.path(RESP_DIR, "response_points.csv"), encoding = "UTF-8")
current_dt <- fread(file.path(RESP_DIR, "current_price.csv"), encoding = "UTF-8")
current_dt <- current_dt[, c(..seg_cols, "p_current")]

# 数值型 key 对齐
for (col in c("dsp_id", "fandian_ratio", "dsp_lo", "dsp_hi")) {
  resp[, (col) := as.numeric(get(col))]
  current_dt[, (col) := as.numeric(get(col))]
}

# 选择口径
if (METRIC == "bid_bid") {
  resp[, revenue := revenue_per_req_bid_bid]
  resp[, profit := profit_per_req_bid_bid]
} else {
  resp[, revenue := revenue_per_req_final_final]
  resp[, profit := profit_per_req_final_final]
}

# 只保留有效点
resp <- resp[!is.na(price) & !is.na(revenue) & !is.na(profit) & !is.na(win_rate)]
resp <- resp[requests >= 30]

# 每个 segment 至少两个点才能优化
seg_counts <- resp[, .N, by = seg_cols]
opt_dt <- resp[seg_counts[N >= 2], on = seg_cols]

# ── 每个 segment 按 price 排序，在凸包内建网格 ───────────────
setorderv(opt_dt, c(seg_cols, "price"))
opt_dt[, p_lo := min(price), by = seg_cols]
opt_dt[, p_hi := max(price), by = seg_cols]
opt_dt[, n_req := sum(requests), by = seg_cols]

# 取每个 segment 一行用于后续输出
seg_meta <- opt_dt[,
  .(p_lo = min(price), p_hi = max(price), n_req = sum(requests),
    w_current = NA_real_, r_current = NA_real_, pi_current = NA_real_),
  by = seg_cols
]

# 合并 current price
seg_meta <- merge(seg_meta, current_dt, by = seg_cols, all.x = TRUE)

# 对 current price 做响应插值，得到 current 指标
interp_at <- function(price_vec, seg_key_dt) {
  # seg_key_dt 是一个 segment 的响应点，已按 price 排序
  setDT(seg_key_dt)
  price_vec <- pmin(pmax(price_vec, seg_key_dt$price[1]), tail(seg_key_dt$price, 1))
  idx <- findInterval(price_vec, seg_key_dt$price, rightmost.closed = TRUE)
  idx <- pmin(idx, nrow(seg_key_dt) - 1)
  idx <- pmax(idx, 1)
  p1 <- seg_key_dt$price[idx]
  p2 <- seg_key_dt$price[idx + 1]
  alpha <- ifelse(p2 > p1, (price_vec - p1) / (p2 - p1), 0)
  wr <- seg_key_dt$win_rate[idx] + alpha * (seg_key_dt$win_rate[idx + 1] - seg_key_dt$win_rate[idx])
  rev <- seg_key_dt$revenue[idx] + alpha * (seg_key_dt$revenue[idx + 1] - seg_key_dt$revenue[idx])
  prof <- seg_key_dt$profit[idx] + alpha * (seg_key_dt$profit[idx + 1] - seg_key_dt$profit[idx])
  data.table(price = price_vec, win_rate = wr, revenue = rev, profit = prof)
}

# 按 segment 逐个处理（N ~ 1500，网格 ~ 41，循环可接受）
N <- nrow(seg_meta)
price_grid  <- matrix(NA_real_, nrow = N, ncol = N_GRID)
revenue_grid <- matrix(NA_real_, nrow = N, ncol = N_GRID)
profit_grid  <- matrix(NA_real_, nrow = N, ncol = N_GRID)
winrate_grid <- matrix(NA_real_, nrow = N, ncol = N_GRID)

for (i in seq_len(N)) {
  seg_key <- seg_meta[i, ..seg_cols]
  seg_resp <- resp[seg_key, on = seg_cols, nomatch = NULL]
  if (nrow(seg_resp) < 2) next

  p_lo <- seg_meta[i, p_lo]
  p_hi <- seg_meta[i, p_hi]
  pg <- seq(p_lo, p_hi, length.out = N_GRID)

  res <- interp_at(pg, seg_resp[, .(price, win_rate, revenue, profit)])

  price_grid[i, ]  <- res$price
  winrate_grid[i, ] <- pmin(pmax(res$win_rate, 0), 1)
  revenue_grid[i, ] <- pmax(res$revenue, 0)
  profit_grid[i, ]  <- res$profit

  # current price 指标
  pc <- seg_meta[i, p_current]
  if (!is.na(pc)) {
    cur_res <- interp_at(pc, seg_resp[, .(price, win_rate, revenue, profit)])
    seg_meta[i, w_current := cur_res$win_rate]
    seg_meta[i, r_current := cur_res$revenue]
    seg_meta[i, pi_current := cur_res$profit]
  }
}

# ── 拉格朗日对偶求解 ─────────────────────────────────────────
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
  sum(seg_meta$n_req * res[, "rec_profit"], na.rm = TRUE)
}

target_profit <- PROFIT_FLOOR + SAFETY_BUFFER
lambda_low <- 0
profit_at_0 <- total_profit(0)

if (profit_at_0 >= target_profit) {
  best_lambda <- 0
  message(sprintf("lambda=0 已满足利润约束（利润 %.2f >= 目标 %.2f）", profit_at_0, target_profit))
} else {
  lambda_high <- 1
  iter <- 0
  while (total_profit(lambda_high) < target_profit && iter < 30) {
    lambda_high <- lambda_high * 2
    iter <- iter + 1
  }
  if (total_profit(lambda_high) < target_profit) {
    stop(sprintf("即使 lambda=%.0f 也无法满足利润目标 %.2f", lambda_high, target_profit))
  }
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
seg_meta[, rec_price      := opt_res[, "rec_price"]]
seg_meta[, rec_win_rate   := opt_res[, "rec_win_rate"]]
seg_meta[, rec_revenue    := opt_res[, "rec_revenue"]]
seg_meta[, rec_profit     := opt_res[, "rec_profit"]]

# ── 跨 dsp_tier 单调性后处理 ──────────────────────────────────
seg_meta[, row_id := .I]
seg_meta[, rec_price_final := rec_price]

mono_up_dt <- seg_meta[, .(row_id = .I, rec_price_mono_up = {
  x <- rec_price
  for (k in 2:length(x)) x[k] <- max(x[k], x[k-1], na.rm = TRUE)
  x
}), by = mono_keys]

mono_down_dt <- seg_meta[, .(row_id = .I, rec_price_mono_down = {
  x <- rec_price
  for (k in (length(x)-1):1) x[k] <- min(x[k], x[k+1], na.rm = TRUE)
  x
}), by = mono_keys]

seg_meta <- merge(seg_meta, mono_up_dt[, .(row_id, rec_price_mono_up)], by = "row_id", all.x = TRUE)
seg_meta <- merge(seg_meta, mono_down_dt[, .(row_id, rec_price_mono_down)], by = "row_id", all.x = TRUE)

# 计算三种方案的收入/利润（直接在 seg_meta 上循环，避免闭包捕获 N 的问题）
compute_total <- function(price_vec) {
  n_seg <- nrow(seg_meta)
  rev_vec <- numeric(n_seg)
  prof_vec <- numeric(n_seg)
  wr_vec <- numeric(n_seg)
  n_req_vec <- seg_meta$n_req
  for (i in seq_len(n_seg)) {
    seg_key <- seg_meta[i, ..seg_cols]
    seg_resp <- resp[seg_key, on = seg_cols, nomatch = NULL]
    if (nrow(seg_resp) < 2) {
      rev_vec[i] <- NA_real_
      prof_vec[i] <- NA_real_
      wr_vec[i] <- NA_real_
      next
    }
    res <- interp_at(price_vec[i], seg_resp[, .(price, win_rate, revenue, profit)])
    rev_vec[i] <- res$revenue
    prof_vec[i] <- res$profit
    wr_vec[i] <- res$win_rate
  }
  list(
    total_revenue = sum(n_req_vec * rev_vec, na.rm = TRUE),
    total_profit  = sum(n_req_vec * prof_vec, na.rm = TRUE),
    avg_win_rate  = weighted.mean(wr_vec, n_req_vec, na.rm = TRUE),
    avg_price     = weighted.mean(price_vec, n_req_vec, na.rm = TRUE)
  )
}

m_none <- compute_total(seg_meta$rec_price)
m_up   <- compute_total(seg_meta$rec_price_mono_up)
m_down <- compute_total(seg_meta$rec_price_mono_down)

message(sprintf("\n跨 tier 单调性候选（训练期）：\n  不调整: 利润 %.2f, 收入 %.2f\n  mono_up: 利润 %.2f, 收入 %.2f\n  mono_down: 利润 %.2f, 收入 %.2f",
                m_none$total_profit, m_none$total_revenue,
                m_up$total_profit,   m_up$total_revenue,
                m_down$total_profit, m_down$total_revenue))

chosen <- "none"
if (m_up$total_profit >= target_profit && m_up$total_revenue >= m_down$total_revenue) {
  seg_meta[, rec_price_final := rec_price_mono_up]
  chosen <- "up"
} else if (m_down$total_profit >= target_profit) {
  seg_meta[, rec_price_final := rec_price_mono_down]
  chosen <- "down"
}
message(sprintf("选择单调性方案：%s", chosen))

# 重新计算最终指标
final_res <- compute_total(seg_meta$rec_price_final)
seg_meta[, rec_win_rate_final := {
  wr <- numeric(.N)
  for (i in seq_len(.N)) {
    seg_key <- seg_meta[i, ..seg_cols]
    seg_resp <- resp[seg_key, on = seg_cols, nomatch = NULL]
    if (nrow(seg_resp) >= 2) wr[i] <- interp_at(rec_price_final[i], seg_resp[, .(price, win_rate, revenue, profit)])$win_rate
  }
  wr
}]
seg_meta[, rec_revenue_per_req_final := {
  rev <- numeric(.N)
  for (i in seq_len(.N)) {
    seg_key <- seg_meta[i, ..seg_cols]
    seg_resp <- resp[seg_key, on = seg_cols, nomatch = NULL]
    if (nrow(seg_resp) >= 2) rev[i] <- interp_at(rec_price_final[i], seg_resp[, .(price, win_rate, revenue, profit)])$revenue
  }
  rev
}]
seg_meta[, rec_profit_per_req_final := {
  prof <- numeric(.N)
  for (i in seq_len(.N)) {
    seg_key <- seg_meta[i, ..seg_cols]
    seg_resp <- resp[seg_key, on = seg_cols, nomatch = NULL]
    if (nrow(seg_resp) >= 2) prof[i] <- interp_at(rec_price_final[i], seg_resp[, .(price, win_rate, revenue, profit)])$profit
  }
  prof
}]
seg_meta[, rec_total_profit_final  := n_req * rec_profit_per_req_final]
seg_meta[, rec_total_revenue_final := n_req * rec_revenue_per_req_final]
seg_meta[, price_ratio_to_current := ifelse(!is.na(p_current) & p_current > 0, rec_price_final / p_current, NA_real_)]

EPS <- 1e-9
seg_meta[, direction_vs_current := ifelse(rec_price_final < p_current - EPS, "lower",
                                           ifelse(rec_price_final > p_current + EPS, "raise", "same"))]

# ── 输出推荐表 ───────────────────────────────────────────────
out_cols <- c(seg_cols, "n_req", "p_current", "p_lo", "p_hi", "rec_price", "rec_price_final",
              "price_ratio_to_current", "w_current", "r_current", "pi_current",
              "rec_win_rate_final", "rec_revenue_per_req_final", "rec_profit_per_req_final",
              "rec_total_revenue_final", "rec_total_profit_final", "direction_vs_current",
              "best_lambda")
seg_meta[, best_lambda := best_lambda]
rec_out <- seg_meta[, ..out_cols]
fwrite(rec_out, file.path(OUTPUT_DIR, "portfolio_recommendations.csv"))

# ── 训练期汇总 ───────────────────────────────────────────────
train_summary <- data.table(
  scenario = c("current price", "组合优化后 v2b"),
  total_requests = c(
    seg_meta[, sum(n_req, na.rm = TRUE)],
    seg_meta[, sum(n_req, na.rm = TRUE)]
  ),
  avg_price = c(
    seg_meta[, weighted.mean(p_current, n_req, na.rm = TRUE)],
    seg_meta[, weighted.mean(rec_price_final, n_req, na.rm = TRUE)]
  ),
  avg_win_rate = c(
    seg_meta[, weighted.mean(w_current, n_req, na.rm = TRUE)],
    seg_meta[, weighted.mean(rec_win_rate_final, n_req, na.rm = TRUE)]
  ),
  total_profit = c(
    seg_meta[, sum(n_req * pi_current, na.rm = TRUE)],
    seg_meta[, sum(rec_total_profit_final, na.rm = TRUE)]
  ),
  total_revenue = c(
    seg_meta[, sum(n_req * r_current, na.rm = TRUE)],
    seg_meta[, sum(rec_total_revenue_final, na.rm = TRUE)]
  )
)
train_summary[, profit_per_req := total_profit / total_requests]
train_summary[, revenue_per_req := total_revenue / total_requests]
train_summary[, revenue_change_vs_current := total_revenue / train_summary[scenario == "current price", total_revenue] - 1]
train_summary[, profit_change_vs_current := total_profit - train_summary[scenario == "current price", total_profit]]

fwrite(train_summary, file.path(OUTPUT_DIR, "portfolio_train_summary.csv"))

# ── 方向分布 ─────────────────────────────────────────────────
action_dist <- seg_meta[, .(
  n_segments = .N,
  total_requests = sum(n_req, na.rm = TRUE),
  avg_rec_price = weighted.mean(rec_price_final, n_req, na.rm = TRUE),
  avg_rec_win_rate = weighted.mean(rec_win_rate_final, n_req, na.rm = TRUE),
  total_profit = sum(rec_total_profit_final, na.rm = TRUE),
  total_revenue = sum(rec_total_revenue_final, na.rm = TRUE)
), by = direction_vs_current]
fwrite(action_dist, file.path(OUTPUT_DIR, "portfolio_action_distribution.csv"))

# ── 测试期评估（0803）────────────────────────────────────────
test <- fread(TEST_PATH, encoding = "UTF-8")
test <- test[bucket %in% c("control", "treatment")]
for (col in c("dsp_id", "fandian_ratio", "dsp_lo", "dsp_hi")) test[, (col) := as.numeric(get(col))]

test[, win_rate := ifelse(requests > 0, wins / requests, 0)]
test[, profit_per_req_bid_bid := ifelse(requests > 0, profit_bid_bid / requests, 0)]
test[, revenue_per_req_bid_bid := ifelse(requests > 0, revenue_bid_bid / requests, 0)]
test[, n_req := requests]

# 转成宽表：control / treatment
test_wide <- dcast(
  test,
  dsp_id + os_label + pkg_name + hour_group + fandian_ratio + dsp_lo + dsp_hi ~ bucket,
  value.var = c("avg_ssp_bid", "win_rate", "revenue_per_req_bid_bid", "profit_per_req_bid_bid", "n_req")
)

# 补齐缺失列
for (prefix in c("control", "treatment")) {
  for (m in c("avg_ssp_bid", "win_rate", "revenue_per_req_bid_bid", "profit_per_req_bid_bid", "n_req")) {
    col <- paste0(m, "_", prefix)
    if (!col %in% names(test_wide)) test_wide[, (col) := NA_real_]
  }
}

test_eval <- merge(
  rec_out[, c(..seg_cols, "rec_price_final")],
  test_wide,
  by = seg_cols,
  all.x = TRUE
)
test_eval <- test_eval[!is.na(avg_ssp_bid_control) & !is.na(avg_ssp_bid_treatment)]

# 在测试期观测凸包内插值
test_eval[, p_lo_test := pmin(avg_ssp_bid_control, avg_ssp_bid_treatment)]
test_eval[, p_hi_test := pmax(avg_ssp_bid_control, avg_ssp_bid_treatment)]
test_eval[, w_lo_test := ifelse(avg_ssp_bid_control < avg_ssp_bid_treatment, win_rate_control, win_rate_treatment)]
test_eval[, w_hi_test := ifelse(avg_ssp_bid_control < avg_ssp_bid_treatment, win_rate_treatment, win_rate_control)]
test_eval[, r_lo_test := ifelse(avg_ssp_bid_control < avg_ssp_bid_treatment, revenue_per_req_bid_bid_control, revenue_per_req_bid_bid_treatment)]
test_eval[, r_hi_test := ifelse(avg_ssp_bid_control < avg_ssp_bid_treatment, revenue_per_req_bid_bid_treatment, revenue_per_req_bid_bid_control)]
test_eval[, pi_lo_test := ifelse(avg_ssp_bid_control < avg_ssp_bid_treatment, profit_per_req_bid_bid_control, profit_per_req_bid_bid_treatment)]
test_eval[, pi_hi_test := ifelse(avg_ssp_bid_control < avg_ssp_bid_treatment, profit_per_req_bid_bid_treatment, profit_per_req_bid_bid_control)]

test_eval[, rec_price_test := pmin(pmax(rec_price_final, p_lo_test), p_hi_test)]
test_eval[, rec_frac_test := ifelse(p_hi_test > p_lo_test,
                                    (rec_price_test - p_lo_test) / (p_hi_test - p_lo_test),
                                    0)]
test_eval[, rec_win_rate_test := w_lo_test + rec_frac_test * (w_hi_test - w_lo_test)]
test_eval[, rec_revenue_test := r_lo_test + rec_frac_test * (r_hi_test - r_lo_test)]
test_eval[, rec_profit_test := pi_lo_test + rec_frac_test * (pi_hi_test - pi_lo_test)]

test_eval[, rec_total_revenue_test := n_req_control * rec_revenue_test]
test_eval[, rec_total_profit_test  := n_req_control * rec_profit_test]

fwrite(test_eval, file.path(OUTPUT_DIR, "portfolio_test_segments.csv"))

test_summary <- data.table(
  scenario = c("0803 control（实际）", "0803 treatment（实际）", "v2b 推荐价（模拟）"),
  n_segments = c(nrow(test_eval), nrow(test_eval), nrow(test_eval)),
  total_requests = c(
    test_eval[, sum(n_req_control, na.rm = TRUE)],
    test_eval[, sum(n_req_control, na.rm = TRUE)],
    test_eval[, sum(n_req_control, na.rm = TRUE)]
  ),
  avg_price = c(
    test_eval[, weighted.mean(avg_ssp_bid_control, n_req_control, na.rm = TRUE)],
    test_eval[, weighted.mean(avg_ssp_bid_treatment, n_req_control, na.rm = TRUE)],
    test_eval[, weighted.mean(rec_price_test, n_req_control, na.rm = TRUE)]
  ),
  avg_win_rate = c(
    test_eval[, weighted.mean(win_rate_control, n_req_control, na.rm = TRUE)],
    test_eval[, weighted.mean(win_rate_treatment, n_req_control, na.rm = TRUE)],
    test_eval[, weighted.mean(rec_win_rate_test, n_req_control, na.rm = TRUE)]
  ),
  total_profit = c(
    test_eval[, sum(n_req_control * profit_per_req_bid_bid_control, na.rm = TRUE)],
    test_eval[, sum(n_req_control * profit_per_req_bid_bid_treatment, na.rm = TRUE)],
    test_eval[, sum(rec_total_profit_test, na.rm = TRUE)]
  ),
  total_revenue = c(
    test_eval[, sum(n_req_control * revenue_per_req_bid_bid_control, na.rm = TRUE)],
    test_eval[, sum(n_req_control * revenue_per_req_bid_bid_treatment, na.rm = TRUE)],
    test_eval[, sum(rec_total_revenue_test, na.rm = TRUE)]
  )
)
test_summary[, profit_per_req := total_profit / total_requests]
test_summary[, revenue_per_req := total_revenue / total_requests]
test_summary[, revenue_change_vs_control := total_revenue / test_summary[scenario == "0803 control（实际）", total_revenue] - 1]
test_summary[, profit_change_vs_control := total_profit - test_summary[scenario == "0803 control（实际）", total_profit]]

fwrite(test_summary, file.path(OUTPUT_DIR, "portfolio_test_summary.csv"))

# ── 打印结果 ─────────────────────────────────────────────────
message("\n=== 训练期组合优化汇总 (v2b，多点响应) ===")
print(train_summary, row.names = FALSE)
message("\n=== 0803 测试期汇总 (v2b 推荐价模拟) ===")
print(test_summary, row.names = FALSE)
message("\n── 训练期方向分布 ──")
print(action_dist, row.names = FALSE)
message(sprintf("\n结果保存：%s", OUTPUT_DIR))
message("\n✅ 完成")
