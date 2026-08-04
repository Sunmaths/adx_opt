# ============================================================
#  Segment-level 组合优化 v2c：跨 dsp 响应曲线 + 目标 dsp 请求量加权
#
#  输入：build_response_points_cross_dsp.R 产出的 response_points.csv
#       以及 segment_weights_616.csv
#  输出：绝对推荐价、训练期汇总、测试期汇总
#
#  用法：
#    Rscript optimize_portfolio_v2c.R \
#      [response_points_dir] [test_segment_level_csv] [profit_floor] [safety_buffer] [n_grid]
#
#  参数：
#    response_points_dir : 默认 output_all/online_effect/response_points_cross_dsp_20260728_20260731_20260801_dsp616
#    test_csv            : 默认 output_all/online_effect/segment_cross_dsp_..._dsp616/segment_level_dsp616_20260803.csv
#    profit_floor        : 默认 0
#    safety_buffer       : 默认 100
#    n_grid              : 默认 41
# ============================================================

library(data.table)

args <- commandArgs(trailingOnly = TRUE)
RESP_DIR    <- if (length(args) >= 1) args[1] else {
  "output_all/online_effect/response_points_cross_dsp_20260728_20260731_20260801_dsp616"
}
TEST_PATH   <- if (length(args) >= 2) args[2] else {
  file.path(dirname(RESP_DIR), "segment_level_dsp616_20260803.csv")
}
PROFIT_FLOOR  <- if (length(args) >= 3) as.numeric(args[3]) else 0
SAFETY_BUFFER <- if (length(args) >= 4) as.numeric(args[4]) else 100
N_GRID        <- if (length(args) >= 5) as.integer(args[5]) else 41L

METRIC <- "bid_bid"

seg_cols <- c("os_label", "pkg_name", "hour_group", "fandian_ratio", "dsp_lo", "dsp_hi")
mono_keys <- c("os_label", "pkg_name", "hour_group", "fandian_ratio")

DSP_ID <- as.integer(gsub(".*_dsp", "", RESP_DIR))

OUTPUT_DIR <- file.path(
  "output_all/online_effect",
  paste0("portfolio_v2c_", METRIC,
         "_floor", PROFIT_FLOOR,
         "_sb", SAFETY_BUFFER,
         "_g", N_GRID,
         "_dsp", DSP_ID)
)
dir.create(OUTPUT_DIR, showWarnings = FALSE, recursive = TRUE)

# ── 读取响应点、current price、616 权重 ───────────────────────
resp <- fread(file.path(RESP_DIR, "response_points.csv"), encoding = "UTF-8")
current_dt <- fread(file.path(RESP_DIR, "current_price.csv"), encoding = "UTF-8")
weights_dt <- fread(file.path(RESP_DIR, "segment_weights_616.csv"), encoding = "UTF-8")

current_dt <- current_dt[, c(..seg_cols, "p_current")]
weights_dt <- weights_dt[, c(..seg_cols, "n_req_616")]

for (col in c("fandian_ratio", "dsp_lo", "dsp_hi")) {
  resp[, (col) := as.numeric(get(col))]
  current_dt[, (col) := as.numeric(get(col))]
  weights_dt[, (col) := as.numeric(get(col))]
}

if (METRIC == "bid_bid") {
  resp[, revenue := revenue_per_req_bid_bid]
  resp[, profit := profit_per_req_bid_bid]
} else {
  resp[, revenue := revenue_per_req_final_final]
  resp[, profit := profit_per_req_final_final]
}

resp <- resp[!is.na(price) & !is.na(revenue) & !is.na(profit) & !is.na(win_rate)]
resp <- resp[requests >= 30]

seg_counts <- resp[, .N, by = seg_cols]
opt_dt <- resp[seg_counts[N >= 2], on = seg_cols]

setorderv(opt_dt, c(seg_cols, "price"))
opt_dt[, p_lo := min(price), by = seg_cols]
opt_dt[, p_hi := max(price), by = seg_cols]
opt_dt[, n_req := sum(requests), by = seg_cols]

seg_meta <- opt_dt[,
  .(p_lo = min(price), p_hi = max(price),
    w_current = NA_real_, r_current = NA_real_, pi_current = NA_real_),
  by = seg_cols
]
seg_meta <- merge(seg_meta, current_dt, by = seg_cols, all.x = TRUE)
seg_meta <- merge(seg_meta, weights_dt, by = seg_cols, all.x = TRUE)
seg_meta[, n_req := n_req_616]
seg_meta <- seg_meta[!is.na(n_req) & n_req > 0]
if (nrow(seg_meta) == 0) stop("没有可用于目标 dsp 的 segment 权重")

interp_at <- function(price_vec, seg_key_dt) {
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

  pc <- seg_meta[i, p_current]
  if (!is.na(pc)) {
    cur_res <- interp_at(pc, seg_resp[, .(price, win_rate, revenue, profit)])
    seg_meta[i, w_current := cur_res$win_rate]
    seg_meta[i, r_current := cur_res$revenue]
    seg_meta[i, pi_current := cur_res$profit]
  }
}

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

out_cols <- c(seg_cols, "n_req", "p_current", "p_lo", "p_hi", "rec_price", "rec_price_final",
              "price_ratio_to_current", "w_current", "r_current", "pi_current",
              "rec_win_rate_final", "rec_revenue_per_req_final", "rec_profit_per_req_final",
              "rec_total_revenue_final", "rec_total_profit_final", "direction_vs_current",
              "best_lambda")
seg_meta[, best_lambda := best_lambda]
rec_out <- seg_meta[, ..out_cols]
fwrite(rec_out, file.path(OUTPUT_DIR, "portfolio_recommendations.csv"))

train_summary <- data.table(
  scenario = c("current price", "组合优化后 v2c"),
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

action_dist <- seg_meta[, .(
  n_segments = .N,
  total_requests = sum(n_req, na.rm = TRUE),
  avg_rec_price = weighted.mean(rec_price_final, n_req, na.rm = TRUE),
  avg_rec_win_rate = weighted.mean(rec_win_rate_final, n_req, na.rm = TRUE),
  total_profit = sum(rec_total_profit_final, na.rm = TRUE),
  total_revenue = sum(rec_total_revenue_final, na.rm = TRUE)
), by = direction_vs_current]
fwrite(action_dist, file.path(OUTPUT_DIR, "portfolio_action_distribution.csv"))

# ── 测试期评估（616 的 OOS 日）────────────────────────────────
# 不再用 OOS control/treatment 凸包插值（因为 treatment 可能是降价，会截断提价）。
# 改用跨 dsp 训练出的响应曲线，直接预测 616 在推荐价下的收入/利润。
# 如果 OOS 文件不存在，则跳过测试期评估，只输出训练结果。

if (!file.exists(TEST_PATH)) {
  message(sprintf("\n测试文件不存在：%s，跳过 OOS 评估", TEST_PATH))
  test_summary <- data.table(
    scenario = "OOS skipped (test file not found)",
    n_segments = NA_integer_,
    total_requests = NA_real_,
    avg_price = NA_real_,
    avg_win_rate = NA_real_,
    total_profit = NA_real_,
    total_revenue = NA_real_,
    profit_per_req = NA_real_,
    revenue_per_req = NA_real_,
    revenue_change_vs_control = NA_real_,
    profit_change_vs_control = NA_real_
  )
  fwrite(test_summary, file.path(OUTPUT_DIR, "portfolio_test_summary.csv"))
} else {

test <- fread(TEST_PATH, encoding = "UTF-8")
test <- test[bucket %in% c("control", "treatment")]
for (col in c("fandian_ratio", "dsp_lo", "dsp_hi")) test[, (col) := as.numeric(get(col))]
if ("dsp_id" %in% names(test)) test <- test[dsp_id == DSP_ID]

test[, win_rate := ifelse(requests > 0, wins / requests, 0)]
test[, profit_per_req_bid_bid := ifelse(requests > 0, profit_bid_bid / requests, 0)]
test[, revenue_per_req_bid_bid := ifelse(requests > 0, revenue_bid_bid / requests, 0)]
test[, n_req := requests]

test_wide <- dcast(
  test,
  os_label + pkg_name + hour_group + fandian_ratio + dsp_lo + dsp_hi ~ bucket,
  value.var = c("avg_ssp_bid", "win_rate", "revenue_per_req_bid_bid", "profit_per_req_bid_bid", "n_req")
)

for (prefix in c("control", "treatment")) {
  for (m in c("avg_ssp_bid", "win_rate", "revenue_per_req_bid_bid", "profit_per_req_bid_bid", "n_req")) {
    col <- paste0(m, "_", prefix)
    if (!col %in% names(test_wide)) test_wide[, (col) := NA_real_]
  }
}

# 合并推荐价、当前价和 0803 实际 control/treatment
test_eval <- merge(
  rec_out[, c(..seg_cols, "rec_price_final", "p_current")],
  test_wide,
  by = seg_cols,
  all.x = TRUE
)
# 只保留 0803 有 control 流量的 segment
test_eval <- test_eval[!is.na(n_req_control) & n_req_control > 0]

# 用跨 dsp 响应曲线预测指定价格下的指标
predict_at_price <- function(price_vec) {
  n_rows <- nrow(test_eval)
  out <- data.table(
    win_rate = numeric(n_rows),
    revenue  = numeric(n_rows),
    profit   = numeric(n_rows)
  )
  for (i in seq_len(n_rows)) {
    seg_key <- test_eval[i, ..seg_cols]
    seg_resp <- resp[seg_key, on = seg_cols, nomatch = NULL]
    if (nrow(seg_resp) >= 2) {
      res <- interp_at(price_vec[i], seg_resp[, .(price, win_rate, revenue, profit)])
      out[i, win_rate := res$win_rate]
      out[i, revenue  := res$revenue]
      out[i, profit   := res$profit]
    } else {
      out[i, win_rate := NA_real_]
      out[i, revenue  := NA_real_]
      out[i, profit   := NA_real_]
    }
  }
  out
}

pred_rec <- predict_at_price(test_eval$rec_price_final)
pred_current <- predict_at_price(test_eval$p_current)

test_eval[, model_win_rate_rec := pred_rec$win_rate]
test_eval[, model_revenue_rec  := pred_rec$revenue]
test_eval[, model_profit_rec   := pred_rec$profit]
test_eval[, model_win_rate_current := pred_current$win_rate]
test_eval[, model_revenue_current  := pred_current$revenue]
test_eval[, model_profit_current   := pred_current$profit]

test_eval[, rec_total_revenue_test := n_req_control * model_revenue_rec]
test_eval[, rec_total_profit_test  := n_req_control * model_profit_rec]
test_eval[, current_total_revenue_test := n_req_control * model_revenue_current]
test_eval[, current_total_profit_test  := n_req_control * model_profit_current]

fwrite(test_eval, file.path(OUTPUT_DIR, "portfolio_test_segments.csv"))

test_summary <- data.table(
  scenario = c("0803 control（实际）", "0803 treatment（实际）", "v2c 推荐价（跨 dsp 曲线预测）", "v2c 当前价（跨 dsp 曲线预测）"),
  n_segments = c(nrow(test_eval), nrow(test_eval), nrow(test_eval), nrow(test_eval)),
  total_requests = c(
    test_eval[, sum(n_req_control, na.rm = TRUE)],
    test_eval[, sum(n_req_control, na.rm = TRUE)],
    test_eval[, sum(n_req_control, na.rm = TRUE)],
    test_eval[, sum(n_req_control, na.rm = TRUE)]
  ),
  avg_price = c(
    test_eval[, weighted.mean(avg_ssp_bid_control, n_req_control, na.rm = TRUE)],
    test_eval[, weighted.mean(avg_ssp_bid_treatment, n_req_control, na.rm = TRUE)],
    test_eval[, weighted.mean(rec_price_final, n_req_control, na.rm = TRUE)],
    test_eval[, weighted.mean(p_current, n_req_control, na.rm = TRUE)]
  ),
  avg_win_rate = c(
    test_eval[, weighted.mean(win_rate_control, n_req_control, na.rm = TRUE)],
    test_eval[, weighted.mean(win_rate_treatment, n_req_control, na.rm = TRUE)],
    test_eval[, weighted.mean(model_win_rate_rec, n_req_control, na.rm = TRUE)],
    test_eval[, weighted.mean(model_win_rate_current, n_req_control, na.rm = TRUE)]
  ),
  total_profit = c(
    test_eval[, sum(n_req_control * profit_per_req_bid_bid_control, na.rm = TRUE)],
    test_eval[, sum(n_req_control * profit_per_req_bid_bid_treatment, na.rm = TRUE)],
    test_eval[, sum(rec_total_profit_test, na.rm = TRUE)],
    test_eval[, sum(current_total_profit_test, na.rm = TRUE)]
  ),
  total_revenue = c(
    test_eval[, sum(n_req_control * revenue_per_req_bid_bid_control, na.rm = TRUE)],
    test_eval[, sum(n_req_control * revenue_per_req_bid_bid_treatment, na.rm = TRUE)],
    test_eval[, sum(rec_total_revenue_test, na.rm = TRUE)],
    test_eval[, sum(current_total_revenue_test, na.rm = TRUE)]
  )
)
test_summary[, profit_per_req := total_profit / total_requests]
test_summary[, revenue_per_req := total_revenue / total_requests]
test_summary[, revenue_change_vs_control := total_revenue / test_summary[scenario == "0803 control（实际）", total_revenue] - 1]
test_summary[, profit_change_vs_control := total_profit - test_summary[scenario == "0803 control（实际）", total_profit]]

fwrite(test_summary, file.path(OUTPUT_DIR, "portfolio_test_summary.csv"))

}  # end if file.exists(TEST_PATH)

message("\n=== 训练期组合优化汇总 (v2c，跨 dsp 响应) ===")
print(train_summary, row.names = FALSE)
message("\n=== OOS 测试期汇总 (v2c 推荐价模拟，dsp=616) ===")
print(test_summary, row.names = FALSE)
message("\n── 训练期方向分布 ──")
print(action_dist, row.names = FALSE)
message(sprintf("\n结果保存：%s", OUTPUT_DIR))
message("\n✅ 完成")
