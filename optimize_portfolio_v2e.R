# ============================================================
#  Portfolio v2e：全局跨 DSP 响应曲线 + per-segment control 校准
#
#  解决 v2d 覆盖率太低的问题：
#    - 不再要求每个 segment 有独立的跨 DSP 响应点；
#    - 用所有 segment 的跨 DSP 数据拟合一条全局的 "价格/有效收入 vs 赢价率" 曲线；
#    - 对每个 segment，用其 dsp=616 control 点做水平校准；
#    - 只要有 control 观测的 segment 就能优化，覆盖率接近 100%。
#
#  输入：build_response_points_cross_dsp.R 产出的
#        response_points.csv + current_price.csv + segment_weights_616.csv
#  输出：绝对推荐价、训练期汇总、测试期汇总
#
#  用法：
#    Rscript optimize_portfolio_v2e.R \
#      [response_points_dir] [test_segment_level_csv] [safety_buffer] [n_grid]
# ============================================================

library(data.table)

args <- commandArgs(trailingOnly = TRUE)
RESP_DIR    <- if (length(args) >= 1) args[1] else {
  "output_all/online_effect/response_points_cross_dsp_20260803_20260804_20260805_dsp616"
}
TEST_PATH   <- if (length(args) >= 2) args[2] else {
  file.path(dirname(RESP_DIR), "segment_level_dsp616_20260805.csv")
}
SAFETY_BUFFER <- if (length(args) >= 3) as.numeric(args[3]) else 100
N_GRID        <- if (length(args) >= 4) as.integer(args[4]) else 101L

METRIC <- "final_final"
PROFIT_SAFETY_FACTOR <- 0.99

seg_cols <- c("os_label", "pkg_name", "hour_group", "fandian_ratio", "dsp_lo", "dsp_hi")
mono_keys <- c("os_label", "pkg_name", "hour_group", "fandian_ratio")

DSP_ID <- as.integer(gsub(".*_dsp", "", RESP_DIR))

OUTPUT_DIR <- file.path(
  "output_all/online_effect",
  paste0("portfolio_v2e_", METRIC,
         "_sb", SAFETY_BUFFER,
         "_g", N_GRID,
         "_dsp", DSP_ID)
)
dir.create(OUTPUT_DIR, showWarnings = FALSE, recursive = TRUE)

# ── 读取响应点、current price、616 权重 ───────────────────────
resp <- fread(file.path(RESP_DIR, "response_points.csv"), encoding = "UTF-8")
current_dt <- fread(file.path(RESP_DIR, "current_price.csv"), encoding = "UTF-8")
weights_dt <- fread(file.path(RESP_DIR, "segment_weights_616.csv"), encoding = "UTF-8")

for (col in c("fandian_ratio", "dsp_lo", "dsp_hi")) {
  resp[, (col) := as.numeric(get(col))]
  current_dt[, (col) := as.numeric(get(col))]
  weights_dt[, (col) := as.numeric(get(col))]
}

need_current_cols <- c(seg_cols, "p_current", "wr_616", "eff_rev_616",
                       "profit_per_req_final_final_616")
missing <- setdiff(need_current_cols, names(current_dt))
if (length(missing) > 0) {
  stop(sprintf("current_price.csv 缺少 v2e 必需列：%s。",
               paste(missing, collapse = ", ")))
}

# 过滤有效 segment：只要有正当前价和正请求量即可。
# wr_616 == 0 或 eff_rev_616 极小的 segment 不丢弃，改为后续用未校准的全局曲线。
seg_meta <- current_dt[
  !is.na(p_current) & p_current > 0 &
  !is.na(n_req_616) & n_req_616 > 0,
  c(..seg_cols, "p_current", "wr_616", "eff_rev_616",
    "profit_per_req_final_final_616", "n_req_616")
]
# 给 eff_rev_616 一个极小正 floor，避免后面除零/零价
seg_meta[, eff_rev_616 := pmax(eff_rev_616, 1e-12, na.rm = TRUE)]
seg_meta[, calibrated := wr_616 > 0]
if (nrow(seg_meta) == 0) stop("没有可用于目标 dsp 的有效 segment")

# ── 用跨 DSP 数据拟合全局归一化响应曲线 ───────────────────────
# 把每个响应点除以该 segment 的有效收入，得到 price_ratio = price / eff_rev
resp_norm <- merge(resp, current_dt[, c(..seg_cols, "eff_rev_616")], by = seg_cols, all.x = TRUE)
resp_norm <- resp_norm[!is.na(eff_rev_616) & eff_rev_616 > 0 &
                        !is.na(price) & price > 0 &
                        !is.na(win_rate) & win_rate >= 0 &
                        requests >= 30]
resp_norm[, price_ratio := price / eff_rev_616]
resp_norm[, price_ratio := pmin(price_ratio, 2.0)]  # 防止异常大值

# 按 price_ratio 排序后做 isotonic 回归（非降）
setorderv(resp_norm, "price_ratio")
global_iso <- isoreg(resp_norm$price_ratio, resp_norm$win_rate)
global_r <- resp_norm$price_ratio
global_wr_iso <- global_iso$yf

# 相同 price_ratio 只保留一个（取平均）
agg_global <- resp_norm[, .(
  win_rate = weighted.mean(win_rate, requests, na.rm = TRUE),
  requests = sum(requests, na.rm = TRUE)
), by = price_ratio]
setorderv(agg_global, "price_ratio")
global_iso2 <- isoreg(agg_global$price_ratio, agg_global$win_rate)
global_r2 <- agg_global$price_ratio
global_wr2 <- global_iso2$yf

predict_global_wr <- function(r) {
  approx(global_r2, global_wr2, xout = r, rule = 2)$y
}

# ── 每个 segment 的校准曲线 ──────────────────────────────────
N <- nrow(seg_meta)
curves <- vector("list", N)

price_grid  <- matrix(NA_real_, nrow = N, ncol = N_GRID)
revenue_grid <- matrix(NA_real_, nrow = N, ncol = N_GRID)
profit_grid  <- matrix(NA_real_, nrow = N, ncol = N_GRID)
winrate_grid <- matrix(NA_real_, nrow = N, ncol = N_GRID)

for (i in seq_len(N)) {
  pc   <- seg_meta[i, p_current]
  wr_c <- seg_meta[i, wr_616]
  eff  <- seg_meta[i, eff_rev_616]

  r_current <- pc / eff
  wr_global_at_current <- predict_global_wr(r_current)
  if (is.na(wr_global_at_current) || wr_global_at_current <= 0) {
    wr_global_at_current <- mean(global_wr2, na.rm = TRUE)
  }
  # 如果 control 赢价率为 0 或缺失，不丢弃，改用未校准的全局曲线
  scale <- if (wr_c > 0) wr_c / wr_global_at_current else 1.0

  r_grid <- seq(0, PROFIT_SAFETY_FACTOR, length.out = N_GRID)
  pg <- r_grid * eff
  wr_model <- pmin(pmax(predict_global_wr(r_grid) * scale, 0), 1)

  price_grid[i, ]  <- pg
  winrate_grid[i, ] <- wr_model
  revenue_grid[i, ] <- wr_model * eff
  profit_grid[i, ]  <- wr_model * (eff - pg)
  curves[[i]] <- list(scale = scale, eff = eff, r_current = r_current, wr_c = wr_c)
}

# ── 利润 floor ────────────────────────────────────────────────
control_total_profit <- seg_meta[, sum(n_req_616 * profit_per_req_final_final_616, na.rm = TRUE)]
target_profit <- control_total_profit + SAFETY_BUFFER
message(sprintf("训练期 dsp=616 control 总利润：%.2f，目标利润 floor：%.2f",
                control_total_profit, target_profit))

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
  sum(seg_meta$n_req_616 * res[, "rec_profit"], na.rm = TRUE)
}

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
seg_meta[, seg_id := .I]
seg_meta[, rec_price_final := rec_price]

# ── 全局最优 price ratio（v2e 连续曲线生产表使用）────────────
seg_meta[, price_ratio_opt := rec_price_final / eff_rev_616]
OPTIMAL_PRICE_RATIO <- seg_meta[, weighted.mean(price_ratio_opt, n_req_616, na.rm = TRUE)]
fwrite(data.table(optimal_price_ratio = OPTIMAL_PRICE_RATIO, best_lambda = best_lambda),
       file.path(OUTPUT_DIR, "optimal_price_ratio.csv"))
message(sprintf("全局最优 price_ratio: %.6f (lambda=%.6f)", OPTIMAL_PRICE_RATIO, best_lambda))

# ── 跨 tier 单调性后处理 ──────────────────────────────────────
setorder(seg_meta, os_label, pkg_name, hour_group, fandian_ratio, dsp_lo)
seg_meta[, rec_price_mono_up := cummax(rec_price), by = mono_keys]
seg_meta[, rec_price_mono_down := rev(cummin(rev(rec_price))), by = mono_keys]
setorder(seg_meta, row_id)

predict_at_price_vec <- function(price_vec) {
  n_seg <- nrow(seg_meta)
  rev_vec <- numeric(n_seg)
  prof_vec <- numeric(n_seg)
  wr_vec <- numeric(n_seg)
  for (i in seq_len(n_seg)) {
    eff <- seg_meta[i, eff_rev_616]
    r <- price_vec[i] / eff
    wr <- predict_global_wr(r) * curves[[i]]$scale
    wr <- pmin(pmax(wr, 0), 1)
    rev_vec[i] <- wr * eff
    prof_vec[i] <- wr * (eff - price_vec[i])
    wr_vec[i] <- wr
  }
  list(rev = rev_vec, prof = prof_vec, wr = wr_vec)
}

m_none <- predict_at_price_vec(seg_meta$rec_price)
m_up   <- predict_at_price_vec(seg_meta$rec_price_mono_up)
m_down <- predict_at_price_vec(seg_meta$rec_price_mono_down)

m_none_total <- list(
  total_revenue = sum(seg_meta$n_req_616 * m_none$rev, na.rm = TRUE),
  total_profit  = sum(seg_meta$n_req_616 * m_none$prof, na.rm = TRUE),
  avg_win_rate  = weighted.mean(m_none$wr, seg_meta$n_req_616, na.rm = TRUE),
  avg_price     = weighted.mean(seg_meta$rec_price, seg_meta$n_req_616, na.rm = TRUE)
)
m_up_total <- list(
  total_revenue = sum(seg_meta$n_req_616 * m_up$rev, na.rm = TRUE),
  total_profit  = sum(seg_meta$n_req_616 * m_up$prof, na.rm = TRUE),
  avg_win_rate  = weighted.mean(m_up$wr, seg_meta$n_req_616, na.rm = TRUE),
  avg_price     = weighted.mean(seg_meta$rec_price_mono_up, seg_meta$n_req_616, na.rm = TRUE)
)
m_down_total <- list(
  total_revenue = sum(seg_meta$n_req_616 * m_down$rev, na.rm = TRUE),
  total_profit  = sum(seg_meta$n_req_616 * m_down$prof, na.rm = TRUE),
  avg_win_rate  = weighted.mean(m_down$wr, seg_meta$n_req_616, na.rm = TRUE),
  avg_price     = weighted.mean(seg_meta$rec_price_mono_down, seg_meta$n_req_616, na.rm = TRUE)
)

message(sprintf("\n跨 tier 单调性候选（训练期）：\n  不调整: 利润 %.2f, 收入 %.2f\n  mono_up: 利润 %.2f, 收入 %.2f\n  mono_down: 利润 %.2f, 收入 %.2f",
                m_none_total$total_profit, m_none_total$total_revenue,
                m_up_total$total_profit,   m_up_total$total_revenue,
                m_down_total$total_profit, m_down_total$total_revenue))

chosen <- "none"
if (m_up_total$total_profit >= target_profit && m_up_total$total_revenue >= m_down_total$total_revenue) {
  seg_meta[, rec_price_final := rec_price_mono_up]
  chosen <- "up"
} else if (m_down_total$total_profit >= target_profit) {
  seg_meta[, rec_price_final := rec_price_mono_down]
  chosen <- "down"
}
message(sprintf("选择单调性方案：%s", chosen))

final_pred <- predict_at_price_vec(seg_meta$rec_price_final)
seg_meta[, rec_win_rate_final   := final_pred$wr]
seg_meta[, rec_revenue_per_req_final := final_pred$rev]
seg_meta[, rec_profit_per_req_final  := final_pred$prof]
seg_meta[, rec_total_revenue_final := n_req_616 * rec_revenue_per_req_final]
seg_meta[, rec_total_profit_final  := n_req_616 * rec_profit_per_req_final]
seg_meta[, price_ratio_to_current := ifelse(!is.na(p_current) & p_current > 0, rec_price_final / p_current, NA_real_)]

EPS <- 1e-9
seg_meta[, direction_vs_current := ifelse(rec_price_final < p_current - EPS, "lower",
                                           ifelse(rec_price_final > p_current + EPS, "raise", "same"))]

out_cols <- c(seg_cols, "seg_id", "n_req_616", "p_current", "eff_rev_616",
              "rec_price", "rec_price_final", "price_ratio_opt", "price_ratio_to_current",
              "wr_616", "rec_win_rate_final", "calibrated",
              "rec_revenue_per_req_final", "rec_profit_per_req_final",
              "rec_total_revenue_final", "rec_total_profit_final",
              "direction_vs_current", "best_lambda")
seg_meta[, best_lambda := best_lambda]
rec_out <- seg_meta[, ..out_cols]
setnames(rec_out, "n_req_616", "n_req")
fwrite(rec_out, file.path(OUTPUT_DIR, "portfolio_recommendations.csv"))

# ── 训练期汇总 ───────────────────────────────────────────────
train_summary <- data.table(
  scenario = c("current price", "组合优化后 v2e"),
  total_requests = c(
    seg_meta[, sum(n_req_616, na.rm = TRUE)],
    seg_meta[, sum(n_req_616, na.rm = TRUE)]
  ),
  avg_price = c(
    seg_meta[, weighted.mean(p_current, n_req_616, na.rm = TRUE)],
    seg_meta[, weighted.mean(rec_price_final, n_req_616, na.rm = TRUE)]
  ),
  avg_win_rate = c(
    seg_meta[, weighted.mean(wr_616, n_req_616, na.rm = TRUE)],
    seg_meta[, weighted.mean(rec_win_rate_final, n_req_616, na.rm = TRUE)]
  ),
  total_profit = c(
    seg_meta[, sum(n_req_616 * profit_per_req_final_final_616, na.rm = TRUE)],
    seg_meta[, sum(rec_total_profit_final, na.rm = TRUE)]
  ),
  total_revenue = c(
    seg_meta[, sum(n_req_616 * wr_616 * eff_rev_616, na.rm = TRUE)],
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
  total_requests = sum(n_req_616, na.rm = TRUE),
  avg_rec_price = weighted.mean(rec_price_final, n_req_616, na.rm = TRUE),
  avg_rec_win_rate = weighted.mean(rec_win_rate_final, n_req_616, na.rm = TRUE),
  total_profit = sum(rec_total_profit_final, na.rm = TRUE),
  total_revenue = sum(rec_total_revenue_final, na.rm = TRUE)
), by = direction_vs_current]
fwrite(action_dist, file.path(OUTPUT_DIR, "portfolio_action_distribution.csv"))

# ── 测试期评估 ───────────────────────────────────────────────
if (!file.exists(TEST_PATH)) {
  message(sprintf("\n测试文件不存在：%s，跳过 OOS 评估", TEST_PATH))
  test_summary <- data.table(
    scenario = "OOS skipped (test file not found)",
    n_segments = NA_integer_, total_requests = NA_real_, avg_price = NA_real_,
    avg_win_rate = NA_real_, total_profit = NA_real_, total_revenue = NA_real_,
    profit_per_req = NA_real_, revenue_per_req = NA_real_,
    revenue_change_vs_control = NA_real_, profit_change_vs_control = NA_real_
  )
  fwrite(test_summary, file.path(OUTPUT_DIR, "portfolio_test_summary.csv"))
} else {

test <- fread(TEST_PATH, encoding = "UTF-8")
test <- test[bucket %in% c("control", "treatment")]
for (col in c("fandian_ratio", "dsp_lo", "dsp_hi")) test[, (col) := as.numeric(get(col))]
if ("dsp_id" %in% names(test)) test <- test[dsp_id == DSP_ID]

test[, win_rate := ifelse(requests > 0, wins / requests, 0)]
test[, profit_per_req_final_final := ifelse(requests > 0, profit_final_final / requests, 0)]
test[, revenue_per_req_final_final := ifelse(requests > 0, revenue_final_final / requests, 0)]

olap_key_cols <- seg_cols

build_olap_eval <- function(test_dt, bucket_name) {
  cols_y <- unique(c(seg_cols, "requests", "avg_ssp_bid", "win_rate",
                     "revenue_per_req_final_final", "profit_per_req_final_final"))
  bdt <- test_dt[bucket == bucket_name, ..cols_y]
  if (nrow(bdt) == 0) return(NULL)
  setnames(bdt, c("dsp_lo", "dsp_hi"), c("dsp_lo_y", "dsp_hi_y"))
  by_y <- seg_cols
  by_y[by_y == "dsp_lo"] <- "dsp_lo_y"
  by_y[by_y == "dsp_hi"] <- "dsp_hi_y"
  setkeyv(bdt, by_y)
  rec_for_olap <- rec_out[, c(..seg_cols, "seg_id", "rec_price_final", "p_current", "eff_rev_616")]
  olap <- foverlaps(rec_for_olap, bdt, by.x = seg_cols, by.y = by_y,
                    type = "any", mult = "all", nomatch = NA)
  olap[, overlap_len := pmin(dsp_hi_y, dsp_hi) - pmax(dsp_lo_y, dsp_lo)]
  olap[, overlap_len := pmax(overlap_len, 0)]
  olap[, weight := overlap_len * requests]
  agg <- olap[!is.na(weight) & weight > 0, .(
    avg_ssp_bid_ = weighted.mean(avg_ssp_bid, weight),
    win_rate_ = weighted.mean(win_rate, weight),
    rev_per_req_ = weighted.mean(revenue_per_req_final_final, weight),
    profit_per_req_ = weighted.mean(profit_per_req_final_final, weight),
    requests_ = sum(requests * overlap_len / pmax(dsp_hi_y - dsp_lo_y, 1e-12), na.rm = TRUE)
  ), by = c(seg_cols, "seg_id", "rec_price_final", "p_current", "eff_rev_616")]
  setnames(agg, c("avg_ssp_bid_", "win_rate_", "rev_per_req_", "profit_per_req_", "requests_"),
           paste0(bucket_name, c("_avg_ssp_bid", "_win_rate", "_rev_per_req", "_profit_per_req", "_requests")))
  agg
}

test_eval_ctl <- build_olap_eval(test, "control")
test_eval_trt <- build_olap_eval(test, "treatment")

test_eval <- rec_out[, c(..seg_cols, "seg_id", "rec_price_final", "p_current", "eff_rev_616")]
test_eval <- merge(test_eval, test_eval_ctl, by = c(seg_cols, "seg_id", "rec_price_final", "p_current", "eff_rev_616"), all.x = TRUE)
if (!is.null(test_eval_trt)) {
  test_eval <- merge(test_eval, test_eval_trt, by = c(seg_cols, "seg_id", "rec_price_final", "p_current", "eff_rev_616"), all.x = TRUE)
}

test_eval <- test_eval[!is.na(control_requests) & control_requests > 0]

if (nrow(test_eval) == 0) {
  message("\nOOS 测试文件存在，但没有与训练 key 匹配的 control 流量，跳过 OOS 评估")
  test_summary <- data.table(
    scenario = "OOS keys not matched",
    n_segments = 0L, total_requests = 0, avg_price = NA_real_, avg_win_rate = NA_real_,
    total_profit = NA_real_, total_revenue = NA_real_, profit_per_req = NA_real_,
    revenue_per_req = NA_real_, revenue_change_vs_control = NA_real_, profit_change_vs_control = NA_real_
  )
  fwrite(test_summary, file.path(OUTPUT_DIR, "portfolio_test_summary.csv"))
} else {

predict_at_price <- function(price_vec) {
  n_rows <- nrow(test_eval)
  out <- data.table(
    win_rate = numeric(n_rows),
    revenue  = numeric(n_rows),
    profit   = numeric(n_rows)
  )
  for (i in seq_len(n_rows)) {
    sid <- test_eval[i, seg_id]
    meta <- if (sid >= 1 && sid <= nrow(seg_meta)) seg_meta[sid] else NULL
    eff <- test_eval[i, eff_rev_616]
    if (is.null(meta) || is.na(eff) || eff <= 0) {
      out[i, win_rate := NA_real_]
      out[i, revenue  := NA_real_]
      out[i, profit   := NA_real_]
      next
    }
    r <- price_vec[i] / eff
    wr <- predict_global_wr(r) * curves[[sid]]$scale
    wr <- pmin(pmax(wr, 0), 1)
    out[i, win_rate := wr]
    out[i, revenue  := wr * eff]
    out[i, profit   := wr * (eff - price_vec[i])]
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

test_eval[, rec_total_revenue_test := control_requests * model_revenue_rec]
test_eval[, rec_total_profit_test  := control_requests * model_profit_rec]
test_eval[, current_total_revenue_test := control_requests * model_revenue_current]
test_eval[, current_total_profit_test  := control_requests * model_profit_current]

fwrite(test_eval, file.path(OUTPUT_DIR, "portfolio_test_segments.csv"))

make_test_row <- function(label, avg_price_col, avg_wr_col, total_rev_col, total_profit_col) {
  data.table(
    scenario = label,
    n_segments = nrow(test_eval),
    total_requests = test_eval[, sum(control_requests, na.rm = TRUE)],
    avg_price = test_eval[, weighted.mean(get(avg_price_col), control_requests, na.rm = TRUE)],
    avg_win_rate = test_eval[, weighted.mean(get(avg_wr_col), control_requests, na.rm = TRUE)],
    total_profit = test_eval[, sum(get(total_profit_col), na.rm = TRUE)],
    total_revenue = test_eval[, sum(get(total_rev_col), na.rm = TRUE)]
  )
}

test_rows <- list(
  make_test_row("OOS control（实际）", "control_avg_ssp_bid", "control_win_rate",
                "control_requests", "control_requests"),
  make_test_row("v2e 推荐价（模型预测）", "rec_price_final", "model_win_rate_rec",
                "rec_total_revenue_test", "rec_total_profit_test"),
  make_test_row("v2e 当前价（模型预测）", "p_current", "model_win_rate_current",
                "current_total_revenue_test", "current_total_profit_test")
)
if ("treatment_requests" %in% names(test_eval)) {
  test_rows[[length(test_rows) + 1]] <- make_test_row("OOS treatment（实际）", "treatment_avg_ssp_bid", "treatment_win_rate",
                                                       "control_requests", "control_requests")
}
test_summary <- rbindlist(test_rows, use.names = TRUE, fill = TRUE)

test_summary[scenario == "OOS control（实际）", `:=`(
  total_revenue = test_eval[, sum(control_requests * control_rev_per_req, na.rm = TRUE)],
  total_profit  = test_eval[, sum(control_requests * control_profit_per_req, na.rm = TRUE)]
)]
if ("treatment_requests" %in% names(test_eval)) {
  test_summary[scenario == "OOS treatment（实际）", `:=`(
    total_revenue = test_eval[, sum(control_requests * treatment_rev_per_req, na.rm = TRUE)],
    total_profit  = test_eval[, sum(control_requests * treatment_profit_per_req, na.rm = TRUE)]
  )]
}

test_summary[, profit_per_req := total_profit / total_requests]
test_summary[, revenue_per_req := total_revenue / total_requests]
ctl_rev <- as.numeric(test_summary[scenario == "OOS control（实际）", total_revenue])
ctl_profit <- as.numeric(test_summary[scenario == "OOS control（实际）", total_profit])
test_summary[, revenue_change_vs_control := total_revenue / ctl_rev - 1]
test_summary[ctl_rev <= 0, revenue_change_vs_control := NA_real_]
test_summary[, profit_change_vs_control := total_profit - ctl_profit]

fwrite(test_summary, file.path(OUTPUT_DIR, "portfolio_test_summary.csv"))

}  # end if nrow(test_eval) == 0

}  # end if file.exists(TEST_PATH)

message("\n=== 训练期组合优化汇总 (v2e，全局响应曲线 + control 校准) ===")
print(train_summary, row.names = FALSE)
message("\n=== OOS 测试期汇总 (v2e 推荐价模拟，dsp=616) ===")
print(test_summary, row.names = FALSE)
message("\n── 训练期方向分布 ──")
print(action_dist, row.names = FALSE)
message(sprintf("\n结果保存：%s", OUTPUT_DIR))
message("\n✅ 完成")
