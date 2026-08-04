# ============================================================
#  Segment-level 组合优化：训练期拟合 + 测试期评估
#
#  训练期（默认 0728/0731）拟合控制价 p0 与 4d 降价 p1 之间的线性响应，
#  允许在 p0 以上按相同斜率线性外推提价；
#  通过连续背包在全局利润约束下最大化收入；
#  最后用 0801 测试期数据评估推荐价的真实效果。
#
#  用法：
#    Rscript optimize_portfolio_eval.R [dsp_id] [profit_metric] [profit_floor] [max_raise_ratio]
#
#  参数：
#    dsp_id         : 默认 616
#    profit_metric  : bid_bid 或 final_final，默认 bid_bid
#    profit_floor   : 全局最低总利润（默认 0）
#    max_raise_ratio: 相对当前价最高可提价比例（默认 0.02）
#
#  输出：
#    output_all/online_effect/portfolio_<metric>_extrap<ratio>_eval_dsp<dsp_id>/
#      - portfolio_recommendations.csv
#      - portfolio_action_distribution.csv
#      - portfolio_train_summary.csv
#      - portfolio_test_summary.csv
#      - portfolio_test_segments.csv
# ============================================================

library(data.table)

args <- commandArgs(trailingOnly = TRUE)
DSP_ID         <- if (length(args) >= 1) args[1] else "616"
PROFIT_METRIC  <- if (length(args) >= 2) args[2] else "bid_bid"
PROFIT_FLOOR   <- if (length(args) >= 3) as.numeric(args[3]) else 0
MAX_RAISE_RATIO<- if (length(args) >= 4) as.numeric(args[4]) else 0.02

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
  paste0("portfolio_", PROFIT_METRIC, "_extrap", sprintf("%.0f", MAX_RAISE_RATIO*100),
         "_eval_dsp", DSP_ID)
)
dir.create(OUTPUT_DIR, showWarnings = FALSE, recursive = TRUE)

seg_cols <- c("dsp_id", "os_label", "pkg_name", "hour_group", "fandian_ratio", "dsp_lo", "dsp_hi")

# ── 读取训练/测试 tradeoff ───────────────────────────────────
train <- fread(file.path(TRADE_DIR, "segment_tradeoff_train.csv"), encoding = "UTF-8")
test  <- fread(file.path(TRADE_DIR, "segment_tradeoff_test.csv"),  encoding = "UTF-8")

# 选择口径
if (PROFIT_METRIC == "bid_bid") {
  train[, pi0 := profit_per_req_bid_bid_control]
  train[, pi1 := profit_per_req_bid_bid_treatment]
  train[, r0 := revenue_per_req_bid_bid_control]
  train[, r1 := revenue_per_req_bid_bid_treatment]
  test[, pi0 := profit_per_req_bid_bid_control]
  test[, pi1 := profit_per_req_bid_bid_treatment]
  test[, r0 := revenue_per_req_bid_bid_control]
  test[, r1 := revenue_per_req_bid_bid_treatment]
} else {
  train[, pi0 := profit_per_req_final_final_control]
  train[, pi1 := profit_per_req_final_final_treatment]
  train[, r0 := revenue_per_req_final_final_control]
  train[, r1 := revenue_per_req_final_final_treatment]
  test[, pi0 := profit_per_req_final_final_control]
  test[, pi1 := profit_per_req_final_final_treatment]
  test[, r0 := revenue_per_req_final_final_control]
  test[, r1 := revenue_per_req_final_final_treatment]
}

train[, p0 := avg_ssp_bid_control]
train[, p1 := avg_ssp_bid_treatment]
train[, w0 := win_rate_control]
train[, w1 := win_rate_treatment]
train[, n_req := (requests_control + requests_treatment) / 2]

test[, p0 := avg_ssp_bid_control]
test[, p1 := avg_ssp_bid_treatment]
test[, w0 := win_rate_control]
test[, w1 := win_rate_treatment]
test[, n_req := (requests_control + requests_treatment) / 2]

# 只保留训练期 p1 < p0 的 segment
opt_dt <- train[p1 < p0 & p0 > 0]

# 外推最高价 p2
opt_dt[, p2 := p0 * (1 + MAX_RAISE_RATIO)]
opt_dt[, r2 := r0 + (p2 - p0) * (r0 - r1) / (p0 - p1)]
opt_dt[, pi2 := pi0 + (p2 - p0) * (pi0 - pi1) / (p0 - p1)]
opt_dt[, w2 := w0 + (p2 - p0) * (w0 - w1) / (p0 - p1)]

# 支配关系
opt_dt[, p0_dominates := (pi0 >= pi1) & (r0 >= r1) & (r0 >= r2)]
opt_dt[, p1_dominates := (pi1 >= pi0) & (r1 >= r0)]
opt_dt[, p2_dominates := (pi2 >= pi0) & (pi2 >= pi1) & (r2 >= r0) & (r2 >= r1)]

# ── 构建候选项目 ─────────────────────────────────────────────
projects_list <- list()

for (i in seq_len(nrow(opt_dt))) {
  row <- opt_dt[i]

  # 项目 0→1：从 4d 价提到当前价
  delta_pi_01 <- row$pi0 - row$pi1
  delta_r_01  <- row$r0 - row$r1
  if (delta_r_01 > 0) {
    cost_01 <- -delta_pi_01 * row$n_req
    slope_01 <- ifelse(cost_01 > 0, delta_r_01 * row$n_req / cost_01, Inf)
    projects_list[[length(projects_list) + 1]] <- data.table(
      seg_idx = i,
      from_price = row$p1,
      to_price = row$p0,
      from_frac = 0,
      to_frac = 1,
      cost_pi = cost_01,
      gain_r = delta_r_01 * row$n_req,
      slope = slope_01
    )
  }

  # 项目 1→2：从当前价提到外推最高价
  delta_pi_12 <- row$pi2 - row$pi0
  delta_r_12  <- row$r2 - row$r0
  if (delta_r_12 > 0) {
    cost_12 <- -delta_pi_12 * row$n_req
    slope_12 <- ifelse(cost_12 > 0, delta_r_12 * row$n_req / cost_12, Inf)
    projects_list[[length(projects_list) + 1]] <- data.table(
      seg_idx = i,
      from_price = row$p0,
      to_price = row$p2,
      from_frac = 1,
      to_frac = 2,
      cost_pi = cost_12,
      gain_r = delta_r_12 * row$n_req,
      slope = slope_12
    )
  }
}

projects <- rbindlist(projects_list, use.names = TRUE, fill = TRUE)

# ── 连续背包求解 ─────────────────────────────────────────────
initial_profit <- opt_dt[, sum(n_req * pi1, na.rm = TRUE)]
budget <- initial_profit - PROFIT_FLOOR
message(sprintf("全部 segment 降到 4d 价后的训练期总利润: %.2f", initial_profit))
message(sprintf("利润底线: %.2f, 可分配预算: %.2f", PROFIT_FLOOR, budget))

opt_dt[, rec_frac := 0]

# 先执行“免费”项目：cost_pi <= 0 且能增加收入
free_projects <- projects[cost_pi <= 0 & gain_r > 0]
if (nrow(free_projects) > 0) {
  for (j in seq_len(nrow(free_projects))) {
    prj <- free_projects[j]
    opt_dt[prj$seg_idx, rec_frac := pmax(rec_frac, prj$to_frac)]
    budget <- budget - prj$cost_pi
  }
}

# 剩余项目按 slope 降序分配预算
paid_projects <- projects[!(cost_pi <= 0 & gain_r > 0)][order(-slope)]
remaining_budget <- budget

if (nrow(paid_projects) > 0) {
  for (j in seq_len(nrow(paid_projects))) {
    if (remaining_budget <= 0) break
    prj <- paid_projects[j]
    seg_idx <- prj$seg_idx
    current_frac <- opt_dt[seg_idx, rec_frac]
    if (current_frac >= prj$to_frac) next

    extra_cost <- prj$cost_pi
    if (extra_cost <= remaining_budget) {
      opt_dt[seg_idx, rec_frac := prj$to_frac]
      remaining_budget <- remaining_budget - extra_cost
    } else {
      frac_within_project <- remaining_budget / extra_cost
      new_frac <- prj$from_frac + frac_within_project * (prj$to_frac - prj$from_frac)
      opt_dt[seg_idx, rec_frac := new_frac]
      remaining_budget <- 0
    }
  }
}

# 支配点覆盖
opt_dt[p0_dominates == TRUE, rec_frac := 1]
opt_dt[p1_dominates == TRUE, rec_frac := 0]
opt_dt[p2_dominates == TRUE, rec_frac := 2]

# 根据 fraction 计算推荐价与训练期期望指标
opt_dt[, rec_price := ifelse(rec_frac <= 1,
                              p1 + rec_frac * (p0 - p1),
                              p0 + (rec_frac - 1) * (p2 - p0))]
opt_dt[, rec_win_rate := ifelse(rec_frac <= 1,
                                 w1 + rec_frac * (w0 - w1),
                                 w0 + (rec_frac - 1) * (w2 - w0))]
opt_dt[, rec_revenue_per_req := ifelse(rec_frac <= 1,
                                        r1 + rec_frac * (r0 - r1),
                                        r0 + (rec_frac - 1) * (r2 - r0))]
opt_dt[, rec_profit_per_req := ifelse(rec_frac <= 1,
                                       pi1 + rec_frac * (pi0 - pi1),
                                       pi0 + (rec_frac - 1) * (pi2 - pi0))]

# ── 跨 dsp_tier 单调性后处理 ──────────────────────────────────
recompute_metrics <- function(price_vec) {
  fr <- ifelse(price_vec > opt_dt$p0,
               1 + (price_vec - opt_dt$p0) / (opt_dt$p2 - opt_dt$p0),
               (price_vec - opt_dt$p1) / (opt_dt$p0 - opt_dt$p1))
  wr <- pmin(pmax(
    opt_dt$w1 + fr * (opt_dt$w0 - opt_dt$w1) +
      ifelse(fr > 1, (fr - 1) * (opt_dt$w2 - opt_dt$w0), 0),
    0), 1)
  rev_req <- pmax(
    opt_dt$r1 + fr * (opt_dt$r0 - opt_dt$r1) +
      ifelse(fr > 1, (fr - 1) * (opt_dt$r2 - opt_dt$r0), 0),
    0)
  prof_req <- rev_req - price_vec * wr
  list(
    total_profit = sum(opt_dt$n_req * prof_req, na.rm = TRUE),
    total_revenue = sum(opt_dt$n_req * rev_req, na.rm = TRUE)
  )
}

mono_keys <- c("dsp_id", "os_label", "pkg_name", "hour_group", "fandian_ratio")
opt_dt[, row_id := .I]

mono_up_dt <- opt_dt[, .(row_id = .I, rec_price_mono_up = {
  x <- rec_price
  n <- length(x)
  for (k in 2:n) x[k] <- max(x[k], x[k-1], na.rm = TRUE)
  x
}), by = mono_keys]

mono_down_dt <- opt_dt[, .(row_id = .I, rec_price_mono_down = {
  x <- rec_price
  n <- length(x)
  for (k in (n-1):1) x[k] <- min(x[k], x[k+1], na.rm = TRUE)
  x
}), by = mono_keys]

opt_dt <- merge(opt_dt, mono_up_dt[, .(row_id, rec_price_mono_up)], by = "row_id", all.x = TRUE)
opt_dt <- merge(opt_dt, mono_down_dt[, .(row_id, rec_price_mono_down)], by = "row_id", all.x = TRUE)

metrics_up   <- recompute_metrics(opt_dt$rec_price_mono_up)
metrics_down <- recompute_metrics(opt_dt$rec_price_mono_down)
metrics_none <- recompute_metrics(opt_dt$rec_price)

message(sprintf("\n跨 tier 单调性候选（训练期）：\n  不调整: 利润 %.2f, 收入 %.2f\n  mono_up: 利润 %.2f, 收入 %.2f\n  mono_down: 利润 %.2f, 收入 %.2f",
                metrics_none$total_profit, metrics_none$total_revenue,
                metrics_up$total_profit, metrics_up$total_revenue,
                metrics_down$total_profit, metrics_down$total_revenue))

chosen <- "none"
opt_dt[, rec_price_final := rec_price]
if (metrics_up$total_profit >= PROFIT_FLOOR & metrics_up$total_revenue >= metrics_down$total_revenue) {
  opt_dt[, rec_price_final := rec_price_mono_up]
  chosen <- "up"
} else if (metrics_down$total_profit >= PROFIT_FLOOR) {
  opt_dt[, rec_price_final := rec_price_mono_down]
  chosen <- "down"
}
message(sprintf("选择单调性方案：%s", chosen))

# 重新基于最终价格计算训练期指标
opt_dt[, rec_frac_final := ifelse(rec_price_final > p0,
                                  1 + (rec_price_final - p0) / (p2 - p0),
                                  (rec_price_final - p1) / (p0 - p1))]
opt_dt[, rec_win_rate_final := pmin(pmax(
  w1 + rec_frac_final * (w0 - w1) +
    ifelse(rec_frac_final > 1, (rec_frac_final - 1) * (w2 - w0), 0),
  0), 1)]
opt_dt[, rec_revenue_per_req_final := pmax(
  r1 + rec_frac_final * (r0 - r1) +
    ifelse(rec_frac_final > 1, (rec_frac_final - 1) * (r2 - r0), 0),
  0)]
opt_dt[, rec_profit_per_req_final := rec_revenue_per_req_final - rec_price_final * rec_win_rate_final]

EPS <- 1e-9
opt_dt[, direction_vs_current := ifelse(rec_price_final < p0 - EPS, "lower",
                                         ifelse(rec_price_final > p0 + EPS, "raise", "same"))]
opt_dt[, action_vs_4d := ifelse(rec_price_final > p1 + EPS, "raise_from_4d",
                                 ifelse(rec_price_final < p1 - EPS, "lower_than_4d", "keep_4d"))]
opt_dt[, price_ratio_to_current := rec_price_final / p0]

opt_dt[, rec_total_profit_final := n_req * rec_profit_per_req_final]
opt_dt[, rec_total_revenue_final := n_req * rec_revenue_per_req_final]

# ── 输出推荐表 ───────────────────────────────────────────────
out_cols <- c(seg_cols,
              "n_req", "requests_control", "requests_treatment",
              "p0", "p1", "p2", "rec_price", "rec_price_final", "price_ratio_to_current",
              "w0", "w1", "w2", "rec_win_rate_final",
              "pi0", "pi1", "pi2", "rec_profit_per_req_final",
              "r0", "r1", "r2", "rec_revenue_per_req_final",
              "rec_total_profit_final", "rec_total_revenue_final",
              "rec_frac_final", "direction_vs_current", "action_vs_4d")
rec_out <- opt_dt[, ..out_cols]
fwrite(rec_out, file.path(OUTPUT_DIR, "portfolio_recommendations.csv"))

# ── 训练期汇总 ───────────────────────────────────────────────
train_summary <- data.table(
  scenario = c("全部 control（当前价）", "全部 4d 降价", "组合优化后"),
  total_requests = c(
    opt_dt[, sum(n_req)],
    opt_dt[, sum(n_req)],
    opt_dt[, sum(n_req)]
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
train_summary[, revenue_change_vs_control := (total_revenue / train_summary[scenario == "全部 control（当前价）", total_revenue] - 1)]
train_summary[, revenue_change_vs_4d := (total_revenue / train_summary[scenario == "全部 4d 降价", total_revenue] - 1)]

fwrite(train_summary, file.path(OUTPUT_DIR, "portfolio_train_summary.csv"))

# ── 方向分布 ─────────────────────────────────────────────────
action_dist <- opt_dt[, .(
  n_segments = .N,
  total_requests = sum(n_req),
  avg_rec_price = weighted.mean(rec_price_final, n_req, na.rm = TRUE),
  avg_rec_win_rate = weighted.mean(rec_win_rate_final, n_req, na.rm = TRUE),
  total_profit = sum(rec_total_profit_final, na.rm = TRUE),
  total_revenue = sum(rec_total_revenue_final, na.rm = TRUE)
), by = .(direction_vs_current, action_vs_4d)]
fwrite(action_dist, file.path(OUTPUT_DIR, "portfolio_action_distribution.csv"))

# ── 测试期评估 ───────────────────────────────────────────────
# 由于各天的当前价 p0 会波动，这里把推荐价表示为“相对训练期当前价的比例”，
# 在测试期按同比例施加到测试期当前价上，再按测试期的 p0/p1 响应做插值/外推。
rec_eval <- rec_out[, c(..seg_cols, "price_ratio_to_current")]
test_eval <- merge(rec_eval, test, by = seg_cols, all.x = TRUE)

# 只保留测试期也有双桶数据的 segment
test_eval <- test_eval[!is.na(p0) & !is.na(p1) & p1 < p0 & p0 > 0]

test_eval[, rec_price_test := price_ratio_to_current * p0]

test_eval[, rec_frac_test := ifelse(rec_price_test > p0,
                                    1 + (rec_price_test - p0) / (p0 - p1),
                                    (rec_price_test - p1) / (p0 - p1))]
test_eval[, rec_win_rate_test := pmin(pmax(
  w1 + rec_frac_test * (w0 - w1) +
    ifelse(rec_frac_test > 1, (rec_frac_test - 1) * (w0 - w1), 0),
  0), 1)]
test_eval[, rec_revenue_per_req_test := pmax(
  r1 + rec_frac_test * (r0 - r1) +
    ifelse(rec_frac_test > 1, (rec_frac_test - 1) * (r0 - r1), 0),
  0)]
test_eval[, rec_profit_per_req_test := rec_revenue_per_req_test - rec_price_test * rec_win_rate_test]

# 如果推荐价低于测试期 p1，直接截断到 p1（通常不会发生）
test_eval[rec_price_test < p1, rec_win_rate_test := w1]
test_eval[rec_price_test < p1, rec_revenue_per_req_test := r1]
test_eval[rec_price_test < p1, rec_profit_per_req_test := pi1]

test_eval[, rec_total_profit_test := n_req * rec_profit_per_req_test]
test_eval[, rec_total_revenue_test := n_req * rec_revenue_per_req_test]

test_eval[, direction_vs_current_test := ifelse(rec_price_test < p0 - EPS, "lower",
                                                 ifelse(rec_price_test > p0 + EPS, "raise", "same"))]

fwrite(test_eval, file.path(OUTPUT_DIR, "portfolio_test_segments.csv"))

test_summary <- data.table(
  scenario = c("全部 control（当前价）", "全部 4d 降价", "组合优化后"),
  n_segments = c(
    nrow(test_eval),
    nrow(test_eval),
    nrow(test_eval)
  ),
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
test_summary[, revenue_change_vs_control := (total_revenue / test_summary[scenario == "全部 control（当前价）", total_revenue] - 1)]
test_summary[, revenue_change_vs_4d := (total_revenue / test_summary[scenario == "全部 4d 降价", total_revenue] - 1)]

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
message("\n=== 训练期组合优化汇总 ===")
print(train_summary, row.names = FALSE)
message("\n=== 测试期组合优化汇总 ===")
print(test_summary, row.names = FALSE)
message("\n── 训练期方向分布 ──")
print(action_dist, row.names = FALSE)
message(sprintf("\n结果保存：%s", OUTPUT_DIR))
message("\n✅ 完成")
