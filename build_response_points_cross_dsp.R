# ============================================================
#  把跨 dsp_id 的 segment_level 数据合并成 per-segment 响应点表
#
#  输入：query_cross_dsp_segment_effect.R 产出的
#       segment_level_cross_dsp_*.csv 和 segment_level_dsp616_*.csv
#  输出：output_all/online_effect/response_points_cross_dsp_<dates>_dsp<target_dsp>/
#        - response_points.csv（跨 dsp 响应点）
#        - current_price.csv（目标 dsp 的 control 价）
#        - segment_weights_616.csv（目标 dsp 的 segment 请求量）
#
#  用法：
#    Rscript build_response_points_cross_dsp.R [target_dsp_id] [date1,date2,...]
#
#  示例：
#    Rscript build_response_points_cross_dsp.R 616 20260728,20260731,20260801
# ============================================================

library(data.table)

args <- commandArgs(trailingOnly = TRUE)
TARGET_DSP_ID <- if (length(args) >= 1) as.integer(args[1]) else 616L
DATES_STR <- if (length(args) >= 2) args[2] else "20260728,20260731,20260801"
DATES <- trimws(strsplit(DATES_STR, ",")[[1]])

SEG_DIR <- if (length(args) >= 3) args[3] else {
  file.path("output_all/online_effect", paste0("segment_cross_dsp_", paste(DATES, collapse = "_"), "_dsp", TARGET_DSP_ID))
}

OUTPUT_DIR <- file.path("output_all/online_effect", paste0("response_points_cross_dsp_", paste(DATES, collapse = "_"), "_dsp", TARGET_DSP_ID))
dir.create(OUTPUT_DIR, showWarnings = FALSE, recursive = TRUE)

seg_cols <- c("os_label", "pkg_name", "hour_group", "fandian_ratio", "dsp_lo", "dsp_hi")

# ── 读取跨 dsp 响应点 ─────────────────────────────────────────
points_list <- list()

for (d in DATES) {
  f <- file.path(SEG_DIR, paste0("segment_level_cross_dsp_", d, ".csv"))
  if (!file.exists(f)) {
    message(sprintf("日期 %s 的跨 dsp 文件不存在，跳过", d))
    next
  }
  dt <- fread(f, encoding = "UTF-8")
  dt <- dt[bucket %in% c("control", "treatment")]
  if (nrow(dt) == 0) next

  num_key_cols <- c("fandian_ratio", "dsp_lo", "dsp_hi")
  for (col in num_key_cols) dt[, (col) := as.numeric(get(col))]

  dt[, win_rate := ifelse(requests > 0, wins / requests, 0)]
  dt[, profit_per_req_bid_bid := ifelse(requests > 0, profit_bid_bid / requests, 0)]
  dt[, revenue_per_req_bid_bid := ifelse(requests > 0, revenue_bid_bid / requests, 0)]
  dt[, profit_per_req_final_final := ifelse(requests > 0, profit_final_final / requests, 0)]
  dt[, revenue_per_req_final_final := ifelse(requests > 0, revenue_final_final / requests, 0)]

  pts <- dt[, c(..seg_cols, "bucket", "requests", "avg_ssp_bid", "win_rate",
              "profit_per_req_bid_bid", "revenue_per_req_bid_bid",
              "profit_per_req_final_final", "revenue_per_req_final_final")]
  setnames(pts, "avg_ssp_bid", "price")
  pts[, source_date := d]
  points_list[[d]] <- pts
}

all_pts <- rbindlist(points_list, use.names = TRUE, fill = TRUE)
if (nrow(all_pts) == 0) stop("没有读取到任何跨 dsp 响应点")

# ── 计算目标 dsp 的 current_price ─────────────────────────────
# 取最新日期的 control 桶价格作为“当前价”参考
latest_date <- max(as.integer(DATES))
current_list <- list()

for (d in DATES) {
  if (as.integer(d) != latest_date) next
  f <- file.path(SEG_DIR, paste0("segment_level_dsp", TARGET_DSP_ID, "_", d, ".csv"))
  if (!file.exists(f)) {
    message(sprintf("目标 dsp %d 日期 %s 的文件不存在，跳过 current_price", TARGET_DSP_ID, d))
    next
  }
  dt <- fread(f, encoding = "UTF-8")
  dt <- dt[bucket == "control"]
  if (nrow(dt) == 0) next

  num_key_cols <- c("dsp_id", "fandian_ratio", "dsp_lo", "dsp_hi")
  for (col in num_key_cols) dt[, (col) := as.numeric(get(col))]

  dt[, price := avg_ssp_bid]
  dt[, win_rate := ifelse(requests > 0, wins / requests, 0)]
  dt[, profit_per_req_bid_bid := ifelse(requests > 0, profit_bid_bid / requests, 0)]
  dt[, revenue_per_req_bid_bid := ifelse(requests > 0, revenue_bid_bid / requests, 0)]
  dt[, profit_per_req_final_final := ifelse(requests > 0, profit_final_final / requests, 0)]
  dt[, revenue_per_req_final_final := ifelse(requests > 0, revenue_final_final / requests, 0)]
  current_list[[d]] <- dt[, c(..seg_cols, "price", "requests", "win_rate",
                              "profit_per_req_bid_bid", "revenue_per_req_bid_bid",
                              "profit_per_req_final_final", "revenue_per_req_final_final")]
}

current_dt <- rbindlist(current_list, use.names = TRUE, fill = TRUE)
if (nrow(current_dt) == 0) stop("没有读取到目标 dsp 的当前价")

current_price_dt <- current_dt[,
  .(
    p_current = weighted.mean(price, requests, na.rm = TRUE),
    wr_616 = weighted.mean(win_rate, requests, na.rm = TRUE),
    rev_per_req_bid_bid_616 = weighted.mean(revenue_per_req_bid_bid, requests, na.rm = TRUE),
    profit_per_req_bid_bid_616 = weighted.mean(profit_per_req_bid_bid, requests, na.rm = TRUE),
    rev_per_req_final_final_616 = weighted.mean(revenue_per_req_final_final, requests, na.rm = TRUE),
    profit_per_req_final_final_616 = weighted.mean(profit_per_req_final_final, requests, na.rm = TRUE),
    eff_rev_616 = weighted.mean(revenue_per_req_final_final, requests, na.rm = TRUE) /
                  pmax(weighted.mean(win_rate, requests, na.rm = TRUE), 1e-12),
    n_req_616 = sum(requests, na.rm = TRUE)
  ),
  by = seg_cols
]

fwrite(current_price_dt, file.path(OUTPUT_DIR, "current_price.csv"))

# 输出目标 dsp 的 segment 权重表
weights_dt <- current_price_dt[, c(..seg_cols, "n_req_616")]
fwrite(weights_dt, file.path(OUTPUT_DIR, "segment_weights_616.csv"))

# ── 同 segment + 同 price 的点按请求量加权合并 ───────────────
all_pts[, price_round := round(price, 12)]
agg_pts <- all_pts[,
  .(
    requests = sum(requests, na.rm = TRUE),
    win_rate = weighted.mean(win_rate, requests, na.rm = TRUE),
    profit_per_req_bid_bid = weighted.mean(profit_per_req_bid_bid, requests, na.rm = TRUE),
    revenue_per_req_bid_bid = weighted.mean(revenue_per_req_bid_bid, requests, na.rm = TRUE),
    profit_per_req_final_final = weighted.mean(profit_per_req_final_final, requests, na.rm = TRUE),
    revenue_per_req_final_final = weighted.mean(revenue_per_req_final_final, requests, na.rm = TRUE),
    n_obs = .N,
    sources = paste(unique(source_date), collapse = ";")
  ),
  by = c(seg_cols, "price_round")
]
setnames(agg_pts, "price_round", "price")

# 过滤：请求量足够、win_rate 有效
agg_pts <- agg_pts[requests >= 30 & !is.na(win_rate) & win_rate >= 0]

# 按 segment + price 排序
setorderv(agg_pts, c(seg_cols, "price"))

fwrite(agg_pts, file.path(OUTPUT_DIR, "response_points.csv"))

# ── 汇总 ─────────────────────────────────────────────────────
summary_dt <- agg_pts[,
  .(
    n_points = .N,
    total_requests = sum(requests),
    min_price = min(price),
    max_price = max(price),
    min_win_rate = min(win_rate),
    max_win_rate = max(win_rate)
  ),
  by = seg_cols
]

fwrite(summary_dt, file.path(OUTPUT_DIR, "response_points_summary.csv"))

message(sprintf("\n=== 跨 dsp 响应点表构建完成 ==="))
message(sprintf("总观测点数: %d，覆盖 segment 数: %d", nrow(agg_pts), uniqueN(agg_pts[, ..seg_cols])))
print(summary_dt[, .(
  n_segments = .N,
  avg_points = mean(n_points),
  min_price = min(min_price),
  max_price = max(max_price)
)], row.names = FALSE)
message(sprintf("\n结果保存：%s", OUTPUT_DIR))
message("\n✅ 完成")
