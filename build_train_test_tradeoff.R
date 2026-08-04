# ============================================================
#  拆分训练/测试期的 segment-level trade-off
#
#  输入：analyze_online_segment_tradeoff.R 产出的
#        output_all/online_effect/segment_tradeoff_.../segment_level_*.csv
#  输出：按训练期和测试期分别聚合的 tradeoff 宽表
#
#  用法：
#    Rscript build_train_test_tradeoff.R [dsp_id] [train_dates] [test_dates]
#
#  示例：
#    Rscript build_train_test_tradeoff.R 616 20260728,20260731 20260801
# ============================================================

library(data.table)

args <- commandArgs(trailingOnly = TRUE)
DSP_ID <- if (length(args) >= 1) args[1] else "616"
TRAIN_DATES_STR <- if (length(args) >= 2) args[2] else "20260728,20260731"
TEST_DATES_STR  <- if (length(args) >= 3) args[3] else "20260801"

TRAIN_DATES <- trimws(strsplit(TRAIN_DATES_STR, ",")[[1]])
TEST_DATES  <- trimws(strsplit(TEST_DATES_STR, ",")[[1]])
ALL_DATES   <- unique(c(TRAIN_DATES, TEST_DATES))

INPUT_DIR <- file.path(
  "output_all/online_effect",
  paste0("segment_tradeoff_", paste(ALL_DATES, collapse = "_"), "_dsp", DSP_ID)
)

OUTPUT_DIR <- file.path(
  "output_all/online_effect",
  paste0("segment_tradeoff_train_", paste(TRAIN_DATES, collapse = "_"),
         "_test_", paste(TEST_DATES, collapse = "_"), "_dsp", DSP_ID)
)
dir.create(OUTPUT_DIR, showWarnings = FALSE, recursive = TRUE)

seg_cols <- c("dsp_id", "os_label", "pkg_name", "hour_group", "fandian_ratio", "dsp_lo", "dsp_hi")

# ── 读取逐天 segment-level 数据 ──────────────────────────────
read_day <- function(date_str) {
  f <- file.path(INPUT_DIR, paste0("segment_level_", date_str, ".csv"))
  if (!file.exists(f)) {
    message(sprintf("日期 %s 的 segment_level 文件不存在，跳过: %s", date_str, f))
    return(NULL)
  }
  dt <- fread(f, encoding = "UTF-8")
  dt[, eval_date := date_str]
  dt
}

all_dt <- rbindlist(lapply(ALL_DATES, read_day), use.names = TRUE, fill = TRUE)
if (nrow(all_dt) == 0) stop("没有读取到任何 segment_level 数据")

# ── 按训练/测试期聚合 ────────────────────────────────────────
aggregate_period <- function(dt, period_name) {
  agg <- dt[
    bucket %in% c("control", "treatment"),
    .(
      requests = sum(requests, na.rm = TRUE),
      wins = sum(wins, na.rm = TRUE),
      avg_dsp_bid = weighted.mean(avg_dsp_bid, requests, na.rm = TRUE),
      avg_ssp_bid = weighted.mean(avg_ssp_bid, requests, na.rm = TRUE),
      avg_ssp_dsp_ratio = weighted.mean(avg_ssp_dsp_ratio, requests, na.rm = TRUE),
      profit_bid_bid = sum(profit_bid_bid, na.rm = TRUE),
      profit_final_final = sum(profit_final_final, na.rm = TRUE),
      revenue_bid_bid = sum(revenue_bid_bid, na.rm = TRUE),
      revenue_final_final = sum(revenue_final_final, na.rm = TRUE),
      n_days = length(unique(eval_date))
    ),
    by = c(seg_cols, "bucket")
  ]

  agg[, win_rate := ifelse(requests > 0, wins / requests, 0)]
  agg[, profit_per_req_bid_bid := ifelse(requests > 0, profit_bid_bid / requests, 0)]
  agg[, profit_per_req_final_final := ifelse(requests > 0, profit_final_final / requests, 0)]
  agg[, revenue_per_req_bid_bid := ifelse(requests > 0, revenue_bid_bid / requests, 0)]
  agg[, revenue_per_req_final_final := ifelse(requests > 0, revenue_final_final / requests, 0)]

  wide <- dcast(
    agg,
    dsp_id + os_label + pkg_name + hour_group + fandian_ratio + dsp_lo + dsp_hi ~ bucket,
    value.var = c("requests", "wins", "win_rate", "avg_ssp_bid", "avg_ssp_dsp_ratio",
                  "profit_per_req_bid_bid", "profit_per_req_final_final",
                  "revenue_per_req_bid_bid", "revenue_per_req_final_final",
                  "profit_bid_bid", "profit_final_final",
                  "revenue_bid_bid", "revenue_final_final")
  )

  # 补齐缺失桶
  metric_names <- c("requests", "wins", "win_rate", "avg_ssp_bid", "avg_ssp_dsp_ratio",
                    "profit_per_req_bid_bid", "profit_per_req_final_final",
                    "revenue_per_req_bid_bid", "revenue_per_req_final_final",
                    "profit_bid_bid", "profit_final_final",
                    "revenue_bid_bid", "revenue_final_final")
  for (prefix in c("control", "treatment")) {
    for (m in metric_names) {
      col <- paste0(prefix, "_", m)
      if (!col %in% names(wide)) wide[, (col) := NA_real_]
    }
  }

  wide[, d_win_rate := win_rate_treatment - win_rate_control]
  wide[, d_ssp_bid := avg_ssp_bid_treatment - avg_ssp_bid_control]
  wide[, d_ssp_dsp_ratio := avg_ssp_dsp_ratio_treatment - avg_ssp_dsp_ratio_control]
  wide[, d_profit_per_req_bb := profit_per_req_bid_bid_treatment - profit_per_req_bid_bid_control]
  wide[, d_profit_per_req_ff := profit_per_req_final_final_treatment - profit_per_req_final_final_control]
  wide[, d_revenue_per_req_bb := revenue_per_req_bid_bid_treatment - revenue_per_req_bid_bid_control]
  wide[, d_revenue_per_req_ff := revenue_per_req_final_final_treatment - revenue_per_req_final_final_control]
  wide[, bid_uplift_ratio := ifelse(avg_ssp_bid_control > 0, avg_ssp_bid_treatment / avg_ssp_bid_control - 1, NA)]

  wide[, se_d_win_rate := sqrt(win_rate_control * (1 - win_rate_control) / pmax(requests_control, 1) +
                                 win_rate_treatment * (1 - win_rate_treatment) / pmax(requests_treatment, 1))]
  wide[, z_d_win_rate := d_win_rate / se_d_win_rate]
  wide[, sig_d_win_rate := abs(z_d_win_rate) > 1.96]

  wide[, has_both := !is.na(requests_control) & !is.na(requests_treatment) &
                     requests_control >= 100 & requests_treatment >= 100]

  wide[, period := period_name]
  wide
}

train_dt <- aggregate_period(all_dt[eval_date %in% TRAIN_DATES], "train")
test_dt  <- aggregate_period(all_dt[eval_date %in% TEST_DATES],  "test")

fwrite(train_dt, file.path(OUTPUT_DIR, "segment_tradeoff_train.csv"))
fwrite(test_dt,  file.path(OUTPUT_DIR, "segment_tradeoff_test.csv"))

# ── 汇总 ─────────────────────────────────────────────────────
make_summary <- function(wide) {
  wide[has_both == TRUE, .(
    n_segments = .N,
    total_control_requests = sum(requests_control, na.rm = TRUE),
    total_treatment_requests = sum(requests_treatment, na.rm = TRUE),
    avg_control_win_rate = weighted.mean(win_rate_control, requests_control, na.rm = TRUE),
    avg_treatment_win_rate = weighted.mean(win_rate_treatment, requests_treatment, na.rm = TRUE),
    avg_control_ssp_ratio = weighted.mean(avg_ssp_dsp_ratio_control, requests_control, na.rm = TRUE),
    avg_treatment_ssp_ratio = weighted.mean(avg_ssp_dsp_ratio_treatment, requests_treatment, na.rm = TRUE),
    d_win_rate = weighted.mean(d_win_rate, requests_control + requests_treatment, na.rm = TRUE),
    d_profit_per_req_bb = weighted.mean(d_profit_per_req_bb, requests_control + requests_treatment, na.rm = TRUE),
    d_profit_per_req_ff = weighted.mean(d_profit_per_req_ff, requests_control + requests_treatment, na.rm = TRUE),
    d_revenue_per_req_bb = weighted.mean(d_revenue_per_req_bb, requests_control + requests_treatment, na.rm = TRUE),
    d_revenue_per_req_ff = weighted.mean(d_revenue_per_req_ff, requests_control + requests_treatment, na.rm = TRUE)
  )]
}

summary_dt <- rbind(
  cbind(period = "train", make_summary(train_dt)),
  cbind(period = "test",  make_summary(test_dt)),
  fill = TRUE
)

fwrite(summary_dt, file.path(OUTPUT_DIR, "segment_tradeoff_summary.csv"))

message("\n=== 训练/测试期 trade-off 汇总 ===")
print(summary_dt, row.names = FALSE)
message(sprintf("\n结果保存：%s", OUTPUT_DIR))
message("\n✅ 完成")
