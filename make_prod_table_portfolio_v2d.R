# ============================================================
#  Portfolio v2d 生产表生成
#
#  1. 读取优化器输出的绝对推荐价（rec_price_final），这些价格位于训练用的
#     segment + dsp_range key 空间。
#  2. 把绝对价映射到线上 serving 的 Scheme3 key 空间（默认取最新 Scheme3
#     baseline），按 dsp_range 重叠长度 * 请求量 做加权平均。
#  3. 没有重叠的 key 回退到 Scheme3 baseline 价，保证 serving 覆盖。
#  4. 最后再做一次跨 tier 单调性后处理。
#
#  用法：
#    Rscript make_prod_table_portfolio_v2d.R \
#      [portfolio_dir] [prod_date] [dsp_id] [baseline_prod_path]
#
#  输出：
#    output_all/optimization_v6_portfolio_v2d_dsp<DSP>/prod/<DATE>/
#      - lookup_table_v6_spark_cluster_prod_minimal.csv
#      - lookup_table_v6_spark_cluster_prod_full.csv
#      - prod_summary.csv
# ============================================================

library(data.table)

args <- commandArgs(trailingOnly = TRUE)
PORTFOLIO_DIR <- if (length(args) >= 1) args[1] else {
  "output_all/online_effect/portfolio_v2d_final_final_sb100_g101_dsp616"
}
PROD_DATE <- if (length(args) >= 2) args[2] else format(Sys.Date(), "%Y%m%d")
DSP_ID <- if (length(args) >= 3) args[3] else "616"
BASELINE_PATH <- if (length(args) >= 4) args[4] else NA_character_

OUTPUT_DIR <- file.path("output_all", paste0("optimization_v6_portfolio_v2d_dsp", DSP_ID), "prod", PROD_DATE)
dir.create(OUTPUT_DIR, showWarnings = FALSE, recursive = TRUE)

seg_cols <- c("os_label", "pkg_name", "hour_group", "fandian_ratio", "dsp_lo", "dsp_hi")
mono_keys <- c("os_label", "pkg_name", "hour_group", "fandian_ratio")
num_key_cols <- c("fandian_ratio", "dsp_lo", "dsp_hi")

MONEY_DIVISOR <- 1000 * 100
MAX_REL_CHANGE <- 0.5  # 相对 baseline 的涨跌上限，默认 ±50%

# ── 定位 Scheme3 baseline ───────────────────────────────────
resolve_baseline_path <- function() {
  if (!is.na(BASELINE_PATH) && file.exists(BASELINE_PATH)) return(BASELINE_PATH)

  candidate_dates <- c(PROD_DATE, format(as.Date(PROD_DATE, "%Y%m%d") - 1, "%Y%m%d"))
  for (d in candidate_dates) {
    p <- file.path("output_all", paste0("optimization_v6_scheme3_dsp", DSP_ID),
                   "prod", d, "lookup_table_v6_spark_cluster_prod_minimal.csv")
    if (file.exists(p)) return(p)
  }
  stop(sprintf("找不到 Scheme3 baseline 生产表（已尝试 %s），请提供 [baseline_prod_path]",
               paste(candidate_dates, collapse = ", ")))
}

baseline_path <- resolve_baseline_path()
message(sprintf("Baseline prod table: %s", baseline_path))

# ── 读取 v2d 推荐 ───────────────────────────────────────────
message(sprintf("Reading portfolio recommendations from %s ...", PORTFOLIO_DIR))
rec <- fread(file.path(PORTFOLIO_DIR, "portfolio_recommendations.csv"), encoding = "UTF-8")
for (col in num_key_cols) rec[, (col) := as.numeric(get(col))]
rec <- rec[!is.na(rec_price_final) & rec_price_final > 0]
message(sprintf("v2d 推荐 segment-tier 数: %d", nrow(rec)))

# 绝对价（raw serving units）
rec[, recommended_ssp_bid_raw := rec_price_final * MONEY_DIVISOR]
rec[, recommended_ssp_bid_raw := round(recommended_ssp_bid_raw, 1)]

# ── 读取 Scheme3 baseline 并做重叠映射 ────────────────────────
base <- fread(baseline_path, encoding = "UTF-8")
for (col in num_key_cols) base[, (col) := as.numeric(get(col))]
base[, base_price := recommended_ssp_bid]
base[, order_idx := .I]

# y table: rename interval columns
base[, base_order_idx := .I]
base_y <- base[, c(..seg_cols, "base_price", "base_order_idx")]
setnames(base_y, c("dsp_lo", "dsp_hi"), c("dsp_lo_y", "dsp_hi_y"))
by_y <- seg_cols
by_y[by_y == "dsp_lo"] <- "dsp_lo_y"
by_y[by_y == "dsp_hi"] <- "dsp_hi_y"
setkeyv(base_y, by_y)

# x table: recommendation interval columns keep original names
rec_x <- rec[, c(..seg_cols, "seg_id", "n_req", "rec_price_final", "recommended_ssp_bid_raw")]

olap <- foverlaps(rec_x, base_y, by.x = seg_cols, by.y = by_y,
                  type = "any", mult = "all", nomatch = NA)
olap[, overlap_len := pmin(dsp_hi_y, dsp_hi) - pmax(dsp_lo_y, dsp_lo)]
olap[, overlap_len := pmax(overlap_len, 0)]

y_seg_cols <- c("os_label", "pkg_name", "hour_group", "fandian_ratio", "dsp_lo_y", "dsp_hi_y")

# 每个 base 区间只取重叠最长的训练区间推荐价，避免短重叠的高价区间被加权平均拉高
best_idx <- olap[overlap_len > 0, .I[which.max(overlap_len)], by = y_seg_cols]$V1
mapped <- olap[best_idx, c(..y_seg_cols, "recommended_ssp_bid_raw", "overlap_len")]
setnames(mapped, c("recommended_ssp_bid_raw", "overlap_len"), c("rec_price_mapped", "overlap_total"))
setnames(mapped, c("dsp_lo_y", "dsp_hi_y"), c("dsp_lo", "dsp_hi"))

# 合并回 baseline
out <- merge(base, mapped, by = seg_cols, all.x = TRUE)
# 注意：base 里可能有重复 seg_cols 吗？没有。merge 后 order_idx.x / order_idx.y 可能重复；
# 这里按 seg_cols 合并即可，base 每行唯一。

out[, has_overlap := !is.na(rec_price_mapped)]
out[, recommended_ssp_bid := ifelse(has_overlap, rec_price_mapped, base_price)]

# 对重叠但重叠长度过小的 key 也回退（避免用极短重叠的远端点）
out[, base_len := pmax(dsp_hi - dsp_lo, 1e-12)]
out[, overlap_ratio := ifelse(has_overlap, overlap_total / base_len, 0)]
out[has_overlap & overlap_ratio < 0.05, recommended_ssp_bid := base_price]

# 没有重叠或回退的标记
out[, source := ifelse(has_overlap & overlap_ratio >= 0.05, "v2d", "fallback_scheme3")]

# 相对 baseline 的涨跌幅安全帽（默认 ±50%），防止个别 segment 的价格跳变过大
out[, is_capped := source == "v2d" &
  (rec_price_mapped > base_price * (1 + MAX_REL_CHANGE) |
   rec_price_mapped < base_price * (1 - MAX_REL_CHANGE))]
out[, is_capped := ifelse(is.na(is_capped), FALSE, is_capped)]
out[, recommended_ssp_bid := pmin(
  pmax(recommended_ssp_bid, base_price * (1 - MAX_REL_CHANGE)),
  base_price * (1 + MAX_REL_CHANGE)
)]

# ── 跨 dsp_tier 单调性后处理 ──────────────────────────────────
setorder(out, base_order_idx)
out[, recommended_ssp_bid_raw := recommended_ssp_bid]
setorder(out, os_label, pkg_name, hour_group, fandian_ratio, dsp_lo)
out[, recommended_ssp_bid := cummax(recommended_ssp_bid), by = mono_keys]
setorder(out, base_order_idx)
out[, base_order_idx := NULL]
out[, base_len := NULL]

# ── 补齐 tier 区间：把 gap 和两端包住，避免 dsp_bid 找不到 tier 而 fallback ──
extend_tiers_full_range <- function(dt, seg_keys, max_dsp_bid = 999999) {
  dt <- copy(dt)
  for (col in c("dsp_lo", "dsp_hi")) dt[, (col) := as.numeric(get(col))]
  setorderv(dt, c(seg_keys, "dsp_lo"))
  # 用下一行的 dsp_lo 填补当前行的 dsp_hi 后面的 gap
  dt[, next_lo := shift(dsp_lo, type = "lead"), by = seg_keys]
  dt[!is.na(next_lo) & next_lo > dsp_hi + 1, dsp_hi := next_lo - 1]
  # 第一行向下扩展到 0
  dt[, first_lo := min(dsp_lo), by = seg_keys]
  dt[dsp_lo == first_lo, dsp_lo := 0]
  # 最后一行向上扩展到大数
  dt[, is_last := (.I == max(.I)), by = seg_keys]
  dt[is_last == TRUE, dsp_hi := max_dsp_bid]
  dt[, c("next_lo", "first_lo", "is_last") := NULL]
  dt
}

out <- extend_tiers_full_range(out, mono_keys)

# ── 输出 minimal 生产表 ──────────────────────────────────────
out_minimal <- out[, c("dsp_id", ..seg_cols, "recommended_ssp_bid")]
out_minimal[, dsp_id := as.integer(DSP_ID)]
fwrite(out_minimal, file.path(OUTPUT_DIR, "lookup_table_v6_spark_cluster_prod_minimal.csv"))
message(sprintf("Minimal 生产表：%d 行", nrow(out_minimal)))

# ── 输出 full 生产表 ─────────────────────────────────────────
full_cols <- c(seg_cols, "base_price", "rec_price_mapped", "overlap_total", "overlap_ratio",
               "source", "recommended_ssp_bid_raw", "recommended_ssp_bid")
out_full <- out[, ..full_cols]
out_full[, dsp_id := as.integer(DSP_ID)]
setcolorder(out_full, c("dsp_id", seg_cols, setdiff(full_cols, seg_cols)))
fwrite(out_full, file.path(OUTPUT_DIR, "lookup_table_v6_spark_cluster_prod_full.csv"))

# ── 汇总 ─────────────────────────────────────────────────────
summary_dt <- out[, .(
  n_segments = .N,
  n_v2d = sum(source == "v2d"),
  n_fallback = sum(source == "fallback_scheme3"),
  n_capped = sum(is_capped, na.rm = TRUE),
  total_base_price = sum(base_price, na.rm = TRUE),
  total_rec_price = sum(recommended_ssp_bid, na.rm = TRUE),
  avg_base_price = mean(base_price, na.rm = TRUE),
  avg_rec_price = mean(recommended_ssp_bid, na.rm = TRUE),
  n_raise = sum(recommended_ssp_bid > base_price + 1e-6),
  n_lower = sum(recommended_ssp_bid < base_price - 1e-6),
  n_same  = sum(abs(recommended_ssp_bid - base_price) <= 1e-6)
)]

fwrite(summary_dt, file.path(OUTPUT_DIR, "prod_summary.csv"))

message("\n=== Portfolio v2d 生产表汇总 ===")
print(summary_dt, row.names = FALSE)
message(sprintf("\n结果保存：%s", OUTPUT_DIR))
message("\n✅ 完成")
