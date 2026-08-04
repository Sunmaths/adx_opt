# ============================================================
#  Portfolio v2c 生产表生成
#
#  把 optimize_portfolio_v2c.R 产出的相对调价比例（price_ratio_to_current）
#  叠加到当前线上基准价（Scheme 3 生产表），输出可直接 serving 的 lookup。
#
#  用法：
#    Rscript make_prod_table_portfolio_v2c.R \
#      [portfolio_dir] [baseline_prod_path] [prod_date] [dsp_id]
#
#  示例：
#    Rscript make_prod_table_portfolio_v2c.R \
#      output_all/online_effect/portfolio_v2c_bid_bid_floor-450_sb0_g41_dsp616 \
#      output_all/optimization_v6_scheme3_dsp616/prod/20260802/lookup_table_v6_spark_cluster_prod_minimal.csv \
#      20260805 616
# ============================================================

library(data.table)

args <- commandArgs(trailingOnly = TRUE)
PORTFOLIO_DIR <- if (length(args) >= 1) args[1] else {
  "output_all/online_effect/portfolio_v2c_bid_bid_floor-450_sb0_g41_dsp616"
}
BASELINE_PATH <- if (length(args) >= 2) args[2] else {
  "output_all/optimization_v6_scheme3_dsp616/prod/20260802/lookup_table_v6_spark_cluster_prod_minimal.csv"
}
PROD_DATE <- if (length(args) >= 3) args[3] else format(Sys.Date(), "%Y%m%d")
DSP_ID <- if (length(args) >= 4) args[4] else "616"

OUTPUT_DIR <- file.path("output_all", paste0("optimization_v6_portfolio_v2c_dsp", DSP_ID), "prod", PROD_DATE)
dir.create(OUTPUT_DIR, showWarnings = FALSE, recursive = TRUE)

seg_cols <- c("os_label", "pkg_name", "hour_group", "fandian_ratio", "dsp_lo", "dsp_hi")
mono_keys <- c("os_label", "pkg_name", "hour_group", "fandian_ratio")
num_key_cols <- c("fandian_ratio", "dsp_lo", "dsp_hi")

MONEY_DIVISOR <- 1000 * 100

# ── 读取 v2c 推荐 ───────────────────────────────────────────
message(sprintf("Reading portfolio recommendations from %s ...", PORTFOLIO_DIR))
rec <- fread(file.path(PORTFOLIO_DIR, "portfolio_recommendations.csv"), encoding = "UTF-8")
rec <- rec[, c(..seg_cols, "price_ratio_to_current", "rec_price_final", "p_current", "n_req")]
setnames(rec, "price_ratio_to_current", "price_ratio")

for (col in num_key_cols) rec[, (col) := as.numeric(get(col))]

rec[is.na(price_ratio), price_ratio := 1.0]
rec[, rec_price_raw := rec_price_final * MONEY_DIVISOR]
rec[, p_current_raw := p_current * MONEY_DIVISOR]

message(sprintf("v2c 推荐 segment-tier 数: %d", nrow(rec)))

# ── 读取线上基准表 ──────────────────────────────────────────
message(sprintf("Reading baseline prod table %s ...", BASELINE_PATH))
base <- fread(BASELINE_PATH, encoding = "UTF-8")
setnames(base, "recommended_ssp_bid", "base_price")
base <- base[, c(..seg_cols, "base_price")]

for (col in num_key_cols) base[, (col) := as.numeric(get(col))]
base[, base_id := .I]

message(sprintf("基准表 segment-tier 数: %d", nrow(base)))

# ── 按 (SEG, dsp_bid 区间重叠) 映射 ratio ─────────────────────
setkeyv(rec, seg_cols)
setkeyv(base, seg_cols)

olap <- foverlaps(
  base, rec,
  by.x = seg_cols,
  by.y = seg_cols,
  type = "any",
  mult = "all",
  nomatch = NA
)

olap[, overlap_len := pmin(dsp_hi, i.dsp_hi) - pmax(dsp_lo, i.dsp_lo)]
olap[, overlap_len := pmax(overlap_len, 0)]

ratio_mapped <- olap[,
  .(
    price_ratio = weighted.mean(price_ratio, overlap_len, na.rm = TRUE),
    rec_price_raw = weighted.mean(rec_price_raw, overlap_len, na.rm = TRUE),
    p_current_raw = weighted.mean(p_current_raw, overlap_len, na.rm = TRUE),
    matched_recs = sum(!is.na(rec_price_raw)),
    total_overlap = sum(overlap_len, na.rm = TRUE)
  ),
  by = base_id
]

prod <- merge(base, ratio_mapped, by = "base_id", all.x = TRUE)
prod[is.na(price_ratio), price_ratio := 1.0]
prod[is.na(matched_recs), matched_recs := 0]

prod[, recommended_ssp_bid_raw := base_price * price_ratio]
prod[matched_recs == 0, recommended_ssp_bid_raw := base_price]

# ── 跨 dsp_tier 单调性后处理 ──────────────────────────────────
prod[, order_idx := .I]
setorder(prod, os_label, pkg_name, hour_group, fandian_ratio, dsp_lo)
prod[, recommended_ssp_bid := cummax(recommended_ssp_bid_raw), by = mono_keys]
setorder(prod, order_idx)
prod[, order_idx := NULL]

# ── 输出 minimal 生产表 ──────────────────────────────────────
out_minimal <- prod[, c(..seg_cols, "recommended_ssp_bid")]
out_minimal[, dsp_id := DSP_ID]
setcolorder(out_minimal, c("dsp_id", seg_cols, "recommended_ssp_bid"))
out_minimal[, recommended_ssp_bid := round(recommended_ssp_bid, 1)]
fwrite(out_minimal, file.path(OUTPUT_DIR, "lookup_table_v6_spark_cluster_prod_minimal.csv"))

# ── 输出 full 生产表 ─────────────────────────────────────────
full_cols <- c(seg_cols, "base_price", "price_ratio", "matched_recs",
               "recommended_ssp_bid_raw", "recommended_ssp_bid",
               "rec_price_raw", "p_current_raw")
out_full <- prod[, ..full_cols]
out_full[, dsp_id := DSP_ID]
setcolorder(out_full, c("dsp_id", seg_cols, setdiff(full_cols, seg_cols)))
out_full[, recommended_ssp_bid_raw := round(recommended_ssp_bid_raw, 1)]
out_full[, recommended_ssp_bid := round(recommended_ssp_bid, 1)]
out_full[, rec_price_raw := round(rec_price_raw, 1)]
out_full[, p_current_raw := round(p_current_raw, 1)]
fwrite(out_full, file.path(OUTPUT_DIR, "lookup_table_v6_spark_cluster_prod_full.csv"))

# ── 汇总 ─────────────────────────────────────────────────────
summary_dt <- prod[, .(
  n_segments = .N,
  n_matched = sum(matched_recs > 0),
  total_base_price = sum(base_price, na.rm = TRUE),
  total_rec_price = sum(recommended_ssp_bid, na.rm = TRUE),
  avg_base_price = mean(base_price, na.rm = TRUE),
  avg_rec_price = mean(recommended_ssp_bid, na.rm = TRUE),
  avg_price_ratio = weighted.mean(price_ratio, base_price, na.rm = TRUE),
  n_raise = sum(recommended_ssp_bid > base_price + 1e-6),
  n_lower = sum(recommended_ssp_bid < base_price - 1e-6),
  n_same  = sum(abs(recommended_ssp_bid - base_price) <= 1e-6)
)]

fwrite(summary_dt, file.path(OUTPUT_DIR, "prod_summary.csv"))

message("\n=== Portfolio v2c 生产表汇总 ===")
print(summary_dt, row.names = FALSE)
message(sprintf("\n结果保存：%s", OUTPUT_DIR))
message("\n✅ 完成")
