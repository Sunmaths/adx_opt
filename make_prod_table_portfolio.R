# ============================================================
#  组合优化方案生产表生成
#
#  把训练期产出的 price_ratio_to_current 叠加到当前线上基准价
#  （默认使用 Scheme 3 生产表中的 recommended_ssp_bid 作为基准）。
#
#  注意：Portfolio 训练基于 4d 实验的 segment 分层，Scheme 3 的 dsp_bid tier
#  边界可能不同，因此这里按 (SEG, dsp_bid 区间) 重叠长度做加权映射，
#  生成可用于线上服务的 lookup_table_v6_spark_cluster_prod_minimal.csv。
#
#  用法：
#    Rscript make_prod_table_portfolio.R \
#      [portfolio_dir] [baseline_prod_path] [prod_date] [dsp_id] \
#      [max_raise_ratio] [min_ratio] [safety_factor]
#
#  示例：
#    Rscript make_prod_table_portfolio.R \
#      output_all/online_effect/portfolio_bid_bid_extrap3_eval_dsp616 \
#      output_all/optimization_v6_scheme3_dsp616/prod/20260801/lookup_table_v6_spark_cluster_prod_minimal.csv \
#      20260801 616 0.03 0.5 0
# ============================================================

library(data.table)

args <- commandArgs(trailingOnly = TRUE)
PORTFOLIO_DIR  <- if (length(args) >= 1) args[1] else "output_all/online_effect/portfolio_bid_bid_extrap3_eval_dsp616"
BASELINE_PATH  <- if (length(args) >= 2) args[2] else "output_all/optimization_v6_scheme3_dsp616/prod/20260801/lookup_table_v6_spark_cluster_prod_minimal.csv"
PROD_DATE      <- if (length(args) >= 3) args[3] else "20260801"
DSP_ID         <- if (length(args) >= 4) args[4] else "616"
MAX_RAISE_RATIO<- if (length(args) >= 5) as.numeric(args[5]) else 0.03
MIN_RATIO      <- if (length(args) >= 6) as.numeric(args[6]) else 0.5
SAFETY_FACTOR  <- if (length(args) >= 7) as.numeric(args[7]) else 0

OUTPUT_DIR <- file.path("output_all", paste0("optimization_v6_portfolio_dsp", DSP_ID), "prod", PROD_DATE)
dir.create(OUTPUT_DIR, showWarnings = FALSE, recursive = TRUE)

seg_cols <- c("dsp_id", "os_label", "pkg_name", "hour_group", "fandian_ratio", "dsp_lo", "dsp_hi")
mono_keys <- c("dsp_id", "os_label", "pkg_name", "hour_group", "fandian_ratio")

# ── 读取组合优化推荐比例 ─────────────────────────────────────
rec <- fread(file.path(PORTFOLIO_DIR, "portfolio_recommendations.csv"), encoding = "UTF-8")
rec <- rec[, c(..seg_cols, "price_ratio_to_current", "p0", "p1", "r0", "w0", "rec_price_final")]
setnames(rec, "price_ratio_to_current", "price_ratio")

# 数值型 key 字段确保类型一致
num_key_cols <- c("dsp_id", "fandian_ratio", "dsp_lo", "dsp_hi")
for (col in num_key_cols) {
  rec[, (col) := as.numeric(get(col))]
}

# ── 智能截断 ─────────────────────────────────────────────────
# 原则：
#   - 不人为对称限制降价；
#   - 每 segment 的降价下限 = max(训练期 4d 价/当前价, 全局 MIN_RATIO)；
#     即：最多降到我们观测过的 4d 低价，不再往未知区间 extrapolate；
#   - 上限 = 1 + MAX_RAISE_RATIO，控制提价外推风险。
rec[, min_allowed_ratio := pmax(p1 / p0, MIN_RATIO)]
rec[, max_allowed_ratio := 1 + MAX_RAISE_RATIO]
rec[, price_ratio_orig := price_ratio]
rec[, price_ratio := pmin(pmax(price_ratio, min_allowed_ratio), max_allowed_ratio)]
rec[, hit_min := price_ratio_orig < min_allowed_ratio - 1e-9]
rec[, hit_max := price_ratio_orig > max_allowed_ratio + 1e-9]

# 从训练期控制组估算 effective_revenue（用于安全上限和审计）
rec[, eff_rev_train := ifelse(w0 > 0, r0 / w0, NA_real_)]

# ── 读取线上基准价 ───────────────────────────────────────────
base <- fread(BASELINE_PATH, encoding = "UTF-8")
setnames(base, "recommended_ssp_bid", "base_price")
base <- base[, c(..seg_cols, "base_price")]

for (col in num_key_cols) {
  base[, (col) := as.numeric(get(col))]
}

# ── 按 (SEG, dsp_bid 区间重叠) 映射 ratio ─────────────────────
base[, base_id := .I]
rec[, rec_id := .I]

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

# 重叠长度
olap[, overlap_len := pmin(dsp_hi, i.dsp_hi) - pmax(dsp_lo, i.dsp_lo)]
olap[, overlap_len := pmax(overlap_len, 0)]

ratio_mapped <- olap[,
  .(price_ratio = weighted.mean(price_ratio, overlap_len, na.rm = TRUE),
    eff_rev_train = weighted.mean(eff_rev_train, overlap_len, na.rm = TRUE),
    eff_rev_ratio = weighted.mean(ifelse(p0 > 0, eff_rev_train / p0, NA_real_),
                                   overlap_len, na.rm = TRUE),
    matched_recs = sum(!is.na(rec_id)),
    total_overlap = sum(overlap_len, na.rm = TRUE),
    hit_min_frac = weighted.mean(hit_min, overlap_len, na.rm = TRUE),
    hit_max_frac = weighted.mean(hit_max, overlap_len, na.rm = TRUE)),
  by = base_id
]

prod <- merge(base, ratio_mapped, by = "base_id", all.x = TRUE)
prod[is.na(price_ratio), price_ratio := 1.0]
prod[is.na(matched_recs), matched_recs := 0]

# 计算目标价
prod[, recommended_ssp_bid_raw := base_price * price_ratio]

# 可选安全上限：不超过训练期盈亏平衡价 * safety_factor
if (SAFETY_FACTOR > 0) {
  prod[, max_ratio := ifelse(!is.na(eff_rev_ratio), eff_rev_ratio * SAFETY_FACTOR, Inf)]
  prod[, price_ratio := pmin(price_ratio, max_ratio)]
  prod[, price_ratio := pmin(pmax(price_ratio, MIN_RATIO), 1 + MAX_RAISE_RATIO)]
  prod[, recommended_ssp_bid_raw := base_price * price_ratio]
}

# ── 跨 dsp_tier 单调性后处理 ──────────────────────────────────
prod[, order_idx := .I]
setorder(prod, dsp_id, os_label, pkg_name, hour_group, fandian_ratio, dsp_lo)
prod[, recommended_ssp_bid := cummax(recommended_ssp_bid_raw), by = mono_keys]
setorder(prod, order_idx)
prod[, order_idx := NULL]

# ── 输出 minimal 生产表 ──────────────────────────────────────
out_minimal <- prod[, c(..seg_cols, "recommended_ssp_bid")]
out_minimal[, recommended_ssp_bid := round(recommended_ssp_bid, 1)]
fwrite(out_minimal, file.path(OUTPUT_DIR, "lookup_table_v6_spark_cluster_prod_minimal.csv"))

# ── 输出 full 生产表（便于审计） ─────────────────────────────
full_cols <- c(seg_cols, "base_price", "price_ratio", "matched_recs",
                "recommended_ssp_bid_raw", "recommended_ssp_bid",
                "eff_rev_train", "eff_rev_ratio")
if (SAFETY_FACTOR > 0) full_cols <- c(full_cols, "max_ratio")
out_full <- prod[, ..full_cols]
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
  n_same  = sum(abs(recommended_ssp_bid - base_price) <= 1e-6),
  hit_min_segments = sum(hit_min_frac > 0.5, na.rm = TRUE),
  hit_max_segments = sum(hit_max_frac > 0.5, na.rm = TRUE)
)]

fwrite(summary_dt, file.path(OUTPUT_DIR, "prod_summary.csv"))

message("\n=== 组合优化生产表汇总 ===")
print(summary_dt, row.names = FALSE)
message(sprintf("\n结果保存：%s", OUTPUT_DIR))
message("\n✅ 完成")
