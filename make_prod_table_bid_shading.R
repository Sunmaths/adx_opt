# ============================================================
#  物化 bid shading 生产表（M2.5）
#
#  输入：lookup_table_v6_bid_shading_raw.csv（opt_v6_bid_shading.R 输出）
#
#  处理：
#    1. 利润安全 cap：rec_ssp ≤ eff_rev_rep × 1.00
#       （serving 层还会按请求再套 eff_rev×0.99，这里与现契约一致取 1.0）
#    2. 日变化 cap：clamp 到 [cur_ssp×0.80, cur_ssp×1.20]
#    3. segment 内跨 tier cummax 单调
#    4. round 1dp；过滤 rec ≤ 0
#
#  输出：
#    prod/<date>/lookup_table_v6_bid_shading_prod.csv          （full）
#    prod/<date>/lookup_table_v6_bid_shading_prod_minimal.csv  （8 列 serving 格式）
#    prod/<date>/prod_summary.csv                              （raise/lower/same、均价比等）
#
#  用法：
#    Rscript make_prod_table_bid_shading.R [raw_path] [prod_date] [output_dir] [dsp_id] [prev_prod_path]
# ============================================================

library(data.table)

args <- commandArgs(trailingOnly = TRUE)
RAW_PATH  <- if (length(args) >= 1) args[1] else "output_all/optimization_v6_bid_shading_dsp616/lookup_table_v6_bid_shading_raw.csv"
PROD_DATE <- if (length(args) >= 2) args[2] else format(Sys.Date(), "%Y%m%d")
OUTPUT_DIR <- if (length(args) >= 3) args[3] else "output_all/optimization_v6_bid_shading_dsp616"
DSP_ID    <- if (length(args) >= 4) as.integer(args[4]) else 616L
PREV_PATH <- if (length(args) >= 5) args[5] else ""

CAP_MAX     <- 0.20   # 日变化 cap
PROFIT_CAP  <- 1.00   # 表内利润安全上限（serving 层再套 0.99）

seg_cols <- c("dsp_id", "os_label", "pkg_name", "hour_group", "fandian_ratio")
prod_dir <- file.path(OUTPUT_DIR, "prod", PROD_DATE)
dir.create(prod_dir, showWarnings = FALSE, recursive = TRUE)

message("读取原始定价表 ...")
raw <- fread(RAW_PATH, encoding = "UTF-8")
required <- c(seg_cols, "dsp_lo", "dsp_hi", "cur_ssp", "rec_ssp", "eff_rev_rep",
              "n_616", "reliability", "support_source", "shading_factor")
if (!all(required %in% names(raw))) {
  stop(sprintf("raw 定价表缺少列: %s", paste(setdiff(required, names(raw)), collapse = ", ")))
}

dt <- copy(raw)

# 1. 利润安全 cap
dt[, rec_ssp := pmin(rec_ssp, eff_rev_rep * PROFIT_CAP)]

# 2. 日变化 cap（改进 2026-09-02：锚点优先用上一版部署价，无上一版才用训练期 tier 中位数）
cap_center <- dt$cur_ssp
if (nzchar(PREV_PATH) && file.exists(PREV_PATH)) {
  prev <- fread(PREV_PATH, encoding = "UTF-8")
  for (col in c("dsp_id", "fandian_ratio", "dsp_lo", "dsp_hi", "recommended_ssp_bid")) {
    if (col %in% names(prev)) prev[, (col) := as.numeric(get(col))]
  }
  prev <- prev[dsp_id == DSP_ID]
  prev <- prev[, c(seg_cols, "dsp_lo", "dsp_hi", "recommended_ssp_bid"), with = FALSE]
  merged_prev <- merge(dt[, c(seg_cols, "dsp_lo", "dsp_hi"), with = FALSE], prev,
                       by = c(seg_cols, "dsp_lo", "dsp_hi"), all.x = TRUE)
  matched <- !is.na(merged_prev$recommended_ssp_bid)
  cap_center[matched] <- merged_prev$recommended_ssp_bid[matched]
  message(sprintf("  日变化 cap 锚点：%d/%d keys 使用上一版部署价", sum(matched), nrow(dt)))
}
dt[, rec_ssp := pmin(pmax(rec_ssp, cap_center * (1 - CAP_MAX)), cap_center * (1 + CAP_MAX))]

# 3. segment 内跨 tier 单调（cummax，按 dsp_lo 升序）
setorderv(dt, c(seg_cols, "dsp_lo"))
dt[, rec_ssp := cummax(rec_ssp), by = seg_cols]

# 4. round 1dp、过滤非法价
dt[, recommended_ssp_bid := round(rec_ssp, 1)]
dt <- dt[!is.na(recommended_ssp_bid) & recommended_ssp_bid > 0]

message(sprintf("生产表 keys: %d", nrow(dt)))

# ── 8 列 minimal（serving 契约：dsp_id 必须第一列）─────────
minimal <- dt[, .(dsp_id, os_label, pkg_name, hour_group, fandian_ratio,
                  dsp_lo, dsp_hi, recommended_ssp_bid)]
minimal[, dsp_id := as.integer(dsp_id)]
minimal[, dsp_lo := as.integer(round(dsp_lo))]
minimal[, dsp_hi := as.integer(round(dsp_hi))]

fwrite(dt, file.path(prod_dir, "lookup_table_v6_bid_shading_prod.csv"), row.names = FALSE)
fwrite(minimal, file.path(prod_dir, "lookup_table_v6_bid_shading_prod_minimal.csv"), row.names = FALSE)

# ── 汇总 ───────────────────────────────────────────────────
price_ratio <- dt$recommended_ssp_bid / pmax(dt$cur_ssp, 1)
summary_dt <- data.table(
  prod_date     = PROD_DATE,
  n_keys        = nrow(dt),
  n_raise       = sum(dt$recommended_ssp_bid > dt$cur_ssp * 1.001),
  n_lower       = sum(dt$recommended_ssp_bid < dt$cur_ssp * 0.999),
  n_same        = sum(abs(dt$recommended_ssp_bid / pmax(dt$cur_ssp, 1) - 1) <= 0.001),
  n_cautious    = sum(dt$reliability == "cautious"),
  avg_price_ratio = round(mean(price_ratio, na.rm = TRUE), 4),
  med_price_ratio = round(median(price_ratio, na.rm = TRUE), 4),
  pct_at_eff_cap = round(100 * mean(dt$rec_ssp >= dt$eff_rev_rep * PROFIT_CAP * 0.999, na.rm = TRUE), 2),
  pct_boundary   = round(100 * mean(dt$rec_ssp <= dt$p_lo | dt$rec_ssp >= dt$p_hi, na.rm = TRUE), 2),
  pct_parent_support = round(100 * mean(dt$support_source != "seg", na.rm = TRUE), 2),
  n_requests_616 = sum(dt$n_616, na.rm = TRUE)
)
fwrite(summary_dt, file.path(prod_dir, "prod_summary.csv"), row.names = FALSE)
message("=== 生产表汇总 ===")
print(summary_dt, row.names = FALSE)

message(sprintf("输出目录: %s", prod_dir))
message("✅ 生产表物化完成")
