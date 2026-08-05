# ============================================================
#  ADX ssp_bid 优化  v6 长期方案 — 生产查找表生成脚本
#
#  输入：opt_v6_longterm_gbm.R 产出的 lookup_table_v6_longterm_raw.csv
#  处理：应用 profit safety cap、日变化 cap、过滤
#  输出：生产可用查找表
#
#  用法：
#    Rscript make_prod_table_longterm.R [input_csv] [target_date] [output_base_dir]
# ============================================================

library(data.table)

args <- commandArgs(trailingOnly = TRUE)

INPUT_CSV <- if (length(args) >= 1) args[1] else {
  "output_all/optimization_v6_longterm_dsp616/lookup_table_v6_longterm_raw.csv"
}

TARGET_DATE <- if (length(args) >= 2) args[2] else {
  format(Sys.Date(), "%Y%m%d")
}

OUTPUT_BASE <- if (length(args) >= 3) args[3] else {
  dirname(INPUT_CSV)
}

# ── 可配置参数 ─────────────────────────────────────────────
PROFIT_SAFETY_FACTOR <- 1.00      # revenue 方案允许顶到盈亏平衡
MIN_N_TRAIN          <- 30L
CAP_MAX              <- 0.30      # 相对当前价的最大变化
ALPHA                <- 1.0       # 长期方案直接使用模型价，不混合当前价
mono_keys            <- c("os_label", "pkg_name", "hour_group", "fandian_ratio")

# ── 输出路径 ───────────────────────────────────────────────
OUTPUT_DIR <- file.path(OUTPUT_BASE, "prod", TARGET_DATE)
dir.create(OUTPUT_DIR, showWarnings = FALSE, recursive = TRUE)
OUTPUT_CSV <- file.path(OUTPUT_DIR, "lookup_table_v6_longterm_prod.csv")

# ── 读取输入 ───────────────────────────────────────────────
message(sprintf("Reading %s ...", INPUT_CSV))
lt <- fread(INPUT_CSV, encoding = "UTF-8")
message(sprintf("Input rows: %d", nrow(lt)))

required_cols <- c("dsp_id", "os_label", "pkg_name", "hour_group",
                   "fandian_ratio", "dsp_tier", "dsp_lo", "dsp_hi",
                   "当前ssp_bid", "最优ssp_bid", "n_train", "局部eff_rev")
missing_cols <- setdiff(required_cols, names(lt))
if (length(missing_cols) > 0) {
  stop(sprintf("Missing columns in input: %s", paste(missing_cols, collapse = ", ")))
}

# 重命名为英文便于处理
setnames(lt,
         old = c("当前ssp_bid", "最优ssp_bid", "局部eff_rev"),
         new = c("current_ssp_bid", "recommended_ssp_bid_raw", "eff_rev"))

# ── profit safety cap ──────────────────────────────────────
lt[, model_ssp_bid := recommended_ssp_bid_raw]
lt[!is.na(eff_rev) & eff_rev > 0,
   model_ssp_bid := pmin(model_ssp_bid, eff_rev * PROFIT_SAFETY_FACTOR)]
lt[, eff_rev_capped := model_ssp_bid < recommended_ssp_bid_raw - 1e-6]

# ── 日变化 cap（长期方案也保留，避免价格剧烈波动）────────────
lt[, max_change_ratio := pmin(CAP_MAX, 0.20)]
lt[, recommended_ssp_bid := current_ssp_bid + ALPHA * (model_ssp_bid - current_ssp_bid)]
lt[, recommended_ssp_bid := pmin(
  pmax(recommended_ssp_bid, current_ssp_bid * (1 - max_change_ratio)),
  current_ssp_bid * (1 + max_change_ratio)
)]

# ── 跨 dsp_tier 单调性后处理 ──────────────────────────────────
lt[, order_idx := .I]
setorder(lt, os_label, pkg_name, hour_group, fandian_ratio, dsp_lo)
lt[, recommended_ssp_bid := cummax(recommended_ssp_bid), by = mono_keys]
setorder(lt, order_idx)
lt[, order_idx := NULL]

lt[, recommended_ssp_bid := round(recommended_ssp_bid, 1)]
lt[, model_ssp_bid := round(model_ssp_bid, 1)]
lt[, direction := fcase(
  recommended_ssp_bid > current_ssp_bid + 1e-6, "raise",
  recommended_ssp_bid < current_ssp_bid - 1e-6, "lower",
  default = "same"
)]

# ── 过滤 ───────────────────────────────────────────────────
lt_prod <- lt[
  n_train >= MIN_N_TRAIN &
  recommended_ssp_bid > 0 &
  !is.na(dsp_lo) & !is.na(dsp_hi) &
  !is.na(eff_rev) & eff_rev > 0
]

message(sprintf("Production rows after filtering: %d", nrow(lt_prod)))
message(sprintf("  eff_rev capped: %d", sum(lt_prod$eff_rev_capped)))

# ── 输出字段 ───────────────────────────────────────────────
out <- lt_prod[, .(
  dsp_id,
  os_label,
  pkg_name,
  hour_group,
  fandian_ratio,
  dsp_tier,
  dsp_lo,
  dsp_hi,
  model_ssp_bid,
  recommended_ssp_bid,
  current_ssp_bid,
  eff_rev,
  alpha = ALPHA,
  max_change_ratio,
  n_train,
  eff_rev_capped
)]

fwrite(out, OUTPUT_CSV, row.names = FALSE)
message(sprintf("Production table written to: %s", OUTPUT_CSV))

# 极简版
OUTPUT_MINIMAL_CSV <- file.path(OUTPUT_DIR, "lookup_table_v6_longterm_prod_minimal.csv")
out_minimal <- lt_prod[, .(
  dsp_id,
  os_label,
  pkg_name,
  hour_group,
  fandian_ratio,
  dsp_lo,
  dsp_hi,
  recommended_ssp_bid
)]
fwrite(out_minimal, OUTPUT_MINIMAL_CSV, row.names = FALSE)
message(sprintf("Minimal production table written to: %s", OUTPUT_MINIMAL_CSV))

# ── 汇总 ─────────────────────────────────────────────────────
summary_dt <- lt[, .(
  n_segments = .N,
  n_matched = sum(!is.na(recommended_ssp_bid)),
  total_current_price = sum(current_ssp_bid, na.rm = TRUE),
  total_rec_price = sum(recommended_ssp_bid, na.rm = TRUE),
  avg_current_price = mean(current_ssp_bid, na.rm = TRUE),
  avg_rec_price = mean(recommended_ssp_bid, na.rm = TRUE),
  avg_price_ratio = weighted.mean(recommended_ssp_bid / pmax(current_ssp_bid, 1), current_ssp_bid, na.rm = TRUE),
  n_raise = sum(direction == "raise"),
  n_lower = sum(direction == "lower"),
  n_same  = sum(direction == "same")
)]
fwrite(summary_dt, file.path(OUTPUT_DIR, "prod_summary.csv"))
message("\n=== 生产表汇总 ===")
print(summary_dt, row.names = FALSE)
message("\n✅ 完成")
