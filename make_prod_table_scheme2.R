# ============================================================
#  ADX ssp_bid 优化  v6 Scheme 2 — 生产查找表生成脚本（中期方案）
#
#  改动：
#    - MIN_N_OOS 从 100 降至 30
#    - 允许 moderate 与 cautious 稳定性 segment 上线
#    - 对 shrunk_from_parent != "none" 的条目使用更保守的 cap
#
#  用法：
#    Rscript make_prod_table_scheme2.R [input_csv] [target_date] [output_base_dir]
# ============================================================

library(data.table)

# ── 命令行参数 ─────────────────────────────────────────────
args <- commandArgs(trailingOnly = TRUE)

INPUT_CSV <- if (length(args) >= 1) args[1] else {
  "output_all/optimization_v6_scheme2_616/lookup_table_v6_spark_cluster.csv"
}

TARGET_DATE <- if (length(args) >= 2) args[2] else {
  format(Sys.Date(), "%Y%m%d")
}

OUTPUT_BASE <- if (length(args) >= 3) args[3] else {
  dirname(INPUT_CSV)
}

# ── 可配置参数 ─────────────────────────────────────────────
PROFIT_SAFETY_FACTOR       <- 0.99
PROFIT_SAFETY_FACTOR_SHRUNK <- 0.95
MIN_N_OOS                  <- 30L
CAP_MAX                    <- 0.30
CAP_SHRUNK_MAX             <- 0.05

RELIABILITY_MAP <- c(
  "可靠"   = "reliable",
  "谨慎"   = "cautious",
  "不可信" = "untrusted"
)

ALPHA_BASE <- c(
  reliable  = 1.0,
  cautious  = 0.4,
  untrusted = 0.0
)

CAP_BASE <- c(
  reliable  = 0.20,
  cautious  = 0.10,
  untrusted = 0.00
)

STABILITY_MAP <- c(
  "stable"   = "stable",
  "moderate" = "moderate",
  "unstable" = "unstable"
)

USE_N_OOS_BOOST <- TRUE

# ── 输出路径 ───────────────────────────────────────────────
OUTPUT_DIR <- file.path(OUTPUT_BASE, "prod", TARGET_DATE)
dir.create(OUTPUT_DIR, showWarnings = FALSE, recursive = TRUE)
OUTPUT_CSV <- file.path(
  OUTPUT_DIR,
  "lookup_table_v6_spark_cluster_prod.csv"
)

# ── 读取完整查找表 ─────────────────────────────────────────
message(sprintf("Reading %s ...", INPUT_CSV))
lt <- fread(INPUT_CSV, encoding = "UTF-8")
message(sprintf("Input rows: %d", nrow(lt)))

# ── 字段映射到英文 ─────────────────────────────────────────
setnames(lt,
         old = c("dsp_bid_范围", "当前ssp_bid", "最优ssp_bid",
                 "n_holdout", "局部eff_rev", "提升z值",
                 "holdout提升_总量", "可靠性等级", "v6_stability_flag"),
         new = c("dsp_bid_range", "current_ssp_bid", "recommended_ssp_bid_raw",
                 "n_oos", "eff_rev", "z_val",
                 "expected_uplift", "reliability_cn", "stability_flag"),
         skip_absent = TRUE)

required_cols <- c("dsp_id", "os_label", "pkg_name", "hour_group",
                   "fandian_ratio", "dsp_tier", "dsp_bid_range",
                   "current_ssp_bid", "recommended_ssp_bid_raw",
                   "n_oos", "eff_rev", "z_val", "expected_uplift",
                   "reliability_cn", "stability_flag")
if (!"shrunk_from_parent" %in% names(lt)) lt[, shrunk_from_parent := "none"]
missing_cols <- setdiff(required_cols, names(lt))
if (length(missing_cols) > 0) {
  stop(sprintf("Missing columns in input: %s", paste(missing_cols, collapse = ", ")))
}

# ── 解析 dsp_bid 区间 ──────────────────────────────────────
range_mat <- regmatches(
  lt$dsp_bid_range,
  gregexpr("[0-9]+(\\.[0-9]+)?", lt$dsp_bid_range)
)
lt[, dsp_lo := as.numeric(sapply(range_mat, `[`, 1))]
lt[, dsp_hi := as.numeric(sapply(range_mat, `[`, 2))]

# ── reliability / stability 转英文 ─────────────────────────
lt[, reliability := RELIABILITY_MAP[reliability_cn]]
lt[, stability_flag := tolower(as.character(stability_flag))]
lt[, stability_flag := STABILITY_MAP[stability_flag]]
lt[is.na(shrunk_from_parent), shrunk_from_parent := "none"]

# ── eff_rev cap ────────────────────────────────────────────
lt[, model_ssp_bid := recommended_ssp_bid_raw]
lt[, safety_factor := ifelse(shrunk_from_parent == "none", PROFIT_SAFETY_FACTOR, PROFIT_SAFETY_FACTOR_SHRUNK)]
lt[!is.na(eff_rev) & eff_rev > 0,
   model_ssp_bid := pmin(model_ssp_bid, eff_rev * safety_factor)]
lt[, eff_rev_capped := model_ssp_bid < recommended_ssp_bid_raw - 1e-6]

# ── alpha 计算 ─────────────────────────────────────────────
lt[, alpha := ALPHA_BASE[reliability]]
if (USE_N_OOS_BOOST) {
  lt[, alpha := pmin(1.0, alpha + pmax(0, log10(pmax(1, n_oos) / 1000)) * 0.1)]
}

# ── 单日变化 cap 计算 ──────────────────────────────────────
lt[, max_change_ratio := CAP_BASE[reliability]]
lt[shrunk_from_parent != "none", max_change_ratio := pmin(max_change_ratio, CAP_SHRUNK_MAX)]
if (USE_N_OOS_BOOST) {
  lt[, max_change_ratio := pmin(CAP_MAX,
                                max_change_ratio + (n_oos / 1e6) * 0.05)]
}

# ── 把 reliability 直接 bake 进推荐价 ───────────────────────
lt[, recommended_ssp_bid := current_ssp_bid + alpha * (model_ssp_bid - current_ssp_bid)]
lt[, recommended_ssp_bid := pmin(
  pmax(recommended_ssp_bid, current_ssp_bid * (1 - max_change_ratio)),
  current_ssp_bid * (1 + max_change_ratio)
)]
lt[, recommended_ssp_bid := round(recommended_ssp_bid, 1)]
lt[, model_ssp_bid := round(model_ssp_bid, 1)]
lt[, price_capped := abs(recommended_ssp_bid - current_ssp_bid) >
                       abs(model_ssp_bid - current_ssp_bid) * alpha + 1e-6]

# ── 过滤 ───────────────────────────────────────────────────
# Scheme 2：包含 stable / moderate / unstable 中可靠/谨慎的部分，z>0
lt_prod <- lt[
  stability_flag %in% c("stable", "moderate", "unstable") &
  reliability %in% c("reliable", "cautious") &
  alpha > 0 &
  n_oos >= MIN_N_OOS &
  z_val > 0 &
  recommended_ssp_bid > 0 &
  !is.na(dsp_lo) & !is.na(dsp_hi)
]

message(sprintf("Production rows after filtering: %d", nrow(lt_prod)))
message(sprintf("  reliable: %d", sum(lt_prod$reliability == "reliable")))
message(sprintf("  cautious: %d", sum(lt_prod$reliability == "cautious")))
message(sprintf("  stable:   %d", sum(lt_prod$stability_flag == "stable")))
message(sprintf("  moderate: %d", sum(lt_prod$stability_flag == "moderate")))
message(sprintf("  unstable: %d", sum(lt_prod$stability_flag == "unstable")))
message(sprintf("  shrunk:   %d", sum(lt_prod$shrunk_from_parent != "none")))
message(sprintf("  eff_rev capped: %d", sum(lt_prod$eff_rev_capped)))

# ── 选择输出字段 ───────────────────────────────────────────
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
  stability_flag,
  reliability,
  alpha,
  max_change_ratio,
  z_val,
  n_oos,
  expected_uplift,
  shrunk_from_parent,
  eff_rev_capped,
  price_capped
)]

# ── 写入完整生产表 ─────────────────────────────────────────
fwrite(out, OUTPUT_CSV, row.names = FALSE)
message(sprintf("Production table written to: %s", OUTPUT_CSV))
message(sprintf("Total expected uplift: %.0f", sum(out$expected_uplift, na.rm = TRUE)))

# ── 写入极简生产表（仅线上必需字段）────────────────────────
OUTPUT_MINIMAL_CSV <- file.path(
  OUTPUT_DIR,
  "lookup_table_v6_spark_cluster_prod_minimal.csv"
)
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
