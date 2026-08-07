# ============================================================
#  Portfolio v2e 生产表生成 —— 连续曲线 + 稠密 dsp_bid grid
#
#  不再依赖 Scheme3 baseline，也不再做 v2d 那种“事后扩展”。
#  对每个 segment 使用固定的 dsp_bid 切分，生成覆盖 [0, 999999] 的 tier，
#  价格由 v2e 输出的全局 optimal_price_ratio 直接计算：
#      recommended_ssp_bid = r_opt * eff_rev_bin * MONEY_DIVISOR
#
#  用法：
#    Rscript make_prod_table_portfolio_v2e.R \
#      [portfolio_dir] [prod_date] [dsp_id] [response_points_dir]
#
#  参数：
#    portfolio_dir      : optimize_portfolio_v2e.R 输出目录
#    prod_date          : 生产表日期
#    dsp_id             : 默认 616
#    response_points_dir: build_response_points_cross_dsp.R 输出目录，默认从 portfolio_dir 推断
# ============================================================

library(data.table)

args <- commandArgs(trailingOnly = TRUE)
PORTFOLIO_DIR <- if (length(args) >= 1) args[1] else {
  "output_all/online_effect/portfolio_v2e_final_final_sb100_g101_dsp616"
}
PROD_DATE <- if (length(args) >= 2) args[2] else format(Sys.Date(), "%Y%m%d")
DSP_ID <- if (length(args) >= 3) args[3] else "616"
RESPONSE_POINTS_DIR <- if (length(args) >= 4) args[4] else {
  # 默认尝试推断：把 portfolio 目录名里的 portfolio_v2e_ 替换为 response_points_cross_dsp_
  file.path(dirname(PORTFOLIO_DIR),
            gsub("^portfolio_v2e_", "response_points_cross_dsp_", basename(PORTFOLIO_DIR)))
}

OUTPUT_DIR <- file.path("output_all", paste0("optimization_v6_portfolio_v2e_dsp", DSP_ID), "prod", PROD_DATE)
dir.create(OUTPUT_DIR, showWarnings = FALSE, recursive = TRUE)

seg_cols <- c("os_label", "pkg_name", "hour_group", "fandian_ratio")
tier_cols <- c("dsp_lo", "dsp_hi")
mono_keys <- seg_cols
num_key_cols <- c("fandian_ratio", "dsp_lo", "dsp_hi")

MONEY_DIVISOR <- 1000 * 100
PROFIT_SAFETY_FACTOR <- 0.99
MIN_PRICE <- 1

# 固定 dsp_bid 切分点（与数据无关，避免“事后扩展”）
DSP_BREAKS <- c(0L, 10L, 25L, 50L, 100L, 200L, 500L, 1000L, 2000L,
                5000L, 10000L, 20000L, 50000L, 100000L, 200000L, 500000L, 999999L)

# ── 读取 v2e 全局 price ratio ────────────────────────────────
message(sprintf("Reading optimal price ratio from %s ...", PORTFOLIO_DIR))
ratio_file <- file.path(PORTFOLIO_DIR, "optimal_price_ratio.csv")
if (!file.exists(ratio_file)) {
  stop("找不到 optimal_price_ratio.csv，请先运行 optimize_portfolio_v2e.R")
}
ratio_dt <- fread(ratio_file)
R_OPT <- as.numeric(ratio_dt$optimal_price_ratio[1])
if (is.na(R_OPT) || R_OPT <= 0 || R_OPT > 1) {
  stop(sprintf("optimal_price_ratio 异常：%.6f", R_OPT))
}
message(sprintf("全局 optimal_price_ratio = %.6f", R_OPT))

# ── 读取 current_price，得到需要服务的 segment 列表 ─────────
message(sprintf("Reading current_price from %s ...", RESPONSE_POINTS_DIR))
cur <- fread(file.path(RESPONSE_POINTS_DIR, "current_price.csv"), encoding = "UTF-8")
for (col in num_key_cols) cur[, (col) := as.numeric(get(col))]

# 清洗：key 完整、有正当前价、有请求量
cur <- cur[complete.cases(cur[, ..seg_cols]) &
           !is.na(p_current) & p_current > 0 &
           !is.na(n_req_616) & n_req_616 > 0, ]

if (nrow(cur) == 0) stop("current_price.csv 没有有效 segment")

# segment 级别的 base_price（加权当前价）
seg_base <- cur[,
  .(
    base_price = round(weighted.mean(p_current, n_req_616, na.rm = TRUE) * MONEY_DIVISOR, 1),
    max_obs_dsp = as.numeric(max(dsp_hi, na.rm = TRUE)),
    total_requests = sum(n_req_616, na.rm = TRUE)
  ),
  by = seg_cols
]

# ── 生成固定 grid ────────────────────────────────────────────
# 每个 segment × 每个 dsp_bid bin 一行
grid <- data.table(
  dsp_lo = head(DSP_BREAKS, -1),
  dsp_hi = tail(DSP_BREAKS, -1)
)
grid[, mid_dsp := (dsp_lo + dsp_hi) / 2]

# 笛卡尔积：segment × bin
out <- CJ(
  os_label = unique(seg_base$os_label),
  pkg_name = unique(seg_base$pkg_name),
  hour_group = unique(seg_base$hour_group),
  fandian_ratio = unique(seg_base$fandian_ratio),
  dsp_lo = grid$dsp_lo,
  sorted = FALSE
)
out <- merge(out, grid, by = "dsp_lo", all.x = TRUE)
out <- merge(out, seg_base, by = seg_cols, all.x = TRUE)
out <- out[!is.na(base_price)]  # 只保留 current_price 里出现过的 segment

# 计算每个 bin 的有效收入和推荐价
# 防止极端高 bin 导致天价：每个 segment 的价格不超过其观测到的最大 dsp_bid 对应的价格
out[, eff_dsp := pmin(mid_dsp, max_obs_dsp)]
out[, eff_rev_bin := eff_dsp * pmax(1 - fandian_ratio, 0, na.rm = TRUE)]
out[, recommended_ssp_bid := round(R_OPT * eff_dsp * pmax(1 - fandian_ratio, 0, na.rm = TRUE), 1)]

# 利润安全帽 + 最小正价
out[, eff_rev_cap := round(eff_dsp * pmax(1 - fandian_ratio, 0, na.rm = TRUE) * PROFIT_SAFETY_FACTOR, 1)]
out[, recommended_ssp_bid := pmax(MIN_PRICE,
                                  pmin(recommended_ssp_bid, eff_rev_cap, na.rm = TRUE),
                                  na.rm = TRUE)]

# source / price_ratio
out[, source := "v2e"]
out[, price_ratio := ifelse(base_price > 0, recommended_ssp_bid / base_price, NA_real_)]

# 跨 tier 单调性（保险）
setorderv(out, c(mono_keys, "dsp_lo"))
out[, recommended_ssp_bid := cummax(recommended_ssp_bid), by = mono_keys]

# 兜底：删除异常行
out <- out[!is.na(recommended_ssp_bid) & recommended_ssp_bid > 0]

# ── 输出 minimal 生产表 ──────────────────────────────────────
out[, dsp_id := as.integer(DSP_ID)]
out_minimal <- out[, c("dsp_id", seg_cols, tier_cols, "recommended_ssp_bid"), with = FALSE]
setorderv(out_minimal, c("dsp_id", mono_keys, "dsp_lo"))
fwrite(out_minimal, file.path(OUTPUT_DIR, "lookup_table_v6_spark_cluster_prod_minimal.csv"))
message(sprintf("Minimal 生产表：%d 行", nrow(out_minimal)))

# ── 输出 full 生产表 ─────────────────────────────────────────
full_cols <- c("dsp_id", seg_cols, tier_cols, "base_price", "price_ratio", "source", "recommended_ssp_bid")
out_full <- out[, full_cols, with = FALSE]
setcolorder(out_full, c("dsp_id", seg_cols, tier_cols, setdiff(full_cols, c("dsp_id", seg_cols, tier_cols))))
fwrite(out_full, file.path(OUTPUT_DIR, "lookup_table_v6_spark_cluster_prod_full.csv"))

# ── 汇总 ─────────────────────────────────────────────────────
summary_dt <- out[, .(
  n_segments = .N,
  n_v2e = sum(source == "v2e"),
  avg_rec_price = mean(recommended_ssp_bid, na.rm = TRUE),
  avg_base_price = mean(base_price, na.rm = TRUE),
  n_raise = sum(recommended_ssp_bid > base_price + 1e-6, na.rm = TRUE),
  n_lower = sum(recommended_ssp_bid < base_price - 1e-6, na.rm = TRUE),
  n_same  = sum(abs(recommended_ssp_bid - base_price) <= 1e-6, na.rm = TRUE),
  n_zero  = sum(recommended_ssp_bid <= 0, na.rm = TRUE),
  n_above_cap = sum(recommended_ssp_bid > eff_rev_cap + 1e-6, na.rm = TRUE)
)]

fwrite(summary_dt, file.path(OUTPUT_DIR, "prod_summary.csv"))

message("\n=== Portfolio v2e 生产表汇总（连续曲线 + 稠密 grid）===")
print(summary_dt, row.names = FALSE)
message(sprintf("\n结果保存：%s", OUTPUT_DIR))
message("\n✅ 完成")
