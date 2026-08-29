# ============================================================
#  评估每个 segment 的历史 ssp_bid 覆盖度
#
#  用法：
#    Rscript analyze_ssp_coverage.R [coverage_raw_path] [output_dir]
#
#  默认：
#    coverage_raw_path = output_all/optimization_v6_observational_pdf/coverage_raw.csv
#    output_dir        = output_all/optimization_v6_observational_pdf/
# ============================================================

library(data.table)
library(ggplot2)

args <- commandArgs(trailingOnly = TRUE)
RAW_PATH   <- if (length(args) >= 1) args[1] else "output_all/optimization_v6_observational_pdf/coverage_raw.csv"
OUTPUT_DIR <- if (length(args) >= 2) args[2] else "output_all/optimization_v6_observational_pdf"

MIN_UNIQUE_SSP_SUFFICIENT <- 8L
MIN_UNIQUE_SSP_MODERATE   <- 4L
MIN_COVERAGE_SUFFICIENT   <- 0.60
MIN_COVERAGE_MODERATE     <- 0.30
N_BINS                    <- 10L

dir.create(OUTPUT_DIR, showWarnings = FALSE, recursive = TRUE)

message("读取 coverage raw ...")
cov <- fread(RAW_PATH, encoding = "UTF-8")
num_cols <- c("dsp_id", "fandian_ratio", "ssp_bid_round", "n_requests", "n_wins", "sum_effective_revenue", "sample_rate")
for (col in num_cols) {
  if (col %in% names(cov)) cov[, (col) := as.numeric(get(col))]
}
cov <- cov[!is.na(n_requests) & !is.na(n_wins) & !is.na(ssp_bid_round)]
seg_cols <- c("dsp_id", "os_label", "pkg_name", "hour_group", "fandian_ratio")

# segment 级别汇总
seg <- cov[, .(
  n_requests   = sum(n_requests, na.rm = TRUE),
  n_wins       = sum(n_wins, na.rm = TRUE),
  n_unique_ssp = uniqueN(ssp_bid_round),
  ssp_min      = min(ssp_bid_round, na.rm = TRUE),
  ssp_max      = max(ssp_bid_round, na.rm = TRUE),
  ssp_p05      = quantile(ssp_bid_round, 0.05, na.rm = TRUE),
  ssp_p25      = quantile(ssp_bid_round, 0.25, na.rm = TRUE),
  ssp_p50      = median(ssp_bid_round, na.rm = TRUE),
  ssp_p75      = quantile(ssp_bid_round, 0.75, na.rm = TRUE),
  ssp_p95      = quantile(ssp_bid_round, 0.95, na.rm = TRUE),
  sum_eff_rev  = sum(sum_effective_revenue, na.rm = TRUE)
), by = seg_cols]

seg[, V := sum_eff_rev / pmax(n_wins, 1)]
seg[, V := ifelse(is.finite(V) & V > 0, V, NA_real_)]
seg[, coverage_range := pmax(0, ssp_max - ssp_min)]
seg[, coverage_ratio := pmin(coverage_range / pmax(V, 1), 1.0)]

# covered bins: [0, V] 十等分里有多少个桶至少有一个 sample
calc_covered_bins <- function(dt, seg) {
  setkey(dt, dsp_id, os_label, pkg_name, hour_group, fandian_ratio)
  setkey(seg, dsp_id, os_label, pkg_name, hour_group, fandian_ratio)
  seg[, covered_bins := 0L]
  for (i in seq_len(nrow(seg))) {
    V_i <- seg$V[i]
    if (!is.finite(V_i) || V_i <= 0) next
    key_i <- seg[i, ..seg_cols]
    rows <- dt[key_i]
    if (nrow(rows) == 0) next
    breaks <- seq(0, V_i, length.out = N_BINS + 1)
    bins <- cut(rows$ssp_bid_round, breaks = breaks, include.lowest = TRUE)
    seg$covered_bins[i] <- length(unique(na.omit(as.integer(bins))))
  }
  seg
}
seg <- calc_covered_bins(cov, seg)

seg[, coverage_class := fcase(
  n_unique_ssp >= MIN_UNIQUE_SSP_SUFFICIENT & coverage_ratio >= MIN_COVERAGE_SUFFICIENT, "sufficient",
  n_unique_ssp >= MIN_UNIQUE_SSP_MODERATE   & coverage_ratio >= MIN_COVERAGE_MODERATE,   "moderate",
  default = "insufficient"
)]
seg[, coverage_class := factor(coverage_class, levels = c("sufficient", "moderate", "insufficient"))]

fwrite(seg, file.path(OUTPUT_DIR, "segment_coverage_report.csv"), row.names = FALSE)

# 汇总
summary_dt <- seg[, .(
  n_segments        = .N,
  n_sufficient      = sum(coverage_class == "sufficient"),
  n_moderate        = sum(coverage_class == "moderate"),
  n_insufficient    = sum(coverage_class == "insufficient"),
  pct_sufficient    = round(100 * mean(coverage_class == "sufficient"), 2),
  total_requests    = sum(n_requests),
  requests_sufficient = sum(n_requests[coverage_class == "sufficient"]),
  requests_moderate   = sum(n_requests[coverage_class == "moderate"]),
  requests_insufficient = sum(n_requests[coverage_class == "insufficient"])
)]
fwrite(summary_dt, file.path(OUTPUT_DIR, "segment_coverage_summary.csv"), row.names = FALSE)

message("=== Segment 覆盖度汇总 ===")
print(summary_dt, row.names = FALSE)

# 可视化
p1 <- ggplot(seg, aes(x = coverage_ratio, fill = coverage_class)) +
  geom_histogram(bins = 30, alpha = 0.8) +
  geom_vline(xintercept = c(MIN_COVERAGE_MODERATE, MIN_COVERAGE_SUFFICIENT), linetype = "dashed") +
  labs(title = "Segment 历史 ssp_bid 覆盖度分布",
       x = "coverage_range / V", y = "segment 数", fill = "覆盖等级") +
  theme_minimal()

ggsave(file.path(OUTPUT_DIR, "coverage_ratio_hist.png"), p1, width = 8, height = 5, dpi = 150)

p2 <- ggplot(seg, aes(x = n_unique_ssp, fill = coverage_class)) +
  geom_histogram(bins = 30, alpha = 0.8) +
  labs(title = "Segment 历史 ssp_bid 唯一值数量分布",
       x = "n_unique_ssp", y = "segment 数", fill = "覆盖等级") +
  theme_minimal()

ggsave(file.path(OUTPUT_DIR, "n_unique_ssp_hist.png"), p2, width = 8, height = 5, dpi = 150)

message(sprintf("输出目录: %s", OUTPUT_DIR))
message("✅ 完成")
