# ============================================================
#  多 dsp serving 表合并（按 dsp 独立合并，互不干扰）
#
#  读当前线上表，删除目标 dsp 的旧行，追加各 dsp 的新生产表行，
#  其他 dsp（如 616）的行原样保留——保证各自例行互不覆盖。
#
#  用法：
#    Rscript merge_prod_tables.R [live_path] [prod_date] [dsp_ids] [out_base] [output_path]
#
#  示例：
#    Rscript merge_prod_tables.R /home/dolphinscheduler/adx_price/lookup_table_v6_spark_cluster_prod_minimal.csv \
#        20260830 "767,439" output_all/optimization_v6_bid_shading \
#        /home/dolphinscheduler/adx_price/lookup_table_v6_spark_cluster_prod_minimal.csv.merged
# ============================================================

library(data.table)

args <- commandArgs(trailingOnly = TRUE)
LIVE_PATH  <- if (length(args) >= 1) args[1] else stop("必须提供 live_path")
PROD_DATE  <- if (length(args) >= 2) args[2] else stop("必须提供 prod_date")
DSP_IDS    <- if (length(args) >= 3) strsplit(args[3], ",")[[1]] else stop("必须提供 dsp_ids")
OUT_BASE   <- if (length(args) >= 4) args[4] else "output_all/optimization_v6_bid_shading"
OUTPUT_PATH <- if (length(args) >= 5) args[5] else paste0(LIVE_PATH, ".merged")

serving_cols <- c("dsp_id", "os_label", "pkg_name", "hour_group", "fandian_ratio",
                  "dsp_lo", "dsp_hi", "recommended_ssp_bid")

live <- fread(LIVE_PATH, encoding = "UTF-8")
if (!all(serving_cols %in% names(live))) {
  stop(sprintf("线上表缺少 serving 列: %s", paste(setdiff(serving_cols, names(live)), collapse = ", ")))
}
live[, dsp_id := as.integer(dsp_id)]
dsp_ids_int <- as.integer(DSP_IDS)

# 保留的非目标 dsp 行（616 等）
kept <- live[!dsp_id %in% dsp_ids_int]
n_before <- live[dsp_id %in% dsp_ids_int, .N]

# 追加各 dsp 新行（prod 日期缺文件时回退到最新可用日期，保证 02:30 合并幂等健壮）
new_rows <- rbindlist(lapply(DSP_IDS, function(d) {
  base <- sprintf("%s_dsp%s", OUT_BASE, d)
  p <- file.path(base, "prod", PROD_DATE, "lookup_table_v6_bid_shading_prod_minimal.csv")
  if (!file.exists(p)) {
    dates <- list.files(file.path(base, "prod"), pattern = "^[0-9]{8}$")
    if (length(dates) == 0) stop(sprintf("dsp %s 无任何生产表目录", d))
    p <- file.path(base, "prod", max(dates), "lookup_table_v6_bid_shading_prod_minimal.csv")
    message(sprintf("dsp %s: %s 不存在，回退到 %s", d, PROD_DATE, max(dates)))
  }
  if (!file.exists(p)) stop(sprintf("生产表不存在: %s", p))
  dt <- fread(p, encoding = "UTF-8")
  dt <- dt[, ..serving_cols]
  dt[, dsp_id := as.integer(dsp_id)]
  dt
}), use.names = TRUE, fill = TRUE)

merged <- rbindlist(list(kept[, ..serving_cols], new_rows), use.names = TRUE, fill = TRUE)
setcolorder(merged, serving_cols)  # dsp_id 必须第一列
merged <- merged[!is.na(dsp_id) & !is.na(dsp_lo) & !is.na(dsp_hi) &
                 !is.na(recommended_ssp_bid) & recommended_ssp_bid > 0]

fwrite(merged, OUTPUT_PATH, row.names = FALSE)

message(sprintf("合并完成：%s", OUTPUT_PATH))
message(sprintf("  替换 %d 行 → 新增 %d 行（dsp %s）", n_before, nrow(new_rows), DSP_IDS))
message(sprintf("  合并后总行数 %d，各 dsp 行数:", nrow(merged)))
print(merged[, .N, by = dsp_id][order(dsp_id)])
