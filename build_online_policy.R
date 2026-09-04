# ============================================================
#  为观察性 CDF 方案生成“线上实时校准 + 动态门禁”策略表
#
#  思路：
#    - 离线生成 base 推荐价，并记录训练期 CDF 在当前价/推荐价的期望。
#    - 线上每小时用实时当前价观测 win_rate 与训练期期望相比，得到 scale。
#    - 仅当预测推荐价收入 ≥ 当前价收入 * (1 + REVENUE_MARGIN) 时才切换。
#    - 同时设置赢价率跌幅和单价变化 hard cap。
#
#  用法：
#    Rscript build_online_policy.R [prod_full_path] [output_dir] [prod_date]
# ============================================================

library(data.table)

args <- commandArgs(trailingOnly = TRUE)
PROD_PATH  <- if (length(args) >= 1) args[1] else "output_all/optimization_v6_observational_pdf/prod/20260815/lookup_table_v6_observational_pdf_prod.csv"
OUTPUT_DIR <- if (length(args) >= 2) args[2] else "output_all/optimization_v6_observational_pdf"
PROD_DATE  <- if (length(args) >= 3) args[3] else "20260815"

REVENUE_MARGIN <- as.numeric(Sys.getenv("OBS_REVENUE_MARGIN", "0.00"))  # 推荐收入需比当前高多少才切换
MAX_PRICE_CHANGE <- as.numeric(Sys.getenv("OBS_MAX_PRICE_CHANGE", "0.15"))
MIN_SCALE        <- as.numeric(Sys.getenv("OBS_MIN_SCALE", "0.50"))      # scale 低于此直接不切换

seg_cols <- c("dsp_id", "os_label", "pkg_name", "hour_group", "fandian_ratio")

dir.create(OUTPUT_DIR, showWarnings = FALSE, recursive = TRUE)

message("读取生产表 ...")
prod <- fread(PROD_PATH, encoding = "UTF-8")
prod[, dsp_id := as.numeric(dsp_id)]
prod[, fandian_ratio := as.numeric(fandian_ratio)]

# 训练期 CDF 在当前价和推荐价的期望收入/利润
# 保留 V 供线上校准脚本使用
policy_keep_v <- TRUE
prod[, current_revenue_train := train_wr_current * V]
prod[, rec_revenue_train    := train_wr_rec * V]
prod[, current_profit_train := train_wr_current * (V - current_ssp_bid)]
prod[, rec_profit_train     := train_wr_rec * (V - recommended_ssp_bid)]

# 计算切换 scale 阈值：scale * rec_revenue_train >= current_revenue_train * (1 + margin)
prod[, scale_threshold := current_revenue_train * (1 + REVENUE_MARGIN) / pmax(rec_revenue_train, 1e-9)]
prod[, scale_threshold := pmax(0.01, pmin(scale_threshold, 10))]

# hard cap：最终线上价不能超过当前价 ± MAX_PRICE_CHANGE
prod[, online_min_price := current_ssp_bid * (1 - MAX_PRICE_CHANGE)]
prod[, online_max_price := current_ssp_bid * (1 + MAX_PRICE_CHANGE)]
prod[, recommended_ssp_bid := pmin(pmax(recommended_ssp_bid, online_min_price), online_max_price)]

# 输出策略表
policy <- prod[, .(dsp_id, os_label, pkg_name, hour_group, fandian_ratio, dsp_lo, dsp_hi,
                   current_ssp_bid, recommended_ssp_bid, V,
                   train_wr_current, train_wr_rec,
                   current_revenue_train, rec_revenue_train,
                   current_profit_train, rec_profit_train,
                   scale_threshold, max_price_change = MAX_PRICE_CHANGE)]

OUT_PROD <- file.path(OUTPUT_DIR, "prod", PROD_DATE)
dir.create(OUT_PROD, showWarnings = FALSE, recursive = TRUE)
fwrite(policy, file.path(OUT_PROD, "online_policy.csv"), row.names = FALSE)

summary <- policy[, .(
  n_keys = .N,
  n_rec_better = sum(rec_revenue_train >= current_revenue_train * (1 + REVENUE_MARGIN), na.rm = TRUE),
  avg_price_ratio = weighted.mean(recommended_ssp_bid / pmax(current_ssp_bid, 1), current_ssp_bid, na.rm = TRUE),
  median_scale_threshold = median(scale_threshold, na.rm = TRUE),
  min_scale_threshold = min(scale_threshold, na.rm = TRUE),
  max_scale_threshold = max(scale_threshold, na.rm = TRUE)
)]

message("\n=== 线上策略表汇总 ===")
print(summary, row.names = FALSE)
message(sprintf("\n输出: %s", file.path(OUT_PROD, "online_policy.csv")))
message("✅ 完成")
