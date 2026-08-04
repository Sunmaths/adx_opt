# ============================================================
#  Scheme 4 生产表效果估算（基于 OOS 20260728 反事实）
#
#  输入：Scheme 4 各 revenue_weight 的 prod / lookup 表
#  输出：总利润、总收入、赢价率、出价变化对比
# ============================================================

library(data.table)

DSP_ID   <- "616"
OOS_DATE <- "20260728"
BASE_DIR <- file.path("output_all", paste0("optimization_v6_scheme4_dsp", DSP_ID))

OUT_DIR <- file.path("output_all", "scheme_comparison", sprintf("dsp%s_%s_scheme4_effect", DSP_ID, OOS_DATE))
dir.create(OUT_DIR, showWarnings = FALSE, recursive = TRUE)

weights <- c("0.1", "0.3", "0.7", "0.9")

read_prod <- function(rw) {
  prod_path <- file.path(BASE_DIR, paste0("revenue_weight_", rw), "prod", OOS_DATE,
                          "lookup_table_v6_spark_cluster_prod.csv")
  lookup_path <- file.path(BASE_DIR, paste0("revenue_weight_", rw), "lookup_table_v6_spark_cluster.csv")
  if (!file.exists(prod_path) || !file.exists(lookup_path)) return(NULL)

  prod <- fread(prod_path, encoding = "UTF-8")
  look <- fread(lookup_path, encoding = "UTF-8")

  # 统一字段名
  setnames(look,
           old = c("dsp_bid_范围", "当前ssp_bid", "最优ssp_bid",
                   "n_holdout", "局部eff_rev", "当前赢价率", "最优期望赢价率",
                   "当前实现利润_req", "最优实现利润_req", "holdout提升_总量",
                   "提升z值", "可靠性等级", "v6_stability_flag"),
           new = c("dsp_bid_range", "current_ssp_bid", "model_ssp_bid",
                   "n_oos", "eff_rev", "current_wr", "opt_wr",
                   "current_profit_req", "opt_profit_req", "expected_uplift",
                   "z_val", "reliability_cn", "stability_flag"),
           skip_absent = TRUE)

  # 保留 lookup 中用于估算的列
  lk <- look[, .(dsp_id, os_label, pkg_name, hour_group, fandian_ratio,
                dsp_tier, current_ssp_bid, model_ssp_bid, n_oos,
                eff_rev, current_wr, opt_wr, current_profit_req,
                opt_profit_req, expected_uplift)]

  # 用 prod 的 recommended 与 direction
  pd <- prod[, .(dsp_id, os_label, pkg_name, hour_group, fandian_ratio,
                dsp_tier, recommended_ssp_bid, direction)]

  dt <- merge(lk, pd, by = c("dsp_id", "os_label", "pkg_name", "hour_group", "fandian_ratio", "dsp_tier"),
             all.x = TRUE)

  # 部分列可能被 fread 读成字符，强制转数值；赢价率带百分号需先去掉
  num_cols <- c("current_ssp_bid", "model_ssp_bid", "n_oos", "eff_rev",
                "current_profit_req", "opt_profit_req",
                "expected_uplift", "recommended_ssp_bid")
  for (col in intersect(num_cols, names(dt))) {
    dt[, (col) := as.numeric(gsub(",", "", get(col)))]
  }
  for (col in c("current_wr", "opt_wr")) {
    if (col %in% names(dt)) {
      dt[, (col) := as.numeric(gsub("%", "", get(col))) / 100]
    }
  }

  dt
}

effect_list <- lapply(weights, function(w) {
  dt <- read_prod(w)
  if (is.null(dt)) return(NULL)

  # 用 n_oos 加权求总
  dt[, current_revenue_req := current_wr * eff_rev]
  dt[, opt_revenue_req     := opt_wr    * eff_rev]

  data.table(
    revenue_weight = w,
    prod_rows = nrow(dt),
    total_n_oos = sum(dt$n_oos, na.rm = TRUE),
    current_profit_total = sum(dt$current_profit_req * dt$n_oos, na.rm = TRUE),
    opt_profit_total     = sum(dt$opt_profit_req     * dt$n_oos, na.rm = TRUE),
    profit_uplift        = sum(dt$expected_uplift, na.rm = TRUE),
    current_revenue_total = sum(dt$current_revenue_req * dt$n_oos, na.rm = TRUE),
    opt_revenue_total     = sum(dt$opt_revenue_req     * dt$n_oos, na.rm = TRUE),
    revenue_uplift        = sum((dt$opt_revenue_req - dt$current_revenue_req) * dt$n_oos, na.rm = TRUE),
    current_wr_avg = weighted.mean(dt$current_wr, dt$n_oos, na.rm = TRUE),
    opt_wr_avg     = weighted.mean(dt$opt_wr,     dt$n_oos, na.rm = TRUE),
    current_price_avg = weighted.mean(dt$current_ssp_bid, dt$n_oos, na.rm = TRUE),
    model_price_avg   = weighted.mean(dt$model_ssp_bid,   dt$n_oos, na.rm = TRUE),
    rec_price_avg     = weighted.mean(dt$recommended_ssp_bid, dt$n_oos, na.rm = TRUE),
    pct_raise = mean(dt$direction == "raise", na.rm = TRUE),
    pct_lower = mean(dt$direction == "lower", na.rm = TRUE),
    pct_same  = mean(dt$direction == "same",  na.rm = TRUE)
  )
})

effect_dt <- rbindlist(effect_list, use.names = TRUE)

# 增加利润 / 收入变化百分比
effect_dt[, profit_uplift_pct := ifelse(current_profit_total != 0,
                                        profit_uplift / abs(current_profit_total) * 100, NA)]
effect_dt[, revenue_uplift_pct := ifelse(current_revenue_total != 0,
                                         revenue_uplift / current_revenue_total * 100, NA)]

fwrite(effect_dt, file.path(OUT_DIR, "scheme4_effect_summary.csv"))

message("=== Scheme 4 生产表效果估算（OOS 20260728）===")
print(effect_dt[, .(revenue_weight, prod_rows, total_n_oos,
                    current_profit_total, opt_profit_total, profit_uplift, profit_uplift_pct,
                    current_revenue_total, opt_revenue_total, revenue_uplift, revenue_uplift_pct,
                    current_wr_avg, opt_wr_avg,
                    current_price_avg, model_price_avg, rec_price_avg,
                    pct_raise, pct_lower, pct_same)], row.names = FALSE)

message(sprintf("\n详细结果：%s", OUT_DIR))
