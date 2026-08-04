# ============================================================
#  对比 Scheme 4（revenue_weight 网格）与 Scheme 4b（利润/收入双约束）
#
#  基于 OOS 20260728 反事实估算总利润、总收入、赢价率变化
# ============================================================

library(data.table)

DSP_ID   <- "616"
OOS_DATE <- "20260728"

OUT_DIR <- file.path("output_all", "scheme_comparison", sprintf("dsp%s_%s_scheme4_vs_4b", DSP_ID, OOS_DATE))
dir.create(OUT_DIR, showWarnings = FALSE, recursive = TRUE)

# ── 工具函数 ───────────────────────────────────────────────
read_scheme <- function(base_dir, name, weights = NULL) {
  if (!is.null(weights)) {
    res_list <- lapply(weights, function(w) {
      prod_path <- file.path(base_dir, paste0("revenue_weight_", w), "prod", OOS_DATE,
                              "lookup_table_v6_spark_cluster_prod.csv")
      look_path <- file.path(base_dir, paste0("revenue_weight_", w), "lookup_table_v6_spark_cluster.csv")
      dt <- read_one(prod_path, look_path)
      if (is.null(dt)) return(NULL)
      dt[, scheme := paste0(name, "_rw", w)]
      dt
    })
    return(rbindlist(res_list, use.names = TRUE))
  } else {
    prod_path <- file.path(base_dir, "prod", OOS_DATE,
                            "lookup_table_v6_spark_cluster_prod.csv")
    look_path <- file.path(base_dir, "lookup_table_v6_spark_cluster.csv")
    dt <- read_one(prod_path, look_path)
    if (is.null(dt)) return(NULL)
    dt[, scheme := name]
    dt
  }
}

read_one <- function(prod_path, look_path) {
  if (!file.exists(prod_path) || !file.exists(look_path)) return(NULL)
  prod <- fread(prod_path, encoding = "UTF-8")
  look <- fread(look_path, encoding = "UTF-8")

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

  lk <- look[, .(dsp_id, os_label, pkg_name, hour_group, fandian_ratio,
                dsp_tier, current_ssp_bid, model_ssp_bid, n_oos,
                eff_rev, current_wr, opt_wr, current_profit_req,
                opt_profit_req, expected_uplift)]

  pd <- prod[, .(dsp_id, os_label, pkg_name, hour_group, fandian_ratio,
                dsp_tier, recommended_ssp_bid, direction)]

  dt <- merge(lk, pd, by = c("dsp_id", "os_label", "pkg_name", "hour_group", "fandian_ratio", "dsp_tier"),
             all.x = TRUE)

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

  dt[, current_revenue_req := current_wr * eff_rev]
  dt[, opt_revenue_req     := opt_wr    * eff_rev]
  dt[, revenue_uplift_req  := opt_revenue_req - current_revenue_req]
  dt[, profit_not_worse    := opt_profit_req >= current_profit_req]
  dt[, revenue_not_worse   := opt_revenue_req >= current_revenue_req]
  dt[, both_not_worse      := profit_not_worse & revenue_not_worse]

  dt
}

# ── 读取五种方案 ───────────────────────────────────────────
scheme4_weights <- c("0.1", "0.3", "0.7", "0.9")
scheme4_dir  <- file.path("output_all", paste0("optimization_v6_scheme4_dsp", DSP_ID))
scheme4b_dir <- file.path("output_all", paste0("optimization_v6_scheme4b_dsp", DSP_ID))
scheme4c_dir <- file.path("output_all", paste0("optimization_v6_scheme4c_dsp", DSP_ID))
scheme4d_dir <- file.path("output_all", paste0("optimization_v6_scheme4d_dsp", DSP_ID))
scheme4d_sf100_dir <- file.path("output_all", paste0("optimization_v6_scheme4d_dsp", DSP_ID, "_sf100"))

dt4  <- read_scheme(scheme4_dir,  "scheme4",  scheme4_weights)
dt4b <- read_scheme(scheme4b_dir, "scheme4b", NULL)
dt4c <- read_scheme(scheme4c_dir, "scheme4c", NULL)
dt4d <- read_scheme(scheme4d_dir, "scheme4d", NULL)
dt4d_sf100 <- read_scheme(scheme4d_sf100_dir, "scheme4d_sf100", NULL)

all_dt <- rbindlist(list(dt4, dt4b, dt4c, dt4d, dt4d_sf100), use.names = TRUE, fill = TRUE)

# ── 汇总 ───────────────────────────────────────────────────
summarize_scheme <- function(dt) {
  data.table(
    scheme = dt$scheme[1],
    prod_rows = nrow(dt),
    total_n_oos = sum(dt$n_oos, na.rm = TRUE),
    current_profit_total = sum(dt$current_profit_req * dt$n_oos, na.rm = TRUE),
    opt_profit_total     = sum(dt$opt_profit_req     * dt$n_oos, na.rm = TRUE),
    profit_uplift        = sum(dt$expected_uplift, na.rm = TRUE),
    current_revenue_total = sum(dt$current_revenue_req * dt$n_oos, na.rm = TRUE),
    opt_revenue_total     = sum(dt$opt_revenue_req     * dt$n_oos, na.rm = TRUE),
    revenue_uplift        = sum(dt$revenue_uplift_req * dt$n_oos, na.rm = TRUE),
    current_wr_avg = weighted.mean(dt$current_wr, dt$n_oos, na.rm = TRUE),
    opt_wr_avg     = weighted.mean(dt$opt_wr,     dt$n_oos, na.rm = TRUE),
    current_price_avg = weighted.mean(dt$current_ssp_bid, dt$n_oos, na.rm = TRUE),
    model_price_avg   = weighted.mean(dt$model_ssp_bid,   dt$n_oos, na.rm = TRUE),
    rec_price_avg     = weighted.mean(dt$recommended_ssp_bid, dt$n_oos, na.rm = TRUE),
    pct_raise = mean(dt$direction == "raise", na.rm = TRUE),
    pct_lower = mean(dt$direction == "lower", na.rm = TRUE),
    pct_same  = mean(dt$direction == "same",  na.rm = TRUE),
    pct_profit_not_worse = mean(dt$profit_not_worse, na.rm = TRUE),
    pct_revenue_not_worse = mean(dt$revenue_not_worse, na.rm = TRUE),
    pct_both_not_worse = mean(dt$both_not_worse, na.rm = TRUE)
  )
}

summary_dt <- rbindlist(lapply(split(all_dt, by = "scheme"), summarize_scheme), use.names = TRUE)
summary_dt[, profit_uplift_pct := ifelse(current_profit_total != 0,
                                          profit_uplift / abs(current_profit_total) * 100, NA)]
summary_dt[, revenue_uplift_pct := ifelse(current_revenue_total != 0,
                                           revenue_uplift / current_revenue_total * 100, NA)]

fwrite(summary_dt, file.path(OUT_DIR, "scheme4_variants_summary.csv"))

message("=== Scheme 4 系列效果对比（OOS 20260728）===")
print(summary_dt[, .(scheme, prod_rows, total_n_oos,
                     current_profit_total, opt_profit_total, profit_uplift, profit_uplift_pct,
                     current_revenue_total, opt_revenue_total, revenue_uplift, revenue_uplift_pct,
                     current_wr_avg, opt_wr_avg,
                     current_price_avg, model_price_avg, rec_price_avg,
                     pct_raise, pct_lower,
                     pct_profit_not_worse, pct_revenue_not_worse, pct_both_not_worse)], row.names = FALSE)

message(sprintf("\n详细结果：%s", OUT_DIR))
