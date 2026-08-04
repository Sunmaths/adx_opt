# ============================================================
#  V6 核心假设验证脚本（内存优化版）
#
#  目的：在上线更复杂的定价模型前，先验证数据是否支持核心假设。
#  输入：多天的 dt_*.csv（与 dt_0620.csv 格式一致）。
#  输出：output_all/verification_report/ 下的 CSV 汇总表 + PNG 诊断图。
#
#  内存策略：逐个文件读取、处理、聚合，任何时候内存里只保留一个
#  文件（约 10GB）的原始数据，避免 30GB 一次性 rbind 导致内存爆炸。
#
#  验证的 6 个核心假设：
#    1. 历史 ssp_bid 覆盖了足够宽的区间。
#    2. ssp_bid 上涨时赢价率单调下降。
#    3. 期望利润曲线存在内部最大值（不在边界）。
#    4. effective_revenue 是合理的定价锚点。
#    5. 不同 segment 的最优价存在真实异质性。
#    6. 跨天需求曲线 / 最优价相对稳定。
# ============================================================

library(data.table)
library(ggplot2)
library(scales)
library(gridExtra)

OUTPUT_DIR <- "output_all/verification_report"
dir.create(OUTPUT_DIR, showWarnings = FALSE, recursive = TRUE)

# ── 配置 ───────────────────────────────────────────────────
FILE_PATTERN  <- "dt_*.csv"      # 默认匹配当前目录下所有 dt_YYYYMMDD.csv
MIN_SEG_N     <- 1000L          # segment 最小总样本数
MIN_BUCKET_N  <- 50L            # 每个 ssp_bid 桶最小样本数
N_EFF_BUCKETS <- 5L             # effective_revenue 条件分桶数
N_SSP_BUCKETS <- 10L            # ssp_bid 桶数（用于经验需求曲线）
MIN_DAYS_OPT  <- 2L             # 计算跨天稳定性至少需要的天数
BATCH_SIZE    <- 100L           # 每个文件内分段处理 batch size

SEG <- c("dsp_id", "os_label", "pkg_name", "hour_group")

save_plot <- function(p, name, w = 11, h = 6.5) {
  path <- file.path(OUTPUT_DIR, paste0(name, ".png"))
  ggsave(path, p, width = w, height = h, dpi = 150)
  message("  Saved → ", path)
}

# ════════════════════════════════════════════════════════════
#  单文件读取（健壮化，同 V5）
# ════════════════════════════════════════════════════════════

read_one_file <- function(path) {
  message("  Reading ", basename(path), " ...")
  raw_dt <- fread(path, sep = "|", header = FALSE, showProgress = FALSE)

  expected_cols <- c("request_id", "data_hour", "dsp_id", "adsolt_id",
                     "adsolt_type", "app_id", "ssp_bid", "dsp_bid",
                     "pkg_name", "os", "city_id", "brand", "bidfloor_ratio",
                     "fandian_ratio", "ssp_final_price", "dsp_final_price",
                     "if_ssp_cost", "if_dsp_cost", "dsp_bid_price", "label")

  if (ncol(raw_dt) == length(expected_cols) + 1L) {
    first_col <- raw_dt[[1]]
    if (is.numeric(first_col) || is.integer(first_col)) {
      dt <- raw_dt[, -1]
      setnames(dt, expected_cols)
    } else {
      stop(sprintf("%s: 首列非数字索引", path))
    }
  } else if (ncol(raw_dt) == length(expected_cols)) {
    dt <- raw_dt
    setnames(dt, expected_cols)
  } else {
    stop(sprintf("%s: 列数异常，期望 %d 或 %d，实际 %d",
                 path, length(expected_cols), length(expected_cols) + 1L, ncol(raw_dt)))
  }

  # 只保留验证需要的列，降低内存
  dt <- dt[, .(request_id, data_hour, dsp_id, pkg_name, os,
              ssp_bid, dsp_bid, fandian_ratio, label)]

  # 从文件名提取日期
  date_str <- sub("^dt_([0-9]+)\\.csv$", "\\1", basename(path))
  dt[, data_date := date_str]
  dt
}


# ════════════════════════════════════════════════════════════
#  单文件预处理
# ════════════════════════════════════════════════════════════

preprocess_file <- function(dt) {
  dt[, win := (label == 1L)]
  dt[, effective_revenue := dsp_bid * (1 - fandian_ratio)]
  dt[, os_label := fcase(
    os == 1L, "Android",
    os == 2L, "iOS",
    default  = "Other"
  )]
  dt[, hour_group := fcase(
    data_hour %between% c(0,  6),  "夜间(0-6)",
    data_hour %between% c(7,  12), "上午(7-12)",
    data_hour %between% c(13, 18), "下午(13-18)",
    default                        = "晚间(19-23)"
  )]
  dt[!is.na(ssp_bid) & ssp_bid > 0 &
     !is.na(dsp_bid) & dsp_bid > 0 &
     !is.na(fandian_ratio) &
     !is.na(effective_revenue)]
}


# ════════════════════════════════════════════════════════════
#  单文件 coverage 统计
# ════════════════════════════════════════════════════════════

compute_coverage <- function(dt) {
  dt[, .(
    n_total        = .N,
    ssp_min        = min(ssp_bid),
    ssp_p05        = quantile(ssp_bid, 0.05),
    ssp_p25        = quantile(ssp_bid, 0.25),
    ssp_p50        = quantile(ssp_bid, 0.50),
    ssp_p75        = quantile(ssp_bid, 0.75),
    ssp_p95        = quantile(ssp_bid, 0.95),
    ssp_max        = max(ssp_bid),
    ssp_unique     = uniqueN(ssp_bid),
    eff_min        = min(effective_revenue),
    eff_p50        = quantile(effective_revenue, 0.50),
    eff_max        = max(effective_revenue),
    cur_ssp_median = as.numeric(median(ssp_bid)),
    win_rate       = mean(win)
  ), by = SEG][n_total >= MIN_SEG_N]
}


# ════════════════════════════════════════════════════════════
#  内存高效等频分桶 + cell 聚合（分批处理）
# ════════════════════════════════════════════════════════════

ntile_cut <- function(x, n) {
  if (length(x) == 0) return(integer(0))
  brks <- unique(quantile(x, probs = seq(0, 1, 1 / n), na.rm = TRUE))
  if (length(brks) < 2) return(NA_integer_)
  as.integer(cut(x, breaks = brks, include.lowest = TRUE, labels = FALSE))
}

compute_cells <- function(dt) {
  setkeyv(dt, SEG)
  seg_list <- unique(dt[, ..SEG])
  cells_list <- list()
  n_seg <- nrow(seg_list)

  for (b in seq(1L, n_seg, by = BATCH_SIZE)) {
    b_end <- min(b + BATCH_SIZE - 1L, n_seg)
    batch_segs <- seg_list[b:b_end]

    d_batch <- dt[batch_segs, on = SEG, nomatch = NULL]
    if (nrow(d_batch) == 0) next

    d_batch[, eff_bin := ntile_cut(effective_revenue, N_EFF_BUCKETS), by = SEG]
    d_batch <- d_batch[!is.na(eff_bin)]
    d_batch[, ssp_bin := ntile_cut(ssp_bid, N_SSP_BUCKETS), by = c(SEG, "eff_bin")]
    d_batch <- d_batch[!is.na(ssp_bin)]

    cells_batch <- d_batch[, .(
      n        = .N,
      wins     = sum(win),
      ssp_mid  = as.numeric(median(ssp_bid)),
      eff_mid  = as.numeric(median(effective_revenue)),
      win_rate = mean(win)
    ), by = c(SEG, "eff_bin", "ssp_bin")]

    cells_list[[length(cells_list) + 1L]] <- cells_batch
    rm(d_batch, cells_batch)
    gc(verbose = FALSE)
  }

  rbindlist(cells_list, use.names = TRUE)[n >= MIN_BUCKET_N]
}


# ════════════════════════════════════════════════════════════
#  单文件 demand curve 分析
# ════════════════════════════════════════════════════════════

analyze_one_curve <- function(cc) {
  if (nrow(cc) < 5) return(NULL)
  cc <- cc[order(ssp_mid)]

  iso <- isoreg(cc$ssp_mid, cc$win_rate)
  iso_wr <- iso$yf

  eff_rev <- mean(cc$eff_mid, na.rm = TRUE)
  profit <- iso_wr * (eff_rev - cc$ssp_mid)
  i_max <- which.max(profit)

  spearman <- suppressWarnings(cor(cc$ssp_mid, cc$win_rate, method = "spearman", use = "complete.obs"))

  data.table(
    dsp_id     = cc$dsp_id[1],
    os_label   = cc$os_label[1],
    pkg_name   = cc$pkg_name[1],
    hour_group = cc$hour_group[1],
    eff_bin    = cc$eff_bin[1],
    n_cell     = nrow(cc),
    n_obs      = sum(cc$n),
    eff_mid    = eff_rev,
    ssp_min    = min(cc$ssp_mid),
    ssp_max    = max(cc$ssp_mid),
    cur_ssp    = as.numeric(sum(cc$ssp_mid * cc$n) / sum(cc$n)),
    opt_ssp    = cc$ssp_mid[i_max],
    opt_wr     = iso_wr[i_max],
    opt_profit = profit[i_max],
    spearman   = ifelse(is.na(spearman), 0, spearman),
    monotone   = spearman <= 0.05
  )
}

analyze_curves <- function(cells) {
  if (nrow(cells) == 0) return(NULL)
  setorderv(cells, c(SEG, "eff_bin", "ssp_mid"))
  seg_eff_list <- split(cells, by = c(SEG, "eff_bin"))
  rbindlist(lapply(seg_eff_list, analyze_one_curve))
}

# 简单 coverage_level 判定（单文件级别）
coverage_level_approx <- function(cov) {
  cov[, ssp_range := ssp_max - ssp_min]
  cov[, eff_range := eff_max - eff_min]
  cov[, ssp_range_ratio := ssp_range / pmax(eff_range, 1)]
  cov[, (ssp_unique >= 20 & ssp_range_ratio >= 0.10) |
        (ssp_unique >= 10 & ssp_range_ratio >= 0.05)]
}


# ════════════════════════════════════════════════════════════
#  主流程：逐个文件处理，聚合结果
# ════════════════════════════════════════════════════════════

files <- sort(Sys.glob(FILE_PATTERN))
if (length(files) == 0) {
  stop("未找到匹配 ", FILE_PATTERN, " 的数据文件。")
}
message(sprintf("发现 %d 个数据文件: %s", length(files), paste(basename(files), collapse = ", ")))

coverage_list <- list()
curve_list    <- list()
daily_list    <- list()

for (i in seq_along(files)) {
  path <- files[i]
  message(sprintf("\n═══ 处理第 %d / %d 个文件: %s ═══", i, length(files), basename(path)))

  dt_file <- read_one_file(path)
  dt_file <- preprocess_file(dt_file)

  message(sprintf("  本文件有效记录数: %s", comma(nrow(dt_file))))

  # 1) coverage
  cov_file <- compute_coverage(dt_file)
  cov_file[, data_date := sub("^dt_([0-9]+)\\.csv$", "\\1", basename(path))]
  coverage_list[[i]] <- cov_file

  # 2) daily stats（轻量）
  daily_file <- dt_file[, .(
    n_daily        = .N,
    cur_ssp_median = as.numeric(median(ssp_bid)),
    win_rate       = mean(win),
    eff_median     = as.numeric(median(effective_revenue))
  ), by = c(SEG, "data_date")]
  daily_list[[i]] <- daily_file

  # 3) cells + curves（只分析覆盖充分的 segment，减少计算）
  big_segs <- cov_file[coverage_level_approx(cov_file)]
  if (nrow(big_segs) > 0) {
    dt_big <- dt_file[big_segs[, ..SEG], on = SEG, nomatch = NULL]
    if (nrow(dt_big) > 0) {
      cells_file <- compute_cells(dt_big)
      curve_file <- analyze_curves(cells_file)
      if (!is.null(curve_file) && nrow(curve_file) > 0) {
        curve_file[, data_date := sub("^dt_([0-9]+)\\.csv$", "\\1", basename(path))]
        curve_list[[i]] <- curve_file
      }
      rm(cells_file)
    }
    rm(dt_big)
  }

  rm(dt_file, cov_file, daily_file, big_segs)
  gc(verbose = FALSE)
}


# ════════════════════════════════════════════════════════════
#  合并跨天结果
# ════════════════════════════════════════════════════════════
message("\n── 合并跨天结果 ──────────────────────────────────")

coverage_all <- rbindlist(coverage_list, use.names = TRUE)
# 对每个 segment，用样本量最大的那一天作为 coverage 代表
coverage <- coverage_all[coverage_all[, .I[which.max(n_total)], by = SEG]$V1]
coverage[, ssp_range := ssp_max - ssp_min]
coverage[, eff_range := eff_max - eff_min]
coverage[, ssp_range_ratio := ssp_range / pmax(eff_range, 1)]
coverage[, coverage_level := "覆盖不足"]
coverage[ssp_unique >= 10 & ssp_range_ratio >= 0.05, coverage_level := "覆盖一般"]
coverage[ssp_unique >= 20 & ssp_range_ratio >= 0.10, coverage_level := "覆盖充分"]

level_summary <- coverage[, .(n_seg = .N, total_n = sum(n_total)), by = coverage_level]
message("  覆盖分级：")
print(level_summary)
fwrite(coverage, file.path(OUTPUT_DIR, "01_segment_coverage.csv"))

# 合并 curve_results
curve_all <- rbindlist(curve_list, use.names = TRUE, fill = TRUE)
if (nrow(curve_all) > 0) {
  curve_all[, interior := (opt_ssp > ssp_min + 0.01 * (ssp_max - ssp_min)) &
                         (opt_ssp < ssp_max - 0.01 * (ssp_max - ssp_min))]
  fwrite(curve_all, file.path(OUTPUT_DIR, "03_curve_analysis.csv"))
}

# 合并 daily stats
daily_all <- rbindlist(daily_list, use.names = TRUE)


# ════════════════════════════════════════════════════════════
#  Step 1: Segment 覆盖度评估（图）
# ════════════════════════════════════════════════════════════
message("\n── Step 1: Segment 覆盖度评估 ────────────────────")

p_cov <- ggplot(coverage, aes(x = ssp_range_ratio, fill = coverage_level)) +
  geom_histogram(bins = 50, alpha = 0.8, colour = "white") +
  scale_x_continuous(labels = percent_format(accuracy = 1)) +
  scale_fill_manual(values = c("覆盖充分" = "#34a853",
                               "覆盖一般" = "#fbbc04",
                               "覆盖不足" = "#ea4335")) +
  labs(title = "Segment 级 ssp_bid 覆盖宽度分布",
       subtitle = "ssp_range / effective_revenue_range；越宽越适合建模",
       x = "覆盖宽度比例", y = "Segment 数", fill = "覆盖等级") +
  theme_minimal(base_size = 12) +
  theme(legend.position = "bottom")
save_plot(p_cov, "01_coverage_distribution")


# ════════════════════════════════════════════════════════════
#  Step 2/3: 单调性与利润曲线分析
# ════════════════════════════════════════════════════════════
message("\n── Step 2/3: 单调性与利润曲线分析 ────────────────")

if (nrow(curve_all) > 0) {
  n_valid_mono <- sum(!is.na(curve_all$monotone))
  message(sprintf("  分析曲线数: %d", nrow(curve_all)))
  message(sprintf("  有效单调性曲线数: %d", n_valid_mono))
  message(sprintf("  单调下降曲线比例: %.1f%% (严格阈值 spearman <= 0.05)",
                  mean(curve_all$monotone, na.rm = TRUE) * 100))
  message(sprintf("  内部最优曲线比例: %.1f%%",
                  mean(curve_all$interior, na.rm = TRUE) * 100))

  p_mono <- ggplot(curve_all, aes(x = spearman)) +
    geom_histogram(bins = 40, fill = "#4285f4", alpha = 0.7, colour = "white") +
    geom_vline(xintercept = 0, linetype = "dashed", colour = "#ea4335") +
    labs(title = "Spearman 相关系数分布：ssp_bid vs win_rate",
         subtitle = "负值表示涨价赢率下降（符合预期）；正值过多说明有混杂",
         x = "Spearman ρ", y = "曲线数") +
    theme_minimal(base_size = 12)
  save_plot(p_mono, "03_monotonicity_distribution")

  p_opt_pos <- ggplot(curve_all, aes(x = (opt_ssp - ssp_min) / pmax(ssp_max - ssp_min, 1))) +
    geom_histogram(bins = 40, fill = "#4285f4", alpha = 0.7, colour = "white") +
    scale_x_continuous(labels = percent_format(accuracy = 1)) +
    labs(title = "最优 ssp_bid 在历史区间内的相对位置",
         subtitle = "接近 0 或 1 表示最优价落在边界，数据覆盖可能不足",
         x = "相对位置 (0=左边界, 1=右边界)", y = "曲线数") +
    theme_minimal(base_size = 12)
  save_plot(p_opt_pos, "04_optimal_position_distribution")

  p_opt_vs_cur <- ggplot(curve_all, aes(x = cur_ssp, y = opt_ssp, colour = interior)) +
    geom_point(alpha = 0.5) +
    geom_abline(slope = 1, intercept = 0, linetype = "dashed", colour = "grey60") +
    scale_x_continuous(labels = comma) +
    scale_y_continuous(labels = comma) +
    scale_colour_manual(values = c("TRUE" = "#34a853", "FALSE" = "#ea4335")) +
    labs(title = "当前 ssp_bid vs 数据支持范围内的最优 ssp_bid",
         subtitle = "绿色 = 内部最优；红色 = 边界最优",
         x = "当前 ssp_bid", y = "最优 ssp_bid", colour = "内部最优") +
    theme_minimal(base_size = 12) +
    theme(legend.position = "bottom")
  save_plot(p_opt_vs_cur, "05_optimal_vs_current")
}


# ════════════════════════════════════════════════════════════
#  Step 4: Segment 异质性
# ════════════════════════════════════════════════════════════
message("\n── Step 4: Segment 异质性 ────────────────────────")

if (nrow(curve_all) > 0) {
  # 每个 segment 跨 eff_bin 看最优价分布
  seg_opt <- curve_all[interior == TRUE, .(
    opt_ssp_median = median(opt_ssp, na.rm = TRUE),
    opt_ssp_iqr    = IQR(opt_ssp, na.rm = TRUE),
    n_eff_bucket   = .N
  ), by = SEG]
  seg_opt[, cv_across_eff := opt_ssp_iqr / pmax(opt_ssp_median, 1)]

  message(sprintf("  内部最优 segment 数: %d", nrow(seg_opt)))
  message(sprintf("  中位数跨 eff_bucket 变异系数: %.2f%%",
                  median(seg_opt$cv_across_eff, na.rm = TRUE) * 100))

  fwrite(seg_opt, file.path(OUTPUT_DIR, "04_segment_heterogeneity.csv"))

  p_hetero <- ggplot(seg_opt, aes(x = opt_ssp_median, y = cv_across_eff)) +
    geom_point(alpha = 0.5, colour = "#4285f4") +
    scale_x_continuous(labels = comma) +
    scale_y_continuous(labels = percent_format(accuracy = 1)) +
    labs(title = "Segment 最优价 vs 跨 effective_revenue 桶变异",
         subtitle = "每个点是一个 segment；y 轴高说明不同 eff_bucket 需要不同定价",
         x = "Segment 最优价中位数", y = "跨桶变异系数") +
    theme_minimal(base_size = 12)
  save_plot(p_hetero, "06_segment_heterogeneity")
}


# ════════════════════════════════════════════════════════════
#  Step 5: 跨天稳定性
# ════════════════════════════════════════════════════════════
message("\n── Step 5: 跨天稳定性 ────────────────────────────")

if (nrow(curve_all) > 0 && uniqueN(curve_all$data_date) >= MIN_DAYS_OPT) {
  # 每个 segment × day 的最优价稳定性
  stability_opt <- curve_all[interior == TRUE, .(
    n_days = .N,
    opt_cv = sd(opt_ssp) / pmax(mean(opt_ssp), 1)
  ), by = SEG][n_days >= MIN_DAYS_OPT]

  if (nrow(stability_opt) > 0) {
    message(sprintf("  可评估跨天最优价稳定性的 segment 数: %d", nrow(stability_opt)))
    message(sprintf("  最优价跨天变异系数中位数: %.2f%%",
                    median(stability_opt$opt_cv, na.rm = TRUE) * 100))

    fwrite(stability_opt, file.path(OUTPUT_DIR, "05_cross_day_stability.csv"))

    p_stab <- ggplot(stability_opt, aes(x = opt_cv)) +
      geom_histogram(bins = 40, fill = "#4285f4", alpha = 0.7, colour = "white") +
      scale_x_continuous(labels = percent_format(accuracy = 1)) +
      labs(title = "Segment 最优价跨天变异系数分布",
           subtitle = "越低越稳定，适合天/小时粒度离线优化；过高则需要在线学习",
           x = "跨天 CV(最优价)", y = "Segment 数") +
      theme_minimal(base_size = 12)
    save_plot(p_stab, "07_cross_day_stability")
  }

  # daily median ssp / win rate 稳定性
  stability_daily <- daily_all[, .(
    n_days = .N,
    ssp_cv = sd(cur_ssp_median) / pmax(mean(cur_ssp_median), 1),
    wr_cv  = sd(win_rate) / pmax(mean(win_rate), 1)
  ), by = SEG][n_days >= MIN_DAYS_OPT]

  if (nrow(stability_daily) > 0) {
    message(sprintf("  median ssp_bid 跨天变异系数中位数: %.2f%%",
                    median(stability_daily$ssp_cv, na.rm = TRUE) * 100))
    message(sprintf("  win_rate 跨天变异系数中位数: %.2f%%",
                    median(stability_daily$wr_cv, na.rm = TRUE) * 100))
  }
}


# ════════════════════════════════════════════════════════════
#  Step 6: 汇总结论与建议
# ════════════════════════════════════════════════════════════
message("\n── Step 6: 验证结论汇总 ──────────────────────────")

conclusion <- data.table(
  指标 = c(
    "有效 segment 总数",
    "覆盖充分 segment 数",
    "覆盖一般 segment 数",
    "覆盖不足 segment 数",
    "条件需求曲线数",
    "单调下降曲线比例",
    "内部最优曲线比例",
    "可评估跨天稳定性 segment 数"
  ),
  数值 = c(
    nrow(coverage),
    sum(coverage$coverage_level == "覆盖充分"),
    sum(coverage$coverage_level == "覆盖一般"),
    sum(coverage$coverage_level == "覆盖不足"),
    ifelse(nrow(curve_all) > 0, nrow(curve_all), 0),
    ifelse(nrow(curve_all) > 0, sprintf("%.1f%%", mean(curve_all$monotone, na.rm = TRUE) * 100), "N/A"),
    ifelse(nrow(curve_all) > 0, sprintf("%.1f%%", mean(curve_all$interior, na.rm = TRUE) * 100), "N/A"),
    ifelse(exists("stability_opt") && nrow(stability_opt) > 0, nrow(stability_opt), 0)
  )
)

print(conclusion)
fwrite(conclusion, file.path(OUTPUT_DIR, "00_conclusion_summary.csv"))

message("\n✅ 核心假设验证完毕 → ", OUTPUT_DIR)
message("\n建议阅读顺序：")
message("  1. 00_conclusion_summary.csv")
message("  2. 01_segment_coverage.csv")
message("  3. 03_curve_analysis.csv")
message("  4. 05_cross_day_stability.csv")
message("\n关键判断：")
message("  - 若'单调下降曲线比例' < 70%，说明存在严重混杂，不宜直接建模。")
message("  - 若'内部最优曲线比例' < 30%，说明历史 ssp_bid 覆盖不足，需要先探测。")
message("  - 若'最优价跨天变异系数中位数' > 30%，说明天粒度模型可能不够稳定。")
