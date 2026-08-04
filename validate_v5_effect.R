# ============================================================
#  V5  lookup_table 效果外推验证
#
#  目的：用 V5 没见过的日期（dt_0621 / dt_0622）验证其推荐价是否真能提升利润。
#
#  方法（反事实估计）：
#    1. 读取 V5 推荐的 lookup_table_v5.csv；
#    2. 读取测试日数据，按 segment + dsp_bid 范围匹配到推荐条目；
#    3. 基线利润：测试日实际 win * (effective_revenue - ssp_bid)；
#    4. 反事实利润：用测试日同 segment-tier 里 ssp_bid 最接近 opt_ssp 的局部样本
#       估计 win_rate_at_opt，然后 proxy_profit = wr_at_opt * (eff_rev - opt_ssp)；
#    5. 汇总 uplift = proxy_profit - baseline_profit。
#
#  注意：这是反事实估计，不是真实 A/B 实验。但在没有在线实验的情况下，
#        它是比 V5 自身 holdout 更诚实的 out-of-time 验证。
# ============================================================

library(data.table)
library(ggplot2)
library(scales)

OUTPUT_DIR <- "output_all/verification_v5_effect"

# ── 配置 ───────────────────────────────────────────────────
TRAIN_LOOKUP <- "output_all/optimization_v5/lookup_table_v5.csv"
TEST_FILES   <- c("dt_0621.csv", "dt_0622.csv")  # 默认跑两天，可通过参数覆盖

# 允许外部指定推荐表、测试文件和输出目录
args <- commandArgs(trailingOnly = TRUE)
if (length(args) >= 1) TRAIN_LOOKUP <- args[1]
if (length(args) >= 2) TEST_FILES   <- strsplit(args[2], ",")[[1]]
if (length(args) >= 3) OUTPUT_DIR   <- args[3]

dir.create(OUTPUT_DIR, showWarnings = FALSE, recursive = TRUE)

save_plot <- function(p, name, w = 11, h = 6.5) {
  path <- file.path(OUTPUT_DIR, paste0(name, ".png"))
  ggsave(path, p, width = w, height = h, dpi = 150)
  message("  Saved → ", path)
}

LOCAL_BAND   <- 0.10   # 局部样本带宽：|ssp - opt_ssp| / opt_ssp <= 10%
MIN_LOCAL_N  <- 30L    # 局部样本至少 30 条才计算 win_rate
MIN_TEST_N   <- 100L   # 测试行少于 100 的推荐条目不参与汇总
SEG          <- c("dsp_id", "os_label", "pkg_name", "hour_group", "fandian_ratio")

# ════════════════════════════════════════════════════════════
#  工具函数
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
    stop(sprintf("%s: 列数异常", path))
  }

  dt[, .(request_id, data_hour, dsp_id, pkg_name, os,
         ssp_bid, dsp_bid, fandian_ratio, label)]
}

preprocess <- function(dt, date_label) {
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
  dt[, data_date := date_label]
  dt[!is.na(ssp_bid) & ssp_bid > 0 &
     !is.na(dsp_bid) & dsp_bid > 0 &
     !is.na(fandian_ratio) &
     !is.na(effective_revenue)]
}

# ════════════════════════════════════════════════════════════
#  读取 V5 推荐表
# ════════════════════════════════════════════════════════════
message("── 读取 V5 推荐表 ────────────────────────────────")
rec <- fread(TRAIN_LOOKUP)
setDT(rec)

# 解析 dsp_bid_范围 [lo, hi]
range_mat <- regmatches(rec$dsp_bid_范围, gregexpr("[0-9]+", rec$dsp_bid_范围))
rec[, dsp_lo := as.numeric(sapply(range_mat, `[`, 1))]
rec[, dsp_hi := as.numeric(sapply(range_mat, `[`, 2))]
rec[, opt_ssp := as.numeric(最优ssp_bid)]
rec[, rec_id := .I]

message(sprintf("  推荐条目数: %d", nrow(rec)))

# ════════════════════════════════════════════════════════════
#  读取测试日数据
# ════════════════════════════════════════════════════════════
message("\n── 读取测试日数据 ────────────────────────────────")

test_list <- list()
for (f in TEST_FILES) {
  if (!file.exists(f)) {
    warning(sprintf("文件不存在，跳过: %s", f))
    next
  }
  date_label <- sub("^dt_([0-9]+)\\.csv$", "\\1", basename(f))
  dt_file <- read_one_file(f)
  dt_file <- preprocess(dt_file, date_label)
  test_list[[length(test_list) + 1]] <- dt_file
  rm(dt_file); gc(verbose = FALSE)
}

test_dt <- rbindlist(test_list, use.names = TRUE, fill = TRUE)
message(sprintf("  测试日总有效记录数: %s", comma(nrow(test_dt))))


# ════════════════════════════════════════════════════════════
#  匹配测试行到推荐条目
# ════════════════════════════════════════════════════════════
message("\n── 匹配测试行到 V5 推荐 ─────────────────────────")

setkeyv(test_dt, SEG)
setkeyv(rec, SEG)

matched_list <- list()
seg_keys <- unique(rec[, ..SEG])
message(sprintf("  将处理 %d 个 segment", nrow(seg_keys)))

for (i in seq_len(nrow(seg_keys))) {
  seg_row <- seg_keys[i]
  rec_sub <- rec[seg_row, on = SEG, nomatch = NULL]
  if (nrow(rec_sub) == 0) next

  test_sub <- test_dt[seg_row, on = SEG, nomatch = NULL]
  if (nrow(test_sub) == 0) next

  # 每个 segment 的推荐条目通常只有 5 个左右，直接循环做非等值匹配
  for (r in seq_len(nrow(rec_sub))) {
    rr <- rec_sub[r]
    hit <- test_sub[dsp_bid >= rr$dsp_lo & dsp_bid <= rr$dsp_hi]
    if (nrow(hit) == 0) next
    hit[, rec_id := rr$rec_id]
    hit[, opt_ssp := rr$opt_ssp]
    hit[, dsp_lo := rr$dsp_lo]
    hit[, dsp_hi := rr$dsp_hi]
    matched_list[[length(matched_list) + 1]] <- hit
  }

  if (i %% 200 == 0) {
    message(sprintf("    已处理 %d / %d segments", i, nrow(seg_keys)))
  }
}

matched <- rbindlist(matched_list, use.names = TRUE, fill = TRUE)
rm(test_dt, matched_list); gc(verbose = FALSE)

message(sprintf("  匹配到推荐的测试行数: %s", comma(nrow(matched))))
message(sprintf("  涉及推荐条目数: %d", uniqueN(matched$rec_id)))


# ════════════════════════════════════════════════════════════
#  计算基线利润与反事实利润
# ════════════════════════════════════════════════════════════
message("\n── 计算利润 uplift ───────────────────────────────")

matched[, baseline_profit := as.integer(win) * (effective_revenue - ssp_bid)]

results <- list()
rec_ids <- unique(matched$rec_id)

for (rid in rec_ids) {
  mm <- matched[rec_id == rid]
  if (nrow(mm) < MIN_TEST_N) next

  opt <- mm$opt_ssp[1]
  mm[, ssp_dist := abs(ssp_bid - opt)]
  mm[, rel_dist := ssp_dist / pmax(opt, 1)]

  # 局部样本：相对距离 <= LOCAL_BAND 的行
  local_rows <- mm[rel_dist <= LOCAL_BAND]
  if (nrow(local_rows) < MIN_LOCAL_N) {
    setorderv(mm, "ssp_dist")
    local_rows <- mm[1:min(MIN_LOCAL_N, .N)]
  }

  wr_at_opt <- mean(local_rows$win, na.rm = TRUE)

  # 反事实利润：假设每行在 opt 处的赢率为 wr_at_opt
  mm[, proxy_profit := wr_at_opt * (effective_revenue - opt)]
  mm[, uplift_i := proxy_profit - baseline_profit]

  results[[length(results) + 1]] <- data.table(
    rec_id         = rid,
    dsp_id         = mm$dsp_id[1],
    os_label       = mm$os_label[1],
    pkg_name       = mm$pkg_name[1],
    hour_group     = mm$hour_group[1],
    fandian_ratio  = mm$fandian_ratio[1],
    dsp_lo         = mm$dsp_lo[1],
    dsp_hi         = mm$dsp_hi[1],
    opt_ssp        = opt,
    local_n        = nrow(local_rows),
    local_wr       = wr_at_opt,
    test_n         = nrow(mm),
    baseline_total = sum(mm$baseline_profit),
    proxy_total    = sum(mm$proxy_profit),
    uplift_total   = sum(mm$uplift_i),
    uplift_per_req = mean(mm$uplift_i),
    se_uplift      = sd(mm$uplift_i) / sqrt(nrow(mm)),
    z_val          = ifelse(sd(mm$uplift_i) > 0,
                            mean(mm$uplift_i) / (sd(mm$uplift_i) / sqrt(nrow(mm))),
                            0)
  )
}

result_dt <- rbindlist(results, use.names = TRUE)
result_dt <- result_dt[test_n >= MIN_TEST_N & !is.na(uplift_per_req)]
setorder(result_dt, -uplift_total)

message(sprintf("  有效验证条目数: %d", nrow(result_dt)))

v5_reported_total <- sum(as.numeric(gsub(",", "", rec$holdout提升_总量)), na.rm = TRUE)
oos_uplift_total  <- sum(result_dt$uplift_total)
message(sprintf("  V5 报告总利润增量: %s", comma(v5_reported_total)))
message(sprintf("  Out-of-time 估算总利润增量: %s", comma(oos_uplift_total)))
message(sprintf("  Out-of-time 每请求平均 uplift: %.4f", mean(result_dt$uplift_per_req)))

fwrite(result_dt, file.path(OUTPUT_DIR, "v5_out_of_time_validation.csv"))


# ════════════════════════════════════════════════════════════
#  可视化
# ════════════════════════════════════════════════════════════
message("\n── 生成验证图 ────────────────────────────────────")

# 1. V5 报告 uplift vs out-of-time uplift 对比（按推荐条目）
rec_cmp <- rec[, .(rec_id, holdout提升_总量, 可靠性等级)]
rec_cmp <- rec_cmp[result_dt, on = .(rec_id), nomatch = 0]
rec_cmp[, v5_reported := as.numeric(gsub(",", "", holdout提升_总量))]

p_cmp <- ggplot(rec_cmp, aes(x = v5_reported, y = uplift_total)) +
  geom_point(alpha = 0.5, colour = "#4285f4") +
  geom_abline(slope = 1, intercept = 0, linetype = "dashed", colour = "#ea4335") +
  scale_x_continuous(labels = comma) +
  scale_y_continuous(labels = comma) +
  labs(title = "V5 holdout 报告 uplift vs out-of-time 反事实 uplift",
       subtitle = "红线为 y=x；点在对角线上方表示真实效果比报告更好，下方则更差",
       x = "V5 holdout 报告总 uplift", y = "Out-of-time 总 uplift") +
  theme_minimal(base_size = 12)
save_plot(p_cmp, "01_reported_vs_actual_uplift", w = 10, h = 7)

# 2. uplift 分布
p_dist <- ggplot(result_dt, aes(x = uplift_per_req)) +
  geom_histogram(bins = 60, fill = "#4285f4", alpha = 0.7, colour = "white") +
  geom_vline(xintercept = 0, linetype = "dashed", colour = "#ea4335") +
  labs(title = "Out-of-time uplift / 请求 分布",
       subtitle = "负值越多，说明 V5 推荐在实际中越差",
       x = "uplift / request", y = "推荐条目数") +
  theme_minimal(base_size = 12)
save_plot(p_dist, "02_uplift_per_request_distribution", w = 10, h = 6)

# 3. 可靠性 vs out-of-time 效果
rel_summary <- rec_cmp[, .(
  n = .N,
  avg_v5_uplift = mean(v5_reported),
  avg_oos_uplift = mean(uplift_total),
  avg_oos_per_req = mean(uplift_per_req),
  pct_positive = mean(uplift_total > 0)
), by = "可靠性等级"]
print(rel_summary)
fwrite(rel_summary, file.path(OUTPUT_DIR, "v5_reliability_vs_effect.csv"))

p_rel <- ggplot(rec_cmp, aes(x = .data[["可靠性等级"]],
                             y = uplift_per_req,
                             fill = .data[["可靠性等级"]])) +
  geom_boxplot(alpha = 0.8) +
  geom_hline(yintercept = 0, linetype = "dashed", colour = "#333333") +
  scale_fill_manual(values = c("可靠" = "#34a853", "谨慎" = "#fbbc04", "不可信" = "#ea4335")) +
  labs(title = "V5 可靠性等级 vs Out-of-time uplift/请求",
       subtitle = "若'可靠'条目 uplift 也大量为负，说明 V5 holdout 评估过于乐观",
       x = "V5 可靠性等级", y = "out-of-time uplift / request") +
  theme_minimal(base_size = 12) +
  theme(legend.position = "none")
save_plot(p_rel, "03_reliability_vs_effect", w = 10, h = 6)

# 4. Top 20 最差 / 最好的推荐
worst20 <- result_dt[order(uplift_per_req)][1:min(20, .N)]
best20  <- result_dt[order(-uplift_per_req)][1:min(20, .N)]
fwrite(worst20, file.path(OUTPUT_DIR, "v5_worst20_recommendations.csv"))
fwrite(best20,  file.path(OUTPUT_DIR, "v5_best20_recommendations.csv"))


# ════════════════════════════════════════════════════════════
#  终端总结
# ════════════════════════════════════════════════════════════
message("\n── V5 效果外推验证总结 ──────────────────────────")
message(sprintf("  参与验证的推荐条目: %d", nrow(result_dt)))
message(sprintf("  其中 uplift > 0 的条目: %d (%.1f%%)",
                sum(result_dt$uplift_total > 0),
                100 * mean(result_dt$uplift_total > 0)))
message(sprintf("  Out-of-time 总利润增量估算: %s", comma(round(oos_uplift_total))))
message(sprintf("  V5 自身报告总利润增量:     %s", comma(round(v5_reported_total))))
message(sprintf("  平均每条推荐 out-of-time uplift/请求: %.4f", mean(result_dt$uplift_per_req)))

if (oos_uplift_total < v5_reported_total * 0.5) {
  message("\n⚠️  Out-of-time 效果明显低于 V5 holdout 报告，建议谨慎放量。")
} else if (oos_uplift_total > 0) {
  message("\n✅ Out-of-time 效果为正，但仍建议小流量 A/B 验证。")
} else {
  message("\n❌ Out-of-time 效果为负，不建议直接放量 V5 推荐。")
}

message("\n详细结果 → ", OUTPUT_DIR)
