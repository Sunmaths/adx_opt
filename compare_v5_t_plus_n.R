library(data.table)
library(ggplot2)

clean_num <- function(x) as.numeric(gsub(",", "", x))

# ── t+0 holdout（训练日内部分出的 holdout）
rec20 <- fread("output_all/optimization_v5/lookup_table_v5.csv")
rec21 <- fread("output_all/optimization_v5_0621/lookup_table_v5.csv")
rec_v6 <- fread("output_all/optimization_v6/lookup_table_v6.csv")

holdout20 <- rec20[, .(uplift_total = clean_num(holdout提升_总量))]
holdout21 <- rec21[, .(uplift_total = clean_num(holdout提升_总量))]
holdout_v6 <- rec_v6[, .(uplift_total = clean_num(holdout提升_总量))]

# ── out-of-time 验证
oos20 <- fread("output_all/verification_v5_effect/v5_out_of_time_validation.csv")
oos21 <- fread("output_all/verification_v5_effect_0621/v5_out_of_time_validation.csv")
oos_v6 <- fread("output_all/verification_v6_best/v5_out_of_time_validation.csv")
oos_v6_spark <- fread("output_all/verification_v6_spark/v5_out_of_time_validation.csv")

summ <- function(dt) {
  data.table(
    n_valid            = nrow(dt),
    n_positive         = sum(dt$uplift_total > 0),
    pct_positive       = round(100 * mean(dt$uplift_total > 0), 1),
    total_uplift       = round(sum(dt$uplift_total)),
    avg_uplift_per_req = round(mean(dt$uplift_per_req), 4)
  )
}

rows <- list(
  data.table(
    scenario   = "t+0_holdout_20",
    train_date = "0620",
    test_date  = "0620_holdout",
    reported_holdout_uplift = sum(holdout20$uplift_total),
    summ(holdout20)
  ),
  data.table(
    scenario   = "t+0_holdout_21",
    train_date = "0621",
    test_date  = "0621_holdout",
    reported_holdout_uplift = sum(holdout21$uplift_total),
    summ(holdout21)
  ),
  data.table(
    scenario   = "t+1_train21_test22",
    train_date = "0621",
    test_date  = "0622",
    reported_holdout_uplift = sum(holdout21$uplift_total),
    summ(oos21)
  ),
  data.table(
    scenario   = "t+2_train20_test22",
    train_date = "0620",
    test_date  = "0622",
    reported_holdout_uplift = sum(holdout20$uplift_total),
    summ(oos20)
  ),
  data.table(
    scenario   = "v6_post_stabilized",
    train_date = "0621+0620_stability",
    test_date  = "0622",
    reported_holdout_uplift = sum(holdout21$uplift_total),
    summ(oos_v6)
  ),
  data.table(
    scenario   = "v6_spark",
    train_date = "0621+0620_spark",
    test_date  = "0622",
    reported_holdout_uplift = sum(holdout21$uplift_total),
    summ(oos_v6_spark)
  )
)

comp <- rbindlist(rows, fill = TRUE)
comp[, avg_uplift_per_req := round(avg_uplift_per_req, 4)]

OUT_DIR <- "output_all/verification_v5_effect"
dir.create(OUT_DIR, showWarnings = FALSE, recursive = TRUE)
fwrite(comp, file.path(OUT_DIR, "comparison_t0_t1_t2.csv"))
print(comp)

# ── 对比图（报告 vs out-of-time）
comp_long <- melt(
  comp[, .(scenario, reported_holdout_uplift, total_uplift)],
  id.vars = "scenario"
)
comp_long[, scenario := factor(scenario,
  levels = c("t+0_holdout_20", "t+2_train20_test22",
             "t+0_holdout_21", "t+1_train21_test22",
             "v6_post_stabilized", "v6_spark"))]

p <- ggplot(comp_long, aes(x = scenario, y = value, fill = variable)) +
  geom_col(position = "dodge", width = 0.7) +
  scale_y_continuous(labels = scales::comma) +
  scale_fill_manual(
    values = c("reported_holdout_uplift" = "#4285f4", "total_uplift" = "#34a853"),
    labels = c("holdout 报告 uplift", "out-of-time / holdout 反事实 uplift")
  ) +
  labs(
    title = "V5 vs V6：不同训练日 vs 22 号验证效果对比",
    subtitle = "V6 post-stabilized 在 0621 基础上用 0620 做稳定性收缩，OOS 超过 V5 t+1",
    x = NULL, y = "利润增量", fill = NULL
  ) +
  theme_minimal(base_size = 12) +
  theme(axis.text.x = element_text(angle = 20, hjust = 1))

ggsave(file.path(OUT_DIR, "comparison_t0_t1_t2.png"),
       p, width = 10, height = 6, dpi = 150)

cat("OK\n")
