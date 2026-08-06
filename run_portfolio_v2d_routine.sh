#!/usr/bin/env bash
# ============================================================
#  Portfolio v2d 每日例行化脚本
#
#  默认训练前 3 天（D-3 ~ D-1），评估/投产当天（D）。
#  用跨 dsp 响应曲线 + dsp=616 control 校准优化 dsp_id=616（可配置）。
#  Segment key 取自当天 Scheme3 baseline，保证生产表 key 与 serving 一致。
#  利润 floor = 训练期 dsp=616 control 总利润 + safety_buffer。
#
#  用法：
#    bash run_portfolio_v2d_routine.sh [dsp_id] [target_date] [safety_buffer] [n_grid]
#
#  示例：
#    bash run_portfolio_v2d_routine.sh 616 20260806 100 101
#
#  注意：本脚本需要在能连接 YARN/Hive 的集群节点上执行。
# ============================================================

set -euo pipefail

export PATH="/usr/local/bin:$PATH"

DSP_ID="${1:-616}"
TARGET_DATE="${2:-$(date +%Y%m%d)}"
SAFETY_BUFFER="${3:-100}"
N_GRID="${4:-101}"

# 训练窗口：D-3 ~ D-1
TRAIN_D1=$(date -d "${TARGET_DATE} -3 days" +%Y%m%d)
TRAIN_D2=$(date -d "${TARGET_DATE} -2 days" +%Y%m%d)
TRAIN_D3=$(date -d "${TARGET_DATE} -1 day"  +%Y%m%d)
TRAIN_DATES="${TRAIN_D1},${TRAIN_D2},${TRAIN_D3}"
ALL_DATES="${TRAIN_DATES},${TARGET_DATE}"

REPO_DIR="/home/dolphinscheduler/adx_opt_scheme"

# Scheme3 baseline：优先取当天，否则取前一天
BASELINE_DIR="${REPO_DIR}/output_all/optimization_v6_scheme3_dsp${DSP_ID}/prod/${TARGET_DATE}"
BASELINE_PATH="${BASELINE_DIR}/lookup_table_v6_spark_cluster_prod_minimal.csv"
if [ ! -f "${BASELINE_PATH}" ]; then
  BASELINE_DIR="${REPO_DIR}/output_all/optimization_v6_scheme3_dsp${DSP_ID}/prod/$(date -d "${TARGET_DATE} -1 day" +%Y%m%d)"
  BASELINE_PATH="${BASELINE_DIR}/lookup_table_v6_spark_cluster_prod_minimal.csv"
fi
if [ ! -f "${BASELINE_PATH}" ]; then
  echo "ERROR: 找不到 Scheme3 baseline 生产表（${TARGET_DATE} 或前一天）"
  exit 1
fi

SEG_KEYS_REMOTE="${REPO_DIR}/segment_keys_master_dsp${DSP_ID}_${TARGET_DATE}.csv"

LOG_FILE="${REPO_DIR}/run_portfolio_v2d_${TARGET_DATE}.log"

QUERY_DIR="${REPO_DIR}/output_all/online_effect/segment_cross_dsp_${TRAIN_D1}_${TRAIN_D2}_${TRAIN_D3}_${TARGET_DATE}_dsp${DSP_ID}"
RESP_DIR="${REPO_DIR}/output_all/online_effect/response_points_cross_dsp_${TRAIN_D1}_${TRAIN_D2}_${TRAIN_D3}_dsp${DSP_ID}"
TEST_PATH="${QUERY_DIR}/segment_level_dsp${DSP_ID}_${TARGET_DATE}.csv"
PORTFOLIO_DIR="${REPO_DIR}/output_all/online_effect/portfolio_v2d_final_final_sb${SAFETY_BUFFER}_g${N_GRID}_dsp${DSP_ID}"

echo "=== Portfolio v2d 每日例行 ===" | tee -a "$LOG_FILE"
echo "  dsp_id:        ${DSP_ID}" | tee -a "$LOG_FILE"
echo "  target_date:   ${TARGET_DATE}" | tee -a "$LOG_FILE"
echo "  train_dates:   ${TRAIN_DATES}" | tee -a "$LOG_FILE"
echo "  safety_buffer: ${SAFETY_BUFFER}" | tee -a "$LOG_FILE"
echo "  n_grid:        ${N_GRID}" | tee -a "$LOG_FILE"
echo "  baseline:      ${BASELINE_PATH}" | tee -a "$LOG_FILE"

# ── 同步脚本到集群 ────────────────────────────────────────────
echo "Syncing scripts to cluster ..." | tee -a "$LOG_FILE"
scp -q query_cross_dsp_segment_effect.R \
      build_response_points_cross_dsp.R \
      optimize_portfolio_v2d.R \
      make_prod_table_portfolio_v2d.R \
      deploy_portfolio_v2d.sh \
      "dolphinscheduler@8.152.158.95:${REPO_DIR}/" | tee -a "$LOG_FILE"

# ── 从 Scheme3 baseline 生成 segment key master ───────────────
echo "Building segment keys from Scheme3 baseline ..." | tee -a "$LOG_FILE"
ssh dolphinscheduler@8.152.158.95 "
  cd ${REPO_DIR} && Rscript -e \"
library(data.table)
seg_cols_with_dsp <- c('dsp_id','os_label','pkg_name','hour_group','fandian_ratio','dsp_lo','dsp_hi')
base <- fread('${BASELINE_PATH}', encoding='UTF-8')
for (col in c('fandian_ratio','dsp_lo','dsp_hi')) base[[col]] <- as.numeric(base[[col]])
keys <- unique(base[, seg_cols_with_dsp, with = FALSE])
fwrite(keys, '${SEG_KEYS_REMOTE}')
message(sprintf('Segment keys from baseline: %d rows', nrow(keys)))
\"
" | tee -a "$LOG_FILE"

# ── 1. 跨 dsp 查询 ───────────────────────────────────────────
echo "Step 1: querying cross-dsp segment stats for ${ALL_DATES} ..." | tee -a "$LOG_FILE"
ssh dolphinscheduler@8.152.158.95 \
  "cd ${REPO_DIR} && Rscript query_cross_dsp_segment_effect.R ${ALL_DATES} $(basename ${SEG_KEYS_REMOTE}) ${DSP_ID}" \
  >> "$LOG_FILE" 2>&1

# ── 2. 构建响应点表 ──────────────────────────────────────────
echo "Step 2: building response points from ${TRAIN_DATES} ..." | tee -a "$LOG_FILE"
# build 使用训练日期，但 segment 文件在包含测试日的查询目录里
ssh dolphinscheduler@8.152.158.95 \
  "cd ${REPO_DIR} && Rscript build_response_points_cross_dsp.R ${DSP_ID} ${TRAIN_DATES} ${QUERY_DIR}" \
  >> "$LOG_FILE" 2>&1

# ── 3. 组合优化 ──────────────────────────────────────────────
echo "Step 3: running portfolio v2d optimizer ..." | tee -a "$LOG_FILE"
ssh dolphinscheduler@8.152.158.95 \
  "cd ${REPO_DIR} && Rscript optimize_portfolio_v2d.R ${RESP_DIR} ${TEST_PATH} ${SAFETY_BUFFER} ${N_GRID}" \
  >> "$LOG_FILE" 2>&1

# ── 4. OOS 部署门禁 ──────────────────────────────────────────
echo "Step 4: checking OOS gates ..." | tee -a "$LOG_FILE"
GATE_RESULT=$(ssh dolphinscheduler@8.152.158.95 "cd ${REPO_DIR} && Rscript -e '
library(data.table)
ts <- fread(\"${PORTFOLIO_DIR}/portfolio_test_summary.csv\", encoding=\"UTF-8\")
if (nrow(ts) == 0 || all(is.na(ts\$revenue_change_vs_control))) {
  cat(\"NO_OOS_DATA\n\")
  quit(status=0)
}
ctl_rev <- ts[scenario == \"OOS control（实际）\", total_revenue]
ctl_prof <- ts[scenario == \"OOS control（实际）\", total_profit]
rec_rev <- ts[scenario == \"v2d 推荐价（模型预测）\", total_revenue]
rec_prof <- ts[scenario == \"v2d 推荐价（模型预测）\", total_profit]
if (length(rec_rev) == 0 || length(rec_prof) == 0 || is.na(rec_rev) || is.na(rec_prof)) {
  cat(\"NO_OOS_DATA\n\")
  quit(status=0)
}
rev_ratio <- ifelse(ctl_rev > 0, rec_rev / ctl_rev, NA)
prof_ratio <- ifelse(ctl_prof != 0, rec_prof / ctl_prof, ifelse(rec_prof >= 0, 1, 0))
cat(sprintf(\"REV_RATIO=%.6f PROF_RATIO=%.6f\n\", rev_ratio, prof_ratio))
if (!is.na(rev_ratio) && rev_ratio >= 0.95 && !is.na(prof_ratio) && prof_ratio >= 0.98) {
  cat(\"PASS\n\")
} else {
  cat(\"FAIL\n\")
}
'")

echo "  gate result: ${GATE_RESULT}" | tee -a "$LOG_FILE"
if echo "${GATE_RESULT}" | grep -q "FAIL"; then
  echo "❌ OOS 部署门禁未通过，停止部署。请检查 ${PORTFOLIO_DIR}/portfolio_test_summary.csv" | tee -a "$LOG_FILE"
  exit 1
fi
if echo "${GATE_RESULT}" | grep -q "NO_OOS_DATA"; then
  echo "⚠️  OOS 数据缺失，停止部署。" | tee -a "$LOG_FILE"
  exit 1
fi

# ── 5. 生成生产表 ────────────────────────────────────────────
echo "Step 5: making production table ..." | tee -a "$LOG_FILE"
ssh dolphinscheduler@8.152.158.95 \
  "cd ${REPO_DIR} && Rscript make_prod_table_portfolio_v2d.R ${PORTFOLIO_DIR} ${TARGET_DATE} ${DSP_ID} ${BASELINE_PATH}" \
  >> "$LOG_FILE" 2>&1

# ── 6. 部署上线 ──────────────────────────────────────────────
echo "Step 6: deploying ..." | tee -a "$LOG_FILE"
ssh dolphinscheduler@8.152.158.95 \
  "cd ${REPO_DIR} && bash deploy_portfolio_v2d.sh ${DSP_ID} ${TARGET_DATE}" \
  >> "$LOG_FILE" 2>&1

echo "=== Portfolio v2d 例行完成 ===" | tee -a "$LOG_FILE"
echo "生产表：${REPO_DIR}/output_all/optimization_v6_portfolio_v2d_dsp${DSP_ID}/prod/${TARGET_DATE}/lookup_table_v6_spark_cluster_prod_minimal.csv" | tee -a "$LOG_FILE"
