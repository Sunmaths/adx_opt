#!/usr/bin/env bash
# ============================================================
#  Portfolio v2c 每日例行化脚本
#
#  默认训练前 3 天（D-3 ~ D-1），评估/投产当天（D）。
#  用跨 dsp 响应曲线优化 dsp_id=616（可配置），默认利润约束 = -450。
#
#  用法：
#    bash run_portfolio_v2c_routine.sh [dsp_id] [target_date] [profit_floor] [safety_buffer] [n_grid]
#
#  示例：
#    bash run_portfolio_v2c_routine.sh 616 20260806 -450 0 41
#
#  注意：本脚本需要在能连接 YARN/Hive 的集群节点上执行（如 dolphinscheduler@8.152.158.95）。
# ============================================================

set -euo pipefail

export PATH="/usr/local/bin:$PATH"

DSP_ID="${1:-616}"
TARGET_DATE="${2:-$(date +%Y%m%d)}"
PROFIT_FLOOR="${3:--450}"
SAFETY_BUFFER="${4:-0}"
N_GRID="${5:-41}"

# 训练窗口：D-3 ~ D-1
TRAIN_D1=$(date -d "${TARGET_DATE} -3 days" +%Y%m%d)
TRAIN_D2=$(date -d "${TARGET_DATE} -2 days" +%Y%m%d)
TRAIN_D3=$(date -d "${TARGET_DATE} -1 day"  +%Y%m%d)
TRAIN_DATES="${TRAIN_D1},${TRAIN_D2},${TRAIN_D3}"
ALL_DATES="${TRAIN_DATES},${TARGET_DATE}"

REPO_DIR="/home/dolphinscheduler/adx_opt_scheme"
SEG_KEYS_LOCAL="output_all/online_effect/segment_tradeoff_train_20260728_20260731_test_20260801_dsp616/segment_tradeoff_train.csv"
SEG_KEYS_REMOTE="${REPO_DIR}/segment_keys_master_dsp${DSP_ID}.csv"

LOG_FILE="${REPO_DIR}/run_portfolio_v2c_${TARGET_DATE}.log"

BASELINE_PROD="/home/dolphinscheduler/adx_price/lookup_table_v6_spark_cluster_prod_minimal.csv"

RESP_DIR="${REPO_DIR}/output_all/online_effect/response_points_cross_dsp_${TRAIN_D1}_${TRAIN_D2}_${TRAIN_D3}_dsp${DSP_ID}"
SEG_DIR="${REPO_DIR}/output_all/online_effect/segment_cross_dsp_${ALL_DATES}_dsp${DSP_ID}"
TEST_PATH="${SEG_DIR}/segment_level_dsp${DSP_ID}_${TARGET_DATE}.csv"
PORTFOLIO_DIR="${REPO_DIR}/output_all/online_effect/portfolio_v2c_bid_bid_floor${PROFIT_FLOOR}_sb${SAFETY_BUFFER}_g${N_GRID}_dsp${DSP_ID}"

echo "=== Portfolio v2c 每日例行 ===" | tee -a "$LOG_FILE"
echo "  dsp_id:        ${DSP_ID}" | tee -a "$LOG_FILE"
echo "  target_date:   ${TARGET_DATE}" | tee -a "$LOG_FILE"
echo "  train_dates:   ${TRAIN_DATES}" | tee -a "$LOG_FILE"
echo "  profit_floor:  ${PROFIT_FLOOR}" | tee -a "$LOG_FILE"
echo "  safety_buffer: ${SAFETY_BUFFER}" | tee -a "$LOG_FILE"
echo "  n_grid:        ${N_GRID}" | tee -a "$LOG_FILE"

# ── 同步脚本与 segment key 到集群 ─────────────────────────────
echo "Syncing scripts and segment keys to cluster ..." | tee -a "$LOG_FILE"
scp -q query_cross_dsp_segment_effect.R \
      build_response_points_cross_dsp.R \
      optimize_portfolio_v2c.R \
      make_prod_table_portfolio_v2c.R \
      deploy_portfolio_v2c.sh \
      "${SEG_KEYS_LOCAL}" \
      "dolphinscheduler@8.152.158.95:${REPO_DIR}/" | tee -a "$LOG_FILE"

# 把 segment key 改名为 master
ssh dolphinscheduler@8.152.158.95 "cp ${REPO_DIR}/$(basename ${SEG_KEYS_LOCAL}) ${SEG_KEYS_REMOTE}" | tee -a "$LOG_FILE"

# ── 1. 跨 dsp 查询 ───────────────────────────────────────────
echo "Step 1: querying cross-dsp segment stats for ${ALL_DATES} ..." | tee -a "$LOG_FILE"
ssh dolphinscheduler@8.152.158.95 \
  "cd ${REPO_DIR} && Rscript query_cross_dsp_segment_effect.R ${ALL_DATES} segment_keys_master_dsp${DSP_ID}.csv ${DSP_ID}" \
  >> "$LOG_FILE" 2>&1

# ── 2. 构建响应点表 ──────────────────────────────────────────
echo "Step 2: building response points from ${TRAIN_DATES} ..." | tee -a "$LOG_FILE"
ssh dolphinscheduler@8.152.158.95 \
  "cd ${REPO_DIR} && Rscript build_response_points_cross_dsp.R ${DSP_ID} ${TRAIN_DATES}" \
  >> "$LOG_FILE" 2>&1

# ── 3. 组合优化 ──────────────────────────────────────────────
echo "Step 3: running portfolio v2c optimizer ..." | tee -a "$LOG_FILE"
ssh dolphinscheduler@8.152.158.95 \
  "cd ${REPO_DIR} && Rscript optimize_portfolio_v2c.R ${RESP_DIR} ${TEST_PATH} ${PROFIT_FLOOR} ${SAFETY_BUFFER} ${N_GRID}" \
  >> "$LOG_FILE" 2>&1

# ── 4. 生成生产表 ────────────────────────────────────────────
echo "Step 4: making production table ..." | tee -a "$LOG_FILE"
ssh dolphinscheduler@8.152.158.95 \
  "cd ${REPO_DIR} && Rscript make_prod_table_portfolio_v2c.R ${PORTFOLIO_DIR} ${BASELINE_PROD} ${TARGET_DATE} ${DSP_ID}" \
  >> "$LOG_FILE" 2>&1

# ── 5. 部署上线 ──────────────────────────────────────────────
echo "Step 5: deploying ..." | tee -a "$LOG_FILE"
ssh dolphinscheduler@8.152.158.95 \
  "cd ${REPO_DIR} && bash deploy_portfolio_v2c.sh ${DSP_ID} ${TARGET_DATE}" \
  >> "$LOG_FILE" 2>&1

echo "=== Portfolio v2c 例行完成 ===" | tee -a "$LOG_FILE"
echo "生产表：${REPO_DIR}/output_all/optimization_v6_portfolio_v2c_dsp${DSP_ID}/prod/${TARGET_DATE}/lookup_table_v6_spark_cluster_prod_minimal.csv" | tee -a "$LOG_FILE"
