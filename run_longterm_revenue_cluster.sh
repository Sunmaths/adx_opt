#!/usr/bin/env bash
# ============================================================
#  在集群节点上运行长期方案（CatBoost GBM，revenue + profit floor）
#
#  用法：
#    bash run_longterm_revenue_cluster.sh [dsp_id] [target_date]
#
#  默认 dsp_id=616，训练 D-3 ~ D-1，OOS D。
# ============================================================

set -euo pipefail

DSP_ID="${1:-616}"
TARGET_DATE="${2:-$(date +%Y%m%d)}"

# 训练窗口：D-3 ~ D-1
TRAIN_D1=$(date -d "${TARGET_DATE} -3 days" +%Y%m%d)
TRAIN_D2=$(date -d "${TARGET_DATE} -2 days" +%Y%m%d)
TRAIN_D3=$(date -d "${TARGET_DATE} -1 day"  +%Y%m%d)

STABILITY_THRESHOLD="0.35"
BASELINE_CAP="0.75"
OBJECTIVE="revenue_dual"
PROFIT_FLOOR="0"

REPO_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$REPO_DIR"

OUTPUT_DIR="output_all/optimization_v6_longterm_revenue_dsp${DSP_ID}"

echo "=== 运行长期 revenue 方案（CatBoost GBM）==="
echo "  dsp_id:        ${DSP_ID}"
echo "  target_date:   ${TARGET_DATE}"
echo "  train_dates:   ${TRAIN_D1} ${TRAIN_D2} ${TRAIN_D3}"
echo "  objective:     ${OBJECTIVE}"
echo "  profit_floor:  ${PROFIT_FLOOR}"

Rscript opt_v6_longterm_gbm.R yarn \
  "${OUTPUT_DIR}" \
  "${TRAIN_D1}" "${TRAIN_D3}" "${TARGET_DATE}" \
  "${STABILITY_THRESHOLD}" "${BASELINE_CAP}" "${DSP_ID}" \
  "${OBJECTIVE}" "${PROFIT_FLOOR}"

Rscript make_prod_table_longterm.R \
  "${OUTPUT_DIR}/lookup_table_v6_longterm_raw.csv" \
  "${TARGET_DATE}" \
  "${OUTPUT_DIR}"

echo "=== 完成 ==="
echo "输出目录：${OUTPUT_DIR}/"
