#!/usr/bin/env bash
# ============================================================
#  在集群节点上运行长期方案（CatBoost GBM）
#
#  用法：
#    bash run_longterm_cluster.sh [dsp_id]
#
#  默认 dsp_id=616，训练 20260713-20260715，OOS 20260716。
# ============================================================

set -euo pipefail

DSP_ID="${1:-616}"
TRAIN_START="20260802"
TRAIN_END="20260804"
OOS_DATE="20260805"
STABILITY_THRESHOLD="0.35"
BASELINE_CAP="0.75"
OBJECTIVE="revenue_dual"
PROFIT_FLOOR="0"

REPO_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$REPO_DIR"

OUTPUT_DIR="output_all/optimization_v6_longterm_revenue_v2_dsp${DSP_ID}"

echo "=== 运行长期方案（CatBoost GBM）==="
Rscript opt_v6_longterm_gbm.R yarn \
  "$OUTPUT_DIR" \
  "$TRAIN_START" "$TRAIN_END" "$OOS_DATE" \
  "$STABILITY_THRESHOLD" "$BASELINE_CAP" "$DSP_ID" \
  "$OBJECTIVE" "$PROFIT_FLOOR"

Rscript make_prod_table_longterm.R \
  "${OUTPUT_DIR}/lookup_table_v6_longterm_raw.csv" \
  "$OOS_DATE" \
  "$OUTPUT_DIR"

echo "=== 完成 ==="
echo "输出目录：${OUTPUT_DIR}/"
