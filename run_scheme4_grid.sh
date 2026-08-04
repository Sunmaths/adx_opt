#!/usr/bin/env bash
# ============================================================
#  Scheme 4 revenue_weight grid search（收入优先保本方向）
#
#  训练 20260725-20260727，OOS 20260728，dsp_id=616
#  revenue_weight: 0.1 / 0.3 / 0.7 / 0.9
# ============================================================

set -euo pipefail

export PATH="/usr/local/bin:$PATH"

DSP_ID="616"
TRAIN_START="20260725"
TRAIN_END="20260727"
OOS_DATE="20260728"
STABILITY="0.35"
BASELINE_CAP="0.75"
PROFIT_SAFETY_FACTOR="0.95"

REPO_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$REPO_DIR"

BASE_DIR="output_all/optimization_v6_scheme4_dsp${DSP_ID}"
mkdir -p "$BASE_DIR"

SUMMARY_FILE="$BASE_DIR/revenue_weight_grid_summary.csv"
echo "revenue_weight,oos_uplift,positive_ratio,prod_rows,total_expected_uplift" > "$SUMMARY_FILE"

for RW in 0.1 0.3 0.7 0.9; do
  OUT_DIR="$BASE_DIR/revenue_weight_${RW}"
  mkdir -p "$OUT_DIR"
  LOG_FILE="$OUT_DIR/run_${OOS_DATE}.log"

  echo "=== Scheme 4 revenue_weight=${RW} ===" | tee -a "$LOG_FILE"

  Rscript opt_v6_spark_cluster_scheme4.R yarn \
    "$OUT_DIR" \
    "$TRAIN_START" "$TRAIN_END" "$OOS_DATE" \
    "$STABILITY" "$BASELINE_CAP" "$DSP_ID" "$RW" "$PROFIT_SAFETY_FACTOR" \
    >> "$LOG_FILE" 2>&1

  Rscript make_prod_table_scheme4.R \
    "$OUT_DIR/lookup_table_v6_spark_cluster.csv" \
    "$OOS_DATE" \
    "$OUT_DIR" \
    >> "$LOG_FILE" 2>&1

  OOS_UPLIFT=$(grep -oE 'OOS 总 uplift: [0-9,]+' "$LOG_FILE" | tail -1 | sed 's/[^0-9]//g' || echo "NA")
  POS_RATIO=$(grep -oE '正 uplift 条目比例: [0-9.]+%' "$LOG_FILE" | tail -1 | sed 's/[^0-9.]//g' || echo "NA")
  PROD_ROWS=$(grep -oE 'Production rows after filtering: [0-9]+' "$LOG_FILE" | tail -1 | grep -oE '[0-9]+' || echo "NA")
  TOT_EXP=$(grep -oE 'Total expected uplift: [0-9]+' "$LOG_FILE" | tail -1 | grep -oE '[0-9]+' || echo "NA")

  echo "${RW},${OOS_UPLIFT},${POS_RATIO},${PROD_ROWS},${TOT_EXP}" >> "$SUMMARY_FILE"
  echo "revenue_weight=${RW} done: oos=${OOS_UPLIFT}, prod_rows=${PROD_ROWS}" | tee -a "$LOG_FILE"
done

echo "=== Scheme 4 revenue-weight grid search completed ==="
echo "Summary: $SUMMARY_FILE"
cat "$SUMMARY_FILE"
