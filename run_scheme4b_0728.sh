#!/usr/bin/env bash
# ============================================================
#  Scheme 4b — 收入改进且利润不恶化版
#
#  训练 20260725-20260727，OOS 20260728，dsp_id=616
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

OUT_DIR="output_all/optimization_v6_scheme4b_dsp${DSP_ID}"
mkdir -p "$OUT_DIR"
LOG_FILE="$OUT_DIR/run_${OOS_DATE}.log"

echo "=== Scheme 4b train=${TRAIN_START}-${TRAIN_END} OOS=${OOS_DATE} ===" | tee -a "$LOG_FILE"

Rscript opt_v6_spark_cluster_scheme4b.R yarn \
  "$OUT_DIR" \
  "$TRAIN_START" "$TRAIN_END" "$OOS_DATE" \
  "$STABILITY" "$BASELINE_CAP" "$DSP_ID" "$PROFIT_SAFETY_FACTOR" \
  >> "$LOG_FILE" 2>&1

Rscript make_prod_table_scheme4b.R \
  "$OUT_DIR/lookup_table_v6_spark_cluster.csv" \
  "$OOS_DATE" \
  "$OUT_DIR" \
  >> "$LOG_FILE" 2>&1

echo "=== Scheme 4b completed ===" | tee -a "$LOG_FILE"
