#!/usr/bin/env bash
# ============================================================
#  Scheme 4d — 不亏损前提下最大化收入（safety_factor=1.0）每日例行化脚本
#
#  默认：训练前 N 天（D-N ~ D-1），评估当天（D），dsp_id=616。
#  用法：
#    bash run_scheme4d_routine.sh [dsp_id] [target_date] [train_lookback_days]
#
#  示例：
#    bash run_scheme4d_routine.sh 616 20260729 7
# ============================================================

set -euo pipefail

# cron 环境下 PATH 可能不包含 Rscript，显式加入
export PATH="/usr/local/bin:$PATH"

DSP_ID="${1:-616}"
TARGET_DATE="${2:-$(date +%Y%m%d)}"
TRAIN_LOOKBACK_DAYS="${3:-5}"

# 计算训练起止日期（GNU date）
TRAIN_START=$(date -d "${TARGET_DATE} -${TRAIN_LOOKBACK_DAYS} days" +%Y%m%d)
TRAIN_END=$(date -d "${TARGET_DATE} -1 day" +%Y%m%d)

REPO_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$REPO_DIR"

OUTPUT_DIR="output_all/optimization_v6_scheme4d_dsp${DSP_ID}_sf100"
mkdir -p "$OUTPUT_DIR"

LOG_FILE="$OUTPUT_DIR/run_${TARGET_DATE}.log"

echo "=== Scheme 4d 每日例行：dsp_id=${DSP_ID}，训练 ${TRAIN_START}~${TRAIN_END}（近 ${TRAIN_LOOKBACK_DAYS} 天），评估 ${TARGET_DATE}，safety_factor=1.0 ===" | tee -a "$LOG_FILE"

Rscript opt_v6_spark_cluster_scheme4d.R yarn \
  "$OUTPUT_DIR" \
  "$TRAIN_START" "$TRAIN_END" "$TARGET_DATE" \
  0.35 0.75 "$DSP_ID" 1.0 \
  >> "$LOG_FILE" 2>&1

Rscript make_prod_table_scheme4d_sf100.R \
  "$OUTPUT_DIR/lookup_table_v6_spark_cluster.csv" \
  "$TARGET_DATE" \
  "$OUTPUT_DIR" \
  >> "$LOG_FILE" 2>&1

echo "=== Scheme 4d 例行完成 ===" | tee -a "$LOG_FILE"
echo "生产表：$OUTPUT_DIR/prod/$TARGET_DATE/lookup_table_v6_spark_cluster_prod.csv" | tee -a "$LOG_FILE"
echo "极简生产表：$OUTPUT_DIR/prod/$TARGET_DATE/lookup_table_v6_spark_cluster_prod_minimal.csv" | tee -a "$LOG_FILE"

# ── 同步到线上 serving 目录并刷新 ─────────────────────────
ADX_PRICE_DIR="/home/dolphinscheduler/adx_price"
MINIMAL_SRC="$OUTPUT_DIR/prod/$TARGET_DATE/lookup_table_v6_spark_cluster_prod_minimal.csv"
MINIMAL_DST="$ADX_PRICE_DIR/lookup_table_v6_spark_cluster_prod_minimal.csv"

if [ -f "$MINIMAL_SRC" ]; then
  echo "Syncing minimal prod table to $ADX_PRICE_DIR ..." | tee -a "$LOG_FILE"
  mkdir -p "$ADX_PRICE_DIR"
  cp "$MINIMAL_SRC" "$MINIMAL_DST"
  echo "Copied: $MINIMAL_DST" | tee -a "$LOG_FILE"

  if [ -f "$ADX_PRICE_DIR/refresh.sh" ]; then
    echo "Running $ADX_PRICE_DIR/refresh.sh ..." | tee -a "$LOG_FILE"
    bash "$ADX_PRICE_DIR/refresh.sh" >> "$LOG_FILE" 2>&1
    echo "refresh.sh completed" | tee -a "$LOG_FILE"
  else
    echo "WARNING: $ADX_PRICE_DIR/refresh.sh not found" | tee -a "$LOG_FILE"
  fi
else
  echo "ERROR: minimal prod table not found: $MINIMAL_SRC" | tee -a "$LOG_FILE"
  exit 1
fi