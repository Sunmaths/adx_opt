#!/usr/bin/env bash
# ============================================================
#  Scheme 1 短期方案 — 每日例行化脚本
#
#  默认：训练前 3 天（D-3 ~ D-1），评估当天（D），dsp_id=616。
#  用法：
#    bash run_scheme1_routine.sh [dsp_id] [target_date]
#
#  示例：
#    bash run_scheme1_routine.sh 616 20260718
# ============================================================

set -euo pipefail

# cron 环境下 PATH 可能不包含 Rscript，显式加入
export PATH="/usr/local/bin:$PATH"

DSP_ID="${1:-616}"
TARGET_DATE="${2:-$(date +%Y%m%d)}"

# 计算训练起止日期（GNU date）
TRAIN_START=$(date -d "${TARGET_DATE} -3 days" +%Y%m%d)
TRAIN_END=$(date -d "${TARGET_DATE} -1 day" +%Y%m%d)

REPO_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$REPO_DIR"

OUTPUT_DIR="output_all/optimization_v6_scheme1_dsp${DSP_ID}"
mkdir -p "$OUTPUT_DIR"

LOG_FILE="$OUTPUT_DIR/run_${TARGET_DATE}.log"

echo "=== Scheme 1 每日例行：dsp_id=${DSP_ID}，训练 ${TRAIN_START}~${TRAIN_END}，评估 ${TARGET_DATE} ===" | tee -a "$LOG_FILE"

Rscript opt_v6_spark_cluster_scheme1.R yarn \
  "$OUTPUT_DIR" \
  "$TRAIN_START" "$TRAIN_END" "$TARGET_DATE" \
  0.35 0.75 "$DSP_ID" \
  >> "$LOG_FILE" 2>&1

Rscript make_prod_table_scheme1.R \
  "$OUTPUT_DIR/lookup_table_v6_spark_cluster.csv" \
  "$TARGET_DATE" \
  "$OUTPUT_DIR" \
  >> "$LOG_FILE" 2>&1

echo "=== Scheme 1 例行完成 ===" | tee -a "$LOG_FILE"
echo "生产表：$OUTPUT_DIR/prod/$TARGET_DATE/lookup_table_v6_spark_cluster_prod.csv" | tee -a "$LOG_FILE"
echo "极简生产表：$OUTPUT_DIR/prod/$TARGET_DATE/lookup_table_v6_spark_cluster_prod_minimal.csv" | tee -a "$LOG_FILE"

# TODO: 在这里接入线上 serving 的同步/上传命令
# 示例：
# scp "$OUTPUT_DIR/prod/$TARGET_DATE/lookup_table_v6_spark_cluster_prod_minimal.csv" \
#     serving@online-host:/data/lookup_table/v6_scheme1/${TARGET_DATE}/
