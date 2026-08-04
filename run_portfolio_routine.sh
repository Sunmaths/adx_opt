#!/usr/bin/env bash
# ============================================================
#  组合优化 Portfolio 叠加层 — 每日例行化脚本
#
#  逻辑：
#    1. 读取当日 Scheme 3 生产表作为基准价；
#    2. 读取训练好的 Portfolio price_ratio_to_current；
#    3. 按 (SEG, dsp_bid 区间重叠) 映射 ratio，生成新的生产表；
#    4. 同步到线上 serving 目录并刷新。
#
#  用法：
#    bash run_portfolio_routine.sh [dsp_id] [target_date] [portfolio_dir] [max_raise_ratio]
#
#  示例：
#    bash run_portfolio_routine.sh 616 20260801 output_all/online_effect/portfolio_bid_bid_extrap3_eval_dsp616 0.03
# ============================================================

set -euo pipefail

export PATH="/usr/local/bin:$PATH"

DSP_ID="${1:-616}"
TARGET_DATE="${2:-$(date +%Y%m%d)}"
PORTFOLIO_DIR="${3:-output_all/online_effect/portfolio_bid_bid_extrap3_eval_dsp616}"
MAX_RAISE_RATIO="${4:-0.03}"

REPO_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$REPO_DIR"

OUTPUT_DIR="output_all/optimization_v6_portfolio_dsp${DSP_ID}"
mkdir -p "$OUTPUT_DIR"

LOG_FILE="$OUTPUT_DIR/run_${TARGET_DATE}.log"

# Scheme 3 当日生产表作为基准
BASELINE_PATH="output_all/optimization_v6_scheme3_dsp${DSP_ID}/prod/${TARGET_DATE}/lookup_table_v6_spark_cluster_prod_minimal.csv"

if [ ! -f "$BASELINE_PATH" ]; then
  echo "ERROR: Scheme 3 基准表不存在: $BASELINE_PATH" | tee -a "$LOG_FILE"
  echo "请先跑完 run_scheme3_routine.sh，或指定其他基准表。" | tee -a "$LOG_FILE"
  exit 1
fi

echo "=== Portfolio 叠加层例行：dsp_id=${DSP_ID}，日期=${TARGET_DATE}，max_raise_ratio=${MAX_RAISE_RATIO} ===" | tee -a "$LOG_FILE"
echo "基准表：$BASELINE_PATH" | tee -a "$LOG_FILE"
echo "Portfolio：$PORTFOLIO_DIR" | tee -a "$LOG_FILE"

Rscript make_prod_table_portfolio.R \
  "$PORTFOLIO_DIR" \
  "$BASELINE_PATH" \
  "$TARGET_DATE" \
  "$DSP_ID" \
  "$MAX_RAISE_RATIO" \
  0.5 \
  0 \
  >> "$LOG_FILE" 2>&1

PROD_DIR="$OUTPUT_DIR/prod/$TARGET_DATE"
MINIMAL_SRC="$PROD_DIR/lookup_table_v6_spark_cluster_prod_minimal.csv"

echo "=== Portfolio 生产表生成完成 ===" | tee -a "$LOG_FILE"
echo "极简生产表：$MINIMAL_SRC" | tee -a "$LOG_FILE"

# ── 同步到线上 serving 目录并刷新 ─────────────────────────
ADX_PRICE_DIR="/home/dolphinscheduler/adx_price"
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
