#!/usr/bin/env bash
# ============================================================
#  OOS 实测口径的 λ 前沿扫描（目标：利润不跌约束下收入最大化）
#
#  对给定 dsp，用已训练模型（SKIP_TRAIN）按 λ 网格生成定价表，
#  逐个用 OOS 实测口径评估，输出前沿表 lambda_frontier.csv。
#
#  用法：
#    bash run_bid_shading_lambda_grid.sh [dsp_id] [prod_date] [lambda_grid]
#
#  示例：
#    bash run_bid_shading_lambda_grid.sh 767 20260830 "0.05 0.1 0.25 0.5 1 2 5 10 20"
# ============================================================

set -euo pipefail

DSP_ID="${1:-767}"
PROD_DATE="${2:-20260830}"
LAMBDA_GRID="${3:-0.05 0.1 0.25 0.5 1 2 5 10 20}"

REPO_DIR="$(cd "$(dirname "$0")" && pwd)"
OUT_DIR="${REPO_DIR}/output_all/optimization_v6_bid_shading_dsp${DSP_ID}"
GRID_DIR="${OUT_DIR}/lambda_grid"
OOS_DATE=$(date -d "${PROD_DATE} -1 day" +%Y%m%d)
TRAIN_END=$(date -d "${PROD_DATE} -2 days" +%Y%m%d)
TRAIN_START=$(date -d "${PROD_DATE} -5 days" +%Y%m%d)

cd "$REPO_DIR"
mkdir -p "$GRID_DIR"
FRONTIER="${GRID_DIR}/lambda_frontier.csv"
: > "$FRONTIER"
echo "lambda,current_profit,rec_profit,current_revenue,rec_revenue,profit_change_pct,revenue_change_pct" > "$FRONTIER"

for L in $LAMBDA_GRID; do
  echo "=== lambda = $L ==="
  # 用最新的 OOS coverage 文件做 scale 校正（与例行一致）
  LATEST_OOS_COV=$(ls -t "${OUT_DIR}"/coverage_oos_*.csv 2>/dev/null | head -1 || true)
  export BS_OOS_COVERAGE_PATH="$LATEST_OOS_COV"
  SKIP_TRAIN=1 SKIP_OOS=1 LOAD_MODEL_PATH="$OUT_DIR" BS_FIXED_LAMBDA="$L" \
    Rscript opt_v6_bid_shading.R yarn "$OUT_DIR" "$TRAIN_START" "$TRAIN_END" "$OOS_DATE" "$PROD_DATE" "$DSP_ID" revenue_dual 1.0 0.95 \
    > "${GRID_DIR}/pricing_lambda_${L}.log" 2>&1

  mkdir -p "${GRID_DIR}/lambda_${L}"
  cp "${OUT_DIR}/lookup_table_v6_bid_shading_raw.csv" "${GRID_DIR}/lambda_${L}/raw.csv"

  set +e
  Rscript evaluate_bid_shading_oos.R \
    "${OUT_DIR}/lookup_table_v6_bid_shading_raw.csv" \
    "${OUT_DIR}/coverage_oos_${OOS_DATE}.csv" \
    "${OUT_DIR}/key_coverage_report.csv" \
    "" "$OUT_DIR" "$PROD_DATE" > "${GRID_DIR}/lambda_${L}/eval.log" 2>&1
  set -e

  cp "${OUT_DIR}/gate/${PROD_DATE}/oos_evaluation_summary.csv" "${GRID_DIR}/lambda_${L}/summary.csv" 2>/dev/null || true

  Rscript -e "
  suppressMessages(library(data.table))
  s <- fread('${GRID_DIR}/lambda_${L}/summary.csv')
  cat(sprintf('%s,%.2f,%.2f,%.2f,%.2f,%.2f,%.2f\n', '$L',
      s\$current_profit, s\$rec_profit, s\$current_revenue, s\$rec_revenue,
      s\$profit_uplift_pct, s\$revenue_uplift_pct))" >> "$FRONTIER"
done

echo "=== λ 前沿（OOS 实测口径）==="
column -t -s, "$FRONTIER"

Rscript -e "
suppressMessages(library(data.table))
f <- fread('${FRONTIER}')
ok <- f[rec_profit >= current_profit]
if (nrow(ok) > 0) {
  best <- ok[which.max(rec_revenue)]
  cat(sprintf('推荐 lambda = %s（利润不跌约束下收入最大）\n', best\$lambda))
} else {
  cat('无 lambda 满足利润不跌约束\n')
}
"
