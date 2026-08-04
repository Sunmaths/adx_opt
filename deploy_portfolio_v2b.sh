#!/usr/bin/env bash
# ============================================================
#  Portfolio v2b 生产表部署脚本
#
#  把 make_prod_table_portfolio_v2b.R 生成的生产表同步到线上 serving 目录，
#  并执行 refresh.sh 刷新缓存。
#
#  用法：
#    bash deploy_portfolio_v2b.sh [dsp_id] [prod_date]
# ============================================================

set -euo pipefail

DSP_ID="${1:-616}"
PROD_DATE="${2:-20260804}"

REPO_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$REPO_DIR"

LOCAL_MINIMAL="output_all/optimization_v6_portfolio_v2b_dsp${DSP_ID}/prod/${PROD_DATE}/lookup_table_v6_spark_cluster_prod_minimal.csv"
REMOTE="dolphinscheduler@8.152.158.95"
REMOTE_ADX_PRICE_DIR="/home/dolphinscheduler/adx_price"
REMOTE_MINIMAL="${REMOTE_ADX_PRICE_DIR}/lookup_table_v6_spark_cluster_prod_minimal.csv"

if [ ! -f "$LOCAL_MINIMAL" ]; then
  echo "ERROR: local minimal prod table not found: $LOCAL_MINIMAL"
  exit 1
fi

echo "=== Deploying Portfolio v2b prod table ==="
echo "  dsp_id:    $DSP_ID"
echo "  prod_date: $PROD_DATE"
echo "  local:     $LOCAL_MINIMAL"
echo "  remote:    ${REMOTE}:${REMOTE_MINIMAL}"

# 同步生产表到线上目录
scp "$LOCAL_MINIMAL" "${REMOTE}:${REMOTE_MINIMAL}"
echo "✅ Synced minimal prod table"

# 执行 refresh.sh
ssh "${REMOTE}" "bash ${REMOTE_ADX_PRICE_DIR}/refresh.sh"
echo "✅ refresh.sh completed"

echo "=== Deployment finished ==="
