#!/usr/bin/env bash
# ============================================================
#  多 dsp 合并部署：把目标 dsp 的生产表合并进当前线上表并刷新
#
#  关键：只替换目标 dsp 的行，其他 dsp（如 616 的 v2f 例行）的行原样保留，
#  各 dsp 的每日例行互不覆盖。
#
#  用法：
#    bash deploy_bid_shading_merged.sh [dsp_ids] [prod_date]
#    示例：bash deploy_bid_shading_merged.sh "767,439" 20260830
# ============================================================

set -euo pipefail

# cron 环境 PATH 最小，需显式导出 Rscript 路径
export PATH="/usr/local/bin:/opt/R/4.2.3/lib/R/bin:$PATH"

DSP_IDS="${1:-767,439}"
PROD_DATE="${2:-$(date +%Y%m%d)}"

REPO_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$REPO_DIR"

ADX_PRICE_DIR="/home/dolphinscheduler/adx_price"
LIVE="${ADX_PRICE_DIR}/lookup_table_v6_spark_cluster_prod_minimal.csv"
OUT_BASE="output_all/optimization_v6_bid_shading"
MERGED="/tmp/lookup_merged_${PROD_DATE}.csv"

echo "=== 合并部署 dsp [${DSP_IDS}] 生产表 ==="

# 1. 合并（线上表 - 目标 dsp 旧行 + 新行）
Rscript merge_prod_tables.R "$LIVE" "$PROD_DATE" "$DSP_IDS" "$OUT_BASE" "$MERGED"

# 2. serving 契约校验：8 列、dsp_id 首列
HEADER=$(head -1 "$MERGED")
if [ "$HEADER" != "dsp_id,os_label,pkg_name,hour_group,fandian_ratio,dsp_lo,dsp_hi,recommended_ssp_bid" ]; then
  echo "ERROR: 合并表表头不符合 8 列 serving 契约: $HEADER"
  exit 1
fi

# 3. 备份 → 覆盖 → 刷新
TS=$(date +%Y%m%d_%H%M%S)
BAK="${LIVE}.bak.merged.${TS}"
cp "$LIVE" "$BAK"
echo "✅ 已备份当前线上表: $BAK"
cp "$MERGED" "$LIVE"
echo "✅ 合并表已覆盖线上文件"
bash "${ADX_PRICE_DIR}/refresh.sh"
echo "✅ refresh.sh 完成"

echo "=== 部署完成 ==="
echo "回滚命令：bash rollback_bid_shading.sh $BAK"
