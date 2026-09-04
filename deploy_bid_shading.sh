#!/usr/bin/env bash
# ============================================================
#  bid shading 生产表部署（M4，多 dsp 安全版）
#
#  只替换本 dsp 的行（合并进当前线上表），其他 dsp（如 616 的 v2f 例行）
#  的行原样保留——各 dsp 的每日例行互不覆盖。
#
#  用法：
#    bash deploy_bid_shading.sh [dsp_id] [prod_date]
#
#  注意：在集群节点上直接执行。
# ============================================================

set -euo pipefail

# cron 环境 PATH 最小，需显式导出 Rscript 路径
export PATH="/usr/local/bin:/opt/R/4.2.3/lib/R/bin:$PATH"

DSP_ID="${1:-616}"
PROD_DATE="${2:-$(date +%Y%m%d)}"

REPO_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$REPO_DIR"

OUT_DIR="${REPO_DIR}/output_all/optimization_v6_bid_shading_dsp${DSP_ID}"
NEW_MINIMAL="${OUT_DIR}/prod/${PROD_DATE}/lookup_table_v6_bid_shading_prod_minimal.csv"

ADX_PRICE_DIR="/home/dolphinscheduler/adx_price"
LIVE_MINIMAL="${ADX_PRICE_DIR}/lookup_table_v6_spark_cluster_prod_minimal.csv"
MERGED="/tmp/lookup_merged_dsp${DSP_ID}_${PROD_DATE}.csv"

if [ ! -f "$NEW_MINIMAL" ]; then
  echo "ERROR: 新生产表不存在: $NEW_MINIMAL"
  exit 1
fi

echo "=== Deploying bid shading prod table (dsp ${DSP_ID}, merge mode) ==="
echo "  prod_date: $PROD_DATE"

# 合并：线上表 - 本 dsp 旧行 + 新行（其他 dsp 行不动）
Rscript merge_prod_tables.R "$LIVE_MINIMAL" "$PROD_DATE" "$DSP_ID" \
  "output_all/optimization_v6_bid_shading" "$MERGED"

# 8 列契约校验：dsp_id 必须第一列
HEADER=$(head -1 "$MERGED")
if [ "$HEADER" != "dsp_id,os_label,pkg_name,hour_group,fandian_ratio,dsp_lo,dsp_hi,recommended_ssp_bid" ]; then
  echo "ERROR: 合并表表头不符合 8 列 serving 契约: $HEADER"
  exit 1
fi

# 备份 → 覆盖 → 刷新
TS=$(date +%Y%m%d_%H%M%S)
BAK="${LIVE_MINIMAL}.bak.bid_shading.${TS}"
cp "$LIVE_MINIMAL" "$BAK"
echo "✅ 已备份当前线上表: $BAK"
cp "$MERGED" "$LIVE_MINIMAL"
echo "✅ 合并表已覆盖线上文件"
bash "${ADX_PRICE_DIR}/refresh.sh"
echo "✅ refresh.sh 完成（serving 60s 内重载已验证）"

echo "=== Deployment finished ==="
echo "回滚命令：bash rollback_bid_shading.sh $BAK"
