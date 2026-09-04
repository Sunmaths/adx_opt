#!/usr/bin/env bash
# ============================================================
#  bid shading 回滚脚本（M5 kill 标准命中时使用）
#
#  用法：
#    bash rollback_bid_shading.sh <backup_file>
#    或
#    bash rollback_bid_shading.sh           # 用最近一次 .bak.bid_shading.* 备份
# ============================================================

set -euo pipefail

# cron 环境 PATH 最小，需显式导出 Rscript 路径
export PATH="/usr/local/bin:/opt/R/4.2.3/lib/R/bin:$PATH"

ADX_PRICE_DIR="/home/dolphinscheduler/adx_price"
LIVE_MINIMAL="${ADX_PRICE_DIR}/lookup_table_v6_spark_cluster_prod_minimal.csv"

BAK="${1:-}"

if [ -z "$BAK" ]; then
  BAK=$(ls -t "${LIVE_MINIMAL}.bak.bid_shading."* 2>/dev/null | head -1 || true)
  if [ -z "$BAK" ]; then
    echo "ERROR: 未找到 bid shading 备份文件，请显式指定"
    exit 1
  fi
fi

if [ ! -f "$BAK" ]; then
  echo "ERROR: 备份文件不存在: $BAK"
  exit 1
fi

echo "=== Rolling back to $BAK ==="
cp "$BAK" "$LIVE_MINIMAL"
bash "${ADX_PRICE_DIR}/refresh.sh"
echo "✅ 回滚完成，serving 已刷新"
