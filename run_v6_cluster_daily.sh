#!/usr/bin/env bash
# ============================================================
#  ADX ssp_bid 优化 v6 — 集群日常离线pipeline
#
#  用法：
#    ./run_v6_cluster_daily.sh <target_date> [spark_master]
#
#  示例：
#    ./run_v6_cluster_daily.sh 20250627 yarn
#
#  逻辑：
#    train_start = target_date - 2 days
#    train_end   = target_date - 1 day
#    oos_date    = target_date
#
#  步骤：
#    1. Rscript opt_v6_spark_cluster.R（Hive 两表训练 + OOS 验证）
#    2. Rscript make_prod_table.R（生成按日期组织的生产查找表）
# ============================================================

set -euo pipefail

# V6 日常例行已暂停，当前使用 Scheme 3（run_scheme3_routine.sh）。
# 如需恢复 V6，请删除下面两行 exit 或在调度系统里重新启用原 V6 任务。
echo "INFO: V6 daily routine is currently PAUSED. Scheme 3 (run_scheme3_routine.sh) is the active routine."
echo "To resume V6, remove this early-exit block or re-enable the scheduler job."
exit 0

TARGET_DATE="${1:-}"
SPARK_MASTER="${2:-yarn}"

if [[ -z "$TARGET_DATE" ]]; then
  echo "Usage: $0 <target_date (yyyyMMdd)> [spark_master]"
  exit 1
fi

# 校验日期格式
if ! [[ "$TARGET_DATE" =~ ^[0-9]{8}$ ]]; then
  echo "Error: target_date must be yyyyMMdd, got $TARGET_DATE"
  exit 1
fi

# 计算训练日期（兼容 macOS 和 Linux）
TRAIN_END=$(python3 -c "from datetime import datetime, timedelta; print((datetime.strptime('$TARGET_DATE', '%Y%m%d') - timedelta(days=1)).strftime('%Y%m%d'))")
TRAIN_START=$(python3 -c "from datetime import datetime, timedelta; print((datetime.strptime('$TARGET_DATE', '%Y%m%d') - timedelta(days=2)).strftime('%Y%m%d'))")

# 切换到脚本所在目录，保证 R 脚本中的相对路径正确
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

# Hadoop 配置
export HADOOP_CONF_DIR="${HADOOP_CONF_DIR:-/etc/hadoop/conf}"

OUTPUT_DIR="output_all/optimization_v6_spark_cluster"
LOOKUP_CSV="$OUTPUT_DIR/lookup_table_v6_spark_cluster.csv"

echo "============================================================"
echo " V6 Cluster Daily Pipeline"
echo "============================================================"
echo "Target date : $TARGET_DATE"
echo "Train range : $TRAIN_START ~ $TRAIN_END"
echo "OOS date    : $TARGET_DATE"
echo "Spark master: $SPARK_MASTER"
echo "HADOOP_CONF_DIR: $HADOOP_CONF_DIR"
echo ""

# Step 1: 训练 + OOS 验证
echo "[Step 1/2] Running opt_v6_spark_cluster.R ..."
Rscript opt_v6_spark_cluster.R \
  "$SPARK_MASTER" \
  "$OUTPUT_DIR" \
  "$TRAIN_START" \
  "$TRAIN_END" \
  "$TARGET_DATE" \
  0.35 0.75

# Step 2: 生成生产查找表
echo ""
echo "[Step 2/2] Running make_prod_table.R ..."
Rscript make_prod_table.R \
  "$LOOKUP_CSV" \
  "$TARGET_DATE" \
  "$OUTPUT_DIR"

echo ""
echo "============================================================"
echo "Pipeline completed successfully."
echo "Full lookup : $LOOKUP_CSV"
echo "Prod lookup : $OUTPUT_DIR/prod/$TARGET_DATE/lookup_table_v6_spark_cluster_prod.csv"
echo "============================================================"
