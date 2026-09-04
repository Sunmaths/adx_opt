#!/usr/bin/env bash
# ============================================================
#  Model-based bid shading 每日例行（M4）
#
#  窗口：TRAIN = D-5..D-2；SKELETON = D-5..D-1；OOS = D-1；PROD = D
#
#  步骤：
#    1. coverage 训练窗（全量采样）
#    2. coverage OOS（D-1）
#    3. 骨架原始数据（D-5..D-1）
#    4. 构建 serving 骨架 + 支撑 + key 覆盖率报告
#    5. 训练 CatBoost + isotonic 校准 + 骨架定价（revenue_dual）
#    6. 物化 8 列生产表
#    7. 诚实 OOS 评估 + 6 门禁
#    8. 全过 → 部署（备份 → cp → refresh.sh）；否则保留当前表并 exit 1
#
#  用法：
#    bash run_bid_shading_routine.sh [dsp_id] [target_date] [profit_floor_rel] [safety_factor]
#    DRY_RUN=1 bash run_bid_shading_routine.sh ...   # 跳过第 8 步部署
#
#  注意：必须在 Linux 集群节点上执行（GNU date、Hive/YARN、catboost R 包）。
# ============================================================

set -euo pipefail

# cron 环境 PATH 最小，需显式导出 Rscript 路径
export PATH="/usr/local/bin:/opt/R/4.2.3/lib/R/bin:$PATH"
# cron 环境无 Spark 环境变量（交互式 shell 有），必须显式导出
export SPARK_HOME="/opt/cloudera/parcels/CDH-6.3.2-1.cdh6.3.2.p0.1605554/lib/spark"
export YARN_CONF_DIR="/opt/cloudera/parcels/CDH-6.3.2-1.cdh6.3.2.p0.1605554/lib/spark/conf/yarn-conf"
export HADOOP_CONF_DIR="/opt/cloudera/parcels/CDH-6.3.2-1.cdh6.3.2.p0.1605554/etc/hadoop"

DSP_ID="${1:-616}"
TARGET_DATE="${2:-$(date +%Y%m%d)}"
PROFIT_FLOOR_REL="${3:-1.0}"
SAFETY_FACTOR="${4:-0.95}"
DRY_RUN="${DRY_RUN:-0}"

REPO_DIR="$(cd "$(dirname "$0")" && pwd)"
OUT_DIR="${REPO_DIR}/output_all/optimization_v6_bid_shading_dsp${DSP_ID}"
CACHE_DIR="${OUT_DIR}/cache"
LOG_FILE="${REPO_DIR}/run_bid_shading_${TARGET_DATE}.log"

# ── 每 dsp 数据口径与采样配置（2026-08-30 诊断，09-03 加 tier 加密）──
# real_dsp_id：dsp_id 归属（616→136, 767→142, 439→123）
# COV_PCT/SKEL_PCT：coverage/骨架查询采样 %；TGT_K：目标 dsp 训练 hash 采样（%1000<K，≥1000 全量）
# N_TIERS：serving tier 数（09-03 起 767/439 加密到 40，缓解 tier 内逆向选择）
case "$DSP_ID" in
  616) REAL_DSP_ID=136; COV_PCT=100; SKEL_PCT=100; TGT_K=200; N_TIERS=15 ;;
  767) REAL_DSP_ID=142; COV_PCT=50;  SKEL_PCT=10;  TGT_K=20;  N_TIERS=40 ;;
  439) REAL_DSP_ID=123; COV_PCT=10;  SKEL_PCT=2;   TGT_K=2;   N_TIERS=40 ;;
  *)   echo "WARN: 未配置的 dsp_id: $DSP_ID，按 616 默认口径"; REAL_DSP_ID=136; COV_PCT=100; SKEL_PCT=100; TGT_K=200; N_TIERS=15 ;;
esac
export ADX_HIVE_DSP_ID="$DSP_ID"
export ADX_HIVE_REAL_DSP_ID="$REAL_DSP_ID"
export BS_TARGET_DSP_SAMPLE_K="$TGT_K"
export SKELETON_N_TIERS="$N_TIERS"

# 日期窗口
TRAIN_START=$(date -d "${TARGET_DATE} -5 days" +%Y%m%d)
TRAIN_END=$(date -d "${TARGET_DATE} -2 days" +%Y%m%d)
# 骨架窗口改为 D-3~D-1（改进 2026-09-02）：pkg 更迭快的 dsp 需更新鲜的覆盖
SKEL_START=$(date -d "${TARGET_DATE} -3 days" +%Y%m%d)
SKEL_END=$(date -d "${TARGET_DATE} -1 day"  +%Y%m%d)
OOS_DATE=$(date -d "${TARGET_DATE} -1 day" +%Y%m%d)

BASELINE_PROD="/home/dolphinscheduler/adx_price/lookup_table_v6_spark_cluster_prod_minimal.csv"
PREV_PROD="${OUT_DIR}/prod/prev/lookup_table_v6_bid_shading_prod_minimal.csv"

mkdir -p "$CACHE_DIR" "$OUT_DIR"

echo "=== Model-based bid shading 每日例行 ===" | tee -a "$LOG_FILE"
echo "  dsp_id:          ${DSP_ID}" | tee -a "$LOG_FILE"
echo "  target_date:     ${TARGET_DATE}" | tee -a "$LOG_FILE"
echo "  train window:    ${TRAIN_START} ~ ${TRAIN_END}" | tee -a "$LOG_FILE"
echo "  skeleton window: ${SKEL_START} ~ ${SKEL_END}" | tee -a "$LOG_FILE"
echo "  oos_date:        ${OOS_DATE}" | tee -a "$LOG_FILE"
echo "  profit_floor_rel: ${PROFIT_FLOOR_REL}" | tee -a "$LOG_FILE"
echo "  safety_factor:   ${SAFETY_FACTOR}" | tee -a "$LOG_FILE"
echo "  dry_run:         ${DRY_RUN}" | tee -a "$LOG_FILE"

# ── 1. coverage 训练窗（全量）────────────────────────────────
echo "Step 1: querying coverage for train window ..." | tee -a "$LOG_FILE"
cd "$REPO_DIR"
Rscript query_hive_coverage.R "$TRAIN_START" "$TRAIN_END" "${OUT_DIR}/coverage_train.csv" "$COV_PCT" >> "$LOG_FILE" 2>&1

# ── 2. coverage OOS（D-1）────────────────────────────────────
echo "Step 2: querying coverage for OOS ${OOS_DATE} ..." | tee -a "$LOG_FILE"
Rscript query_hive_coverage.R "$OOS_DATE" "$OOS_DATE" "${OUT_DIR}/coverage_oos_${OOS_DATE}.csv" "$COV_PCT" >> "$LOG_FILE" 2>&1

# ── 3. 骨架原始数据（D-5..D-1）───────────────────────────────
echo "Step 3: querying skeleton raw ..." | tee -a "$LOG_FILE"
Rscript query_skeleton_raw.R "$SKEL_START" "$SKEL_END" "${CACHE_DIR}/skeleton_raw.csv" "$SKEL_PCT" >> "$LOG_FILE" 2>&1

# ── 4. 构建骨架 + 支撑 + key 覆盖率报告 ──────────────────────
echo "Step 4: building serving skeleton ..." | tee -a "$LOG_FILE"
Rscript build_segment_keys_bid_shading.R "${CACHE_DIR}/skeleton_raw.csv" "${OUT_DIR}/coverage_train.csv" "$OUT_DIR" "$DSP_ID" >> "$LOG_FILE" 2>&1

# ── 上一版生产表（供门禁 5 稳定性对比 + Step 6 日变化 cap 锚点）──
mkdir -p "${OUT_DIR}/prod/prev"
if [ ! -f "$PREV_PROD" ]; then
  if [ -f "$BASELINE_PROD" ] && [ "$DSP_ID" = "616" ]; then
    cp "$BASELINE_PROD" "$PREV_PROD"
    echo "  首次运行：用当前线上表作为上一版参照" | tee -a "$LOG_FILE"
  fi
fi
PREV_PROD_ARG=""
[ -f "$PREV_PROD" ] && PREV_PROD_ARG="$PREV_PROD"

# ── 5. 训练 + 定价（含 OOS 实测 scale 校正）──────────────────
echo "Step 5: training CatBoost + trust-region pricing ..." | tee -a "$LOG_FILE"
export BS_OOS_COVERAGE_PATH="${OUT_DIR}/coverage_oos_${OOS_DATE}.csv"
Rscript opt_v6_bid_shading.R yarn "$OUT_DIR" "$TRAIN_START" "$TRAIN_END" "$OOS_DATE" "$TARGET_DATE" "$DSP_ID" revenue_dual "$PROFIT_FLOOR_REL" "$SAFETY_FACTOR" >> "$LOG_FILE" 2>&1

# ── 6. 物化生产表（日变化 cap 锚定上一版部署价）──────────────
echo "Step 6: making production table ..." | tee -a "$LOG_FILE"
Rscript make_prod_table_bid_shading.R "${OUT_DIR}/lookup_table_v6_bid_shading_raw.csv" "$TARGET_DATE" "$OUT_DIR" "$DSP_ID" "$PREV_PROD_ARG" >> "$LOG_FILE" 2>&1

# ── 7. OOS 评估 + 6 门禁 ─────────────────────────────────────
echo "Step 7: OOS evaluation + gates ..." | tee -a "$LOG_FILE"
set +e
# 门禁评估口径 = 实际部署的生产表（含 cap/单调化），而非 raw 定价表
Rscript evaluate_bid_shading_oos.R \
  "${OUT_DIR}/prod/${TARGET_DATE}/lookup_table_v6_bid_shading_prod.csv" \
  "${OUT_DIR}/coverage_oos_${OOS_DATE}.csv" \
  "${OUT_DIR}/key_coverage_report.csv" \
  "$PREV_PROD_ARG" \
  "$OUT_DIR" "$TARGET_DATE" >> "$LOG_FILE" 2>&1
GATE_STATUS=$?
set -e

if [ "$GATE_STATUS" -ne 0 ]; then
  echo "❌ GATE FAIL — keeping current table" | tee -a "$LOG_FILE"
  exit 1
fi

# ── 8. 部署（DRY_RUN=1 时跳过）───────────────────────────────
if [ "$DRY_RUN" = "1" ]; then
  echo "DRY_RUN=1：跳过部署。生产表已生成于 ${OUT_DIR}/prod/${TARGET_DATE}/" | tee -a "$LOG_FILE"
  echo "=== Dry-run 完成 ===" | tee -a "$LOG_FILE"
  exit 0
fi

echo "Step 8: deploying ..." | tee -a "$LOG_FILE"
bash deploy_bid_shading.sh "$DSP_ID" "$TARGET_DATE" >> "$LOG_FILE" 2>&1

# 部署成功后更新上一版参照
NEW_MINIMAL="${OUT_DIR}/prod/${TARGET_DATE}/lookup_table_v6_bid_shading_prod_minimal.csv"
cp "$NEW_MINIMAL" "$PREV_PROD"

echo "=== bid shading 例行完成 ===" | tee -a "$LOG_FILE"
echo "生产表：${NEW_MINIMAL}" | tee -a "$LOG_FILE"
