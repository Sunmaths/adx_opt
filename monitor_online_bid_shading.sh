#!/usr/bin/env bash
# ============================================================
#  bid shading 线上效果监控（M5）
#
#  部署后 D+1~D+3 验收期每日运行；转正后作为常态回检。
#
#  产出：
#    - evaluate_online_effect_spark.R → treatment vs control 利润/收入/赢价率（Welch t）
#    - analyze_fallback_reason.R      → 回退原因分布（目标 -1 ≤ 1%、-2/-3 ≈ 0）
#
#  Kill 标准（人工/脚本判定）：
#    - 单日 treatment 利润/请求显著为负（p<0.05）
#    - 收入 < control × 0.90 连续 2 天
#    - 赢价率降 > 5pp
#    - -1 率 > 5%
#
#  用法：
#    bash monitor_online_bid_shading.sh [start_date] [end_date] [dsp_id]
# ============================================================

set -euo pipefail

# cron 环境 PATH 最小，需显式导出 Rscript 路径
export PATH="/usr/local/bin:/opt/R/4.2.3/lib/R/bin:$PATH"

START_DATE="${1:-$(date -d 'yesterday' +%Y%m%d)}"
END_DATE="${2:-$(date -d 'yesterday' +%Y%m%d)}"
DSP_ID="${3:-616}"

REPO_DIR="$(cd "$(dirname "$0")" && pwd)"
OUT_DIR="${REPO_DIR}/output_all/online_effect"
LOG_FILE="${REPO_DIR}/monitor_bid_shading_${START_DATE}_${END_DATE}.log"

mkdir -p "$OUT_DIR"

echo "=== bid shading 线上效果监控（${START_DATE} ~ ${END_DATE}）===" | tee -a "$LOG_FILE"

cd "$REPO_DIR"
# 每 dsp 口径评估（dsp_id:real_dsp_id，与 run_bid_shading_routine.sh 配置一致）
for DSP_SPEC in "616:136" "767:142" "439:123"; do
  ID="${DSP_SPEC%%:*}"
  REAL="${DSP_SPEC##*:}"
  echo "--- 评估 dsp ${ID}（real_dsp_id=${REAL}）---" | tee -a "$LOG_FILE"
  ADX_DSP_ID="$ID" ADX_HIVE_REAL_DSP_ID="$REAL" \
    Rscript evaluate_online_effect_spark.R yarn "$OUT_DIR" "$START_DATE" "$END_DATE" >> "$LOG_FILE" 2>&1
done

echo "=== 监控完成，输出: ${OUT_DIR} ===" | tee -a "$LOG_FILE"
