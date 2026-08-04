#!/usr/bin/env bash
# ============================================================
#  Portfolio 0.03 小流量实验部署脚本
#
#  生成 0.03 生产表，保存到实验专用目录，并输出同步到线上集群的命令。
#  注意：本脚本不会自动覆盖线上 adx_price/ 目录，需要工程侧开启
#  10% treatment 分流后，由负责人手动/自动把实验表放到 treatment 路径。
#
#  用法：
#    bash run_portfolio_experiment.sh [target_date] [dsp_id] [baseline_path]
#
#  示例：
#    # 基线为 Scheme 3
#    bash run_portfolio_experiment.sh 20260802 616
#
#    # 基线为其他表
#    bash run_portfolio_experiment.sh 20260802 616 /path/to/baseline_minimal.csv
# ============================================================

set -euo pipefail

export PATH="/usr/local/bin:$PATH"

TARGET_DATE="${1:-20260802}"
DSP_ID="${2:-616}"
DEFAULT_BASELINE="output_all/optimization_v6_scheme3_dsp${DSP_ID}/prod/${TARGET_DATE}/lookup_table_v6_spark_cluster_prod_minimal.csv"
BASELINE_PATH="${3:-$DEFAULT_BASELINE}"
MAX_RAISE_RATIO="0.03"
PORTFOLIO_DIR="output_all/online_effect/portfolio_bid_bid_extrap3_eval_dsp616"

REPO_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$REPO_DIR"

if [ ! -f "$BASELINE_PATH" ]; then
  echo "ERROR: 基线表不存在: $BASELINE_PATH"
  echo "请先跑完基线例行，或指定其他基线表。"
  exit 1
fi

# 生成 Portfolio 叠加表（基于指定基线）
Rscript make_prod_table_portfolio.R \
  "$PORTFOLIO_DIR" \
  "$BASELINE_PATH" \
  "$TARGET_DATE" \
  "$DSP_ID" \
  "$MAX_RAISE_RATIO" \
  0.5 \
  0

# 复制到实验专用目录留档
SRC_DIR="output_all/optimization_v6_portfolio_dsp${DSP_ID}/prod/${TARGET_DATE}"
EXP_DIR="output_all/optimization_v6_portfolio_experiment_dsp${DSP_ID}/prod/${TARGET_DATE}"
mkdir -p "$EXP_DIR"
cp "$SRC_DIR/lookup_table_v6_spark_cluster_prod_minimal.csv" \
   "$EXP_DIR/lookup_table_v6_spark_cluster_prod_minimal.csv"
cp "$SRC_DIR/lookup_table_v6_spark_cluster_prod_full.csv" \
   "$EXP_DIR/lookup_table_v6_spark_cluster_prod_full.csv" 2>/dev/null || true
cp "$SRC_DIR/prod_summary.csv" \
   "$EXP_DIR/prod_summary.csv" 2>/dev/null || true
cp "$SRC_DIR/portfolio_vs_control_estimate.csv" \
   "$EXP_DIR/portfolio_vs_control_estimate.csv" 2>/dev/null || true

echo ""
echo "=== Portfolio 0.03 实验生产表已生成 ==="
echo "基线表：$BASELINE_PATH"
echo "本地实验目录：$EXP_DIR"
echo "Treatment 生产表：$EXP_DIR/lookup_table_v6_spark_cluster_prod_minimal.csv"
echo ""
echo "下一步（需工程侧配合 10% treatment 分流）："
echo "  1. 把 treatment 表同步到集群："
echo "     scp $EXP_DIR/lookup_table_v6_spark_cluster_prod_minimal.csv \\"
echo "         dolphinscheduler@8.152.158.95:/home/dolphinscheduler/adx_price/portfolio_experiment_minimal.csv"
echo ""
echo "  2. 让线上 serving 把 10% 流量作为 treatment，加载上述 portfolio_experiment_minimal.csv；"
echo "     其余 90% 继续走基线表逻辑。"
echo ""
echo "  3. 实验运行 1-2 天后，用 evaluate_portfolio_experiment.R 评估效果："
echo "     Rscript evaluate_portfolio_experiment.R ${DSP_ID} ${TARGET_DATE}"
