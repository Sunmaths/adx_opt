#!/usr/bin/env bash
# ============================================================
#  在集群节点上批量运行 Scheme 1、Scheme 2 与 Scheme 3
#
#  用法：
#    bash run_schemes_cluster.sh [dsp_id]
#
#  默认 dsp_id=616，训练 20260713-20260715，OOS 20260716。
# ============================================================

set -euo pipefail

DSP_ID="${1:-616}"
TRAIN_START="20260713"
TRAIN_END="20260715"
OOS_DATE="20260716"
STABILITY_THRESHOLD="0.35"
BASELINE_CAP="0.75"
REVENUE_WEIGHT="0.1"

REPO_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$REPO_DIR"

echo "=== 运行 Scheme 1（短期方案）==="
Rscript opt_v6_spark_cluster_scheme1.R yarn \
  "output_all/optimization_v6_scheme1_dsp${DSP_ID}" \
  "$TRAIN_START" "$TRAIN_END" "$OOS_DATE" \
  "$STABILITY_THRESHOLD" "$BASELINE_CAP" "$DSP_ID"

Rscript make_prod_table_scheme1.R \
  "output_all/optimization_v6_scheme1_dsp${DSP_ID}/lookup_table_v6_spark_cluster.csv" \
  "$OOS_DATE" \
  "output_all/optimization_v6_scheme1_dsp${DSP_ID}"

echo "=== 运行 Scheme 2（中期方案）==="
Rscript opt_v6_spark_cluster_scheme2.R yarn \
  "output_all/optimization_v6_scheme2_dsp${DSP_ID}" \
  "$TRAIN_START" "$TRAIN_END" "$OOS_DATE" \
  "$STABILITY_THRESHOLD" "$BASELINE_CAP" "$DSP_ID"

Rscript make_prod_table_scheme2.R \
  "output_all/optimization_v6_scheme2_dsp${DSP_ID}/lookup_table_v6_spark_cluster.csv" \
  "$OOS_DATE" \
  "output_all/optimization_v6_scheme2_dsp${DSP_ID}"

echo "=== 运行 Scheme 3（提价放量方案）==="
Rscript opt_v6_spark_cluster_scheme3.R yarn \
  "output_all/optimization_v6_scheme3_dsp${DSP_ID}" \
  "$TRAIN_START" "$TRAIN_END" "$OOS_DATE" \
  "$STABILITY_THRESHOLD" "$BASELINE_CAP" "$DSP_ID" "$REVENUE_WEIGHT"

Rscript make_prod_table_scheme3.R \
  "output_all/optimization_v6_scheme3_dsp${DSP_ID}/lookup_table_v6_spark_cluster.csv" \
  "$OOS_DATE" \
  "output_all/optimization_v6_scheme3_dsp${DSP_ID}"

echo "=== 完成 ==="
echo "输出目录："
echo "  output_all/optimization_v6_scheme1_dsp${DSP_ID}/"
echo "  output_all/optimization_v6_scheme2_dsp${DSP_ID}/"
echo "  output_all/optimization_v6_scheme3_dsp${DSP_ID}/"
