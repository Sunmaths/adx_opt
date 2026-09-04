#!/usr/bin/env bash
# 重新生成指定 dsp 的标签修复版生产表并合并上线（SKIP_TRAIN 复用模型）
# 用法：bash regen_dsp_labels.sh [dsp_id] [real_dsp_id] [fixed_lambda(可选)]
set -euo pipefail

export PATH="/usr/local/bin:/opt/R/4.2.3/lib/R/bin:$PATH"
export SPARK_HOME="/opt/cloudera/parcels/CDH-6.3.2-1.cdh6.3.2.p0.1605554/lib/spark"
export YARN_CONF_DIR="/opt/cloudera/parcels/CDH-6.3.2-1.cdh6.3.2.p0.1605554/lib/spark/conf/yarn-conf"
export HADOOP_CONF_DIR="/opt/cloudera/parcels/CDH-6.3.2-1.cdh6.3.2.p0.1605554/etc/hadoop"

DSP_ID="$1"
REAL_DSP="$2"
FIXED_LAMBDA="${3:-}"

cd /home/dolphinscheduler/adx_opt_scheme
OUT="output_all/optimization_v6_bid_shading_dsp${DSP_ID}"
export ADX_HIVE_DSP_ID="$DSP_ID" ADX_HIVE_REAL_DSP_ID="$REAL_DSP"

echo "=== dsp $DSP_ID 重新生成（标签修复）==="
Rscript query_hive_coverage.R 20260826 20260829 "${OUT}/coverage_train.csv" 50 >> "${OUT}/regen.log" 2>&1
Rscript query_hive_coverage.R 20260830 20260830 "${OUT}/coverage_oos_20260830.csv" 50 >> "${OUT}/regen.log" 2>&1
Rscript query_skeleton_raw.R 20260826 20260830 "${OUT}/cache/skeleton_raw.csv" 10 >> "${OUT}/regen.log" 2>&1
Rscript build_segment_keys_bid_shading.R "${OUT}/cache/skeleton_raw.csv" "${OUT}/coverage_train.csv" "$OUT" "$DSP_ID" >> "${OUT}/regen.log" 2>&1

if [ -n "$FIXED_LAMBDA" ]; then
  SKIP_TRAIN=1 SKIP_OOS=1 LOAD_MODEL_PATH="$OUT" BS_FIXED_LAMBDA="$FIXED_LAMBDA" \
    Rscript opt_v6_bid_shading.R yarn "$OUT" 20260826 20260829 20260830 20260831 "$DSP_ID" revenue_dual 1.0 0.95 >> "${OUT}/regen.log" 2>&1
else
  SKIP_TRAIN=1 SKIP_OOS=1 LOAD_MODEL_PATH="$OUT" \
    Rscript opt_v6_bid_shading.R yarn "$OUT" 20260826 20260829 20260830 20260831 "$DSP_ID" revenue_dual 1.0 0.95 >> "${OUT}/regen.log" 2>&1
fi

# 日变化 cap 锚点：当前线上表（make_prod 内部按 dsp_id 过滤）
Rscript make_prod_table_bid_shading.R "${OUT}/lookup_table_v6_bid_shading_raw.csv" 20260831 "$OUT" "$DSP_ID" \
  /home/dolphinscheduler/adx_price/lookup_table_v6_spark_cluster_prod_minimal.csv >> "${OUT}/regen.log" 2>&1
bash deploy_bid_shading.sh "$DSP_ID" 20260831 >> "${OUT}/regen.log" 2>&1
echo "=== dsp $DSP_ID 完成 ==="
