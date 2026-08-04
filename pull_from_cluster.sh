#!/usr/bin/env bash
# ============================================================
#  把集群上的结果拉回本地 output_all
# ============================================================

set -euo pipefail

REMOTE="dolphinscheduler@8.152.158.95"
REMOTE_DIR="/home/dolphinscheduler/adx_opt_scheme"
LOCAL_DIR="output_all"

mkdir -p "${LOCAL_DIR}"

echo "Pulling results from ${REMOTE}:${REMOTE_DIR}/output_all ..."
scp -r "${REMOTE}:${REMOTE_DIR}/output_all/"* "${LOCAL_DIR}/"

echo "Done. Results are in ${LOCAL_DIR}/"
