#!/usr/bin/env bash
# ============================================================
#  把本地 Scheme 1/2/3 脚本同步到集群
# ============================================================

set -euo pipefail

REMOTE="dolphinscheduler@8.152.158.95"
REMOTE_DIR="/home/dolphinscheduler/adx_opt_scheme"

echo "Syncing scripts to ${REMOTE}:${REMOTE_DIR} ..."
ssh "${REMOTE}" "mkdir -p ${REMOTE_DIR}"
scp opt_v6_spark_cluster_scheme1.R make_prod_table_scheme1.R \
    opt_v6_spark_cluster_scheme2.R make_prod_table_scheme2.R \
    opt_v6_spark_cluster_scheme3.R make_prod_table_scheme3.R \
    opt_v6_spark_cluster_scheme4.R make_prod_table_scheme4.R \
    opt_v6_spark_cluster_scheme4b.R make_prod_table_scheme4b.R \
    opt_v6_spark_cluster_scheme4c.R make_prod_table_scheme4c.R \
    opt_v6_spark_cluster_scheme4d.R make_prod_table_scheme4d.R make_prod_table_scheme4d_sf100.R \
    opt_v6_longterm_gbm.R make_prod_table_longterm.R \
    query_hive_coverage.R query_skeleton_raw.R build_segment_keys_bid_shading.R \
    opt_v6_bid_shading.R make_prod_table_bid_shading.R evaluate_bid_shading_oos.R \
    analyze_ssp_coverage.R fit_observational_cdf.R make_prod_table_observational_pdf.R \
    evaluate_observational_oos.R build_online_policy.R simulate_online_policy.R \
    run_bid_shading_routine.sh deploy_bid_shading.sh rollback_bid_shading.sh monitor_online_bid_shading.sh \
    build_train_test_tradeoff.R optimize_portfolio_eval.R make_prod_table_portfolio.R \
    evaluate_portfolio_vs_control.R evaluate_portfolio_experiment.R \
    run_portfolio_routine.sh run_portfolio_experiment.sh \
    run_schemes_cluster.sh run_scheme1_routine.sh run_scheme3_routine.sh run_scheme4d_routine.sh \
    run_scheme3_revenue_weight_grid.sh run_scheme4_grid.sh run_scheme4b_0728.sh run_scheme4c_0728.sh run_scheme4d_0728.sh run_scheme4d_0728_sf100.sh run_longterm_cluster.sh \
    compare_schemes.R compare_longterm.R compare_scheme3_vs_scheme1.R compare_scheme4_grid.R compare_scheme4_effect.R compare_scheme4_vs_4b.R \
    crontab.example \
    sync_to_cluster.sh pull_from_cluster.sh \
    "${REMOTE}:${REMOTE_DIR}/"

echo "Syncing portfolio model outputs ..."
ssh "${REMOTE}" "mkdir -p ${REMOTE_DIR}/output_all/online_effect"
scp -r output_all/online_effect/portfolio_bid_bid_extrap3_eval_dsp616 \
    "${REMOTE}:${REMOTE_DIR}/output_all/online_effect/"

echo "Done."
