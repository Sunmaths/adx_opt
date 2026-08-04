# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project overview

This is an R project for ADX SSP bid optimization analysis. It estimates the profit-optimal `ssp_bid` per traffic segment and per `dsp_bid` tier from auction log data.

Key business logic:

- `label == 1` means a win. ADX net revenue on a win is `dsp_bid * (1 - fandian_ratio) - ssp_bid`.
  - `fandian_ratio` is the rebate returned to the DSP when the impression wins.
  - The effective DSP revenue is therefore `dsp_bid * (1 - fandian_ratio)`.
  - `ssp_bid` is the price ADX bids to the publisher (SSP side). It is both the cost paid out on a win and the bid that determines whether ADX wins the impression.
  - A higher `ssp_bid` increases the probability of winning (win rate) but reduces net profit per win.
  - A lower `ssp_bid` decreases win rate but increases net profit per win.
  - The break-even upper bound for a profitable `ssp_bid` is `effective_revenue`; above this, a win loses money.
- `label == 0` means a loss. Losses are classified as:
  - Type A: `effective_revenue < ssp_bid` — unprofitable if won; these are not desirable wins.
  - Type B: `effective_revenue >= ssp_bid` — there was positive margin, but a competitor outbid us; our `ssp_bid` was too low to win. These are the optimizable losses.
- Traffic segment key: `SEG = c("dsp_id", "os_label", "pkg_name", "hour_group", "fandian_ratio")` in V6; earlier versions use 4 dimensions without `fandian_ratio`.
- `hour_group` buckets `data_hour` into: 夜间(0-6), 上午(7-12), 下午(13-18), 晚间(19-23).
- `os_label` maps `os == 1` to Android, `os == 2` to iOS, else Other.

## Common commands

Run the current analysis scripts from the repo root:

```bash
# 本地单机（小数据 / 历史 CSV）
Rscript cache_v6_data.R       # one-time: cache aggregated cells for V6 tuning
Rscript opt_v6.R              # recommended: V6 post-stabilized (exceeds V5 t+1 OOS)
Rscript opt_v6_spark.R        # Spark extension of V6 (local correctness test)
Rscript opt_v6_tune.R ...     # experimental: grid-search stability hyperparameters from cache
Rscript opt_v5.R              # holdout-evaluated, debiased v5
Rscript opt_v5_spark.R        # Spark cluster version of v5 (sparklyr + HDFS)
Rscript verify_assumptions.R  # validate core assumptions before V6 (multi-day data)
Rscript opt_v4.R              # experimental v4 (kept for comparison)
Rscript opt_v3.R              # baseline v3
Rscript opt_v3_spark.R        # Spark/scalable v3

# 远程集群（生产 Hive / dsp_id=616 等大流量场景）
# 1. 把脚本传到集群
bash sync_to_cluster.sh

# 2. 在集群上批量训练并生成生产表
ssh dolphinscheduler@8.152.158.95 \
    "cd /home/dolphinscheduler/adx_opt_scheme && bash run_schemes_cluster.sh 616"

# 3. 把结果拉回本地 output_all
bash pull_from_cluster.sh

# 4. 本地对比短、中期方案
Rscript compare_schemes.R 616 20260716

# 5. 长期 CatBoost 方案（建议等短/中期评估完成后再训练）
# ssh dolphinscheduler@8.152.158.95 \
#     "cd /home/dolphinscheduler/adx_opt_scheme && bash run_longterm_cluster.sh 616"
# bash pull_from_cluster.sh
# Rscript compare_longterm.R 616 20260716
```

`opt_v6.R` requires `cache_v6_data.R` to have been run first. `opt_v6_spark.R` does not need the cache; it reads the raw `dt_*.csv` files directly, runs the heavy cell aggregation in `data.table`, and uses Spark only for the 0622 out-of-time join (local mode by default). `opt_v6_spark_cluster.R` is the HDFS/cluster version: it reads raw data with Spark, performs cells aggregation and OOS entirely in Spark, and only fits the isotonic curves/stability constraints in R. `opt_v3_spark.R` and `opt_v5_spark.R` require a Spark cluster connection configured inside the script (`spark_connect(master = "yarn", ...)`).

`verify_assumptions.R` reads multiple `dt_*.csv` files, checks historical `ssp_bid` coverage, demand-curve monotonicity, interior profit maxima, segment heterogeneity, and cross-day stability. Run it before building a finer-grained V6 model.

Open the project in RStudio:

```bash
open adx_opt.Rproj
```

There is no test suite, build step, or linter configured for this repository.

## Remote cluster workflow

本地 MacBook 没有 YARN/Hive 集群配置，无法直接跑生产级 Spark 训练。所有基于 Hive 的大规模训练、OOS 验证和在线效果评估都在远程集群执行：

- **登录**：`ssh dolphinscheduler@8.152.158.95`
- **远程工作目录**：`/home/dolphinscheduler/adx_opt_scheme/`
- **流程**：
  1. 在本地写好/改好 R 脚本后，用 `scp` 上传到远程工作目录。
  2. 通过 `ssh` 在远程执行训练/评估脚本（如 `run_schemes_cluster.sh`）。
  3. 运行结束后，用 `scp -r` 把 `output_all/` 下的结果拉回本地，再在本地做汇总、可视化和进一步分析。

典型命令：

```bash
# 上传（已封装为 sync_to_cluster.sh）
bash sync_to_cluster.sh

# 运行短、中期方案（训练 20260713-20260715，OOS 20260716，dsp_id=616）
ssh dolphinscheduler@8.152.158.95 \
    "cd /home/dolphinscheduler/adx_opt_scheme && bash run_schemes_cluster.sh 616"

# 拉回结果（已封装为 pull_from_cluster.sh）
bash pull_from_cluster.sh

# 本地对比短、中期
Rscript compare_schemes.R 616 20260716

# 长期 CatBoost 方案（建议短/中期评估后再跑）
# ssh dolphinscheduler@8.152.158.95 \
#     "cd /home/dolphinscheduler/adx_opt_scheme && bash run_longterm_cluster.sh 616"
# bash pull_from_cluster.sh
# Rscript compare_longterm.R 616 20260716
```

注意：
- 远程脚本只依赖 Hive 表，不需要上传本地 CSV。
- 拉回结果时建议只拉本次生成的子目录，避免覆盖本地其他实验结果。
- 若需要分析历史在线效果，可用同样的 `ssh` + `scp` 模式在远程跑 `evaluate_postfix_by_period.R`、`analyze_fallback_coverage.R` 等脚本后拉回结果。

### Scheme 3 每日例行化（当前线上方案）

Scheme 3（提价/降价自适应改进方案，`revenue_weight=0.1`）已恢复为当前线上例行方案。每日滚动训练脚本：

```bash
# 上传脚本到集群
bash sync_to_cluster.sh

# 在集群上测试单次例行（例如 20260729）
ssh dolphinscheduler@8.152.158.95 \
    "cd /home/dolphinscheduler/adx_opt_scheme && bash run_scheme3_routine.sh 616 20260729 0.1"

# 拉回结果
bash pull_from_cluster.sh
```

`run_scheme3_routine.sh` 默认：
- 训练窗口：`D-3` ~ `D-1`
- 评估日期：`D`
- 默认 `dsp_id=616`，`revenue_weight=0.1`
- 输出：`output_all/optimization_v6_scheme3_dsp<dsp_id>/prod/<D>/`

接入线上调度系统：
1. 将 `run_scheme3_routine.sh` 注册为每日任务（例如每天 20:00，Hive 分区就绪后）。`crontab.example` 已更新为 Scheme 3 配置。
2. 脚本会自动把 `lookup_table_v6_spark_cluster_prod_minimal.csv` 同步到 `/home/dolphinscheduler/adx_price/`，并执行该目录下的 `refresh.sh`。
3. Scheme 4d 例行已停止；保留脚本与历史输出以便回滚。

注意：Scheme 3 当前默认仅针对 `dsp_id=616`。若需覆盖其他 dsp_id，请将 `run_scheme3_routine.sh` 中 `DSP_ID` 改为对应值或增加循环调用。

### Portfolio v2b 组合优化改进方案（2026-08-04 上线）

该方案用于修复 2026-08-03 线上 Portfolio 叠加层收入暴跌 -58% 的问题。

**旧方案失败根因：**

1. `optimize_portfolio_eval.R` 只有 control / 4d treatment 两个价格点，却把 `p0 -> p1` 的斜率线性外推到 `p0*(1+max_raise)`，导致训练期预测收入 +60%、线上只有 -43%。
2. 优化器的 "当前价" 是 4d 实验 control 价，而生产映射叠加到 Scheme 3 表，口径不一致。
3. 离线约束是 aggregate bid-bid profit ≥ 0，没有为模型误差留安全余量。
4. 没有把 0803 线上 A/B 数据回灌校准。

**新方案核心：**

- 只用观测到的价格响应点，不在 `[min(p0,p1), max(p0,p1)]` 凸包外做价格外推。
- 对多天 segment_level 数据 pooling 后，用拉格朗日对偶求解：
  ```
  max Σ n_i * revenue_i(p_i)
  s.t. Σ n_i * profit_i(p_i) >= PROFIT_FLOOR + SAFETY_BUFFER
       p_i ∈ [p_lo_i, p_hi_i]
  ```
- 利润约束设为**训练期 control 总亏损额**（`PROFIT_FLOOR = -1079.68`），`SAFETY_BUFFER = 0`，从而在“和对照组同样亏损水平”下最大化收入。
- 直接以 Scheme 3 生产表为线上基准价，输出绝对推荐价。

**相关脚本：**

- `build_response_points.R` — 把多天 `segment_level_*.csv` 合并成 `response_points.csv` + `current_price.csv`。
- `optimize_portfolio_v2b.R` — 多点响应 + 拉格朗日对偶优化器。
  - 用法：`Rscript optimize_portfolio_v2b.R [response_points_dir] [test_segment_level_csv] [profit_floor] [safety_buffer] [n_grid]`
  - 默认：`output_all/online_effect/response_points_20260728_20260731_20260801_dsp616`、0803 测试集、`profit_floor=0`、`safety_buffer=100`、`n_grid=41`。
- `make_prod_table_portfolio_v2b.R` — 把 v2b 的 `price_ratio_to_current` 叠加到 Scheme 3 生产表，生成标准格式的 minimal/full 生产表。
  - 用法：`Rscript make_prod_table_portfolio_v2b.R [portfolio_dir] [baseline_prod_path] [prod_date] [dsp_id]`
- `deploy_portfolio_v2b.sh` — 把 minimal 生产表推到 `/home/dolphinscheduler/adx_price/` 并执行 `refresh.sh`。
  - 用法：`bash deploy_portfolio_v2b.sh 616 20260804`

**离线效果（训练期 0728/0731/0801，OOS 0803）：**

| 场景 | 总利润 | 总收入 | vs control |
|---|---|---|---|
| 训练期 control | -1079.68 | 17971.85 | — |
| v2b 推荐价（训练期） | -1033.75 | 18065.40 | **+0.52%** |
| 0803 control（实际） | -154.96 | 5154.64 | — |
| 当前线上 Portfolio（实际） | +244.82 | 2147.93 | -58.3% |
| v2b 推荐价模拟（0803） | -80.05 | 4629.68 | -10.2% |

结论：训练期在“同样亏损”约束下收入略增；0803 上虽无法跑赢 control 收入，但比当前线上版本大幅收敛，且亏损远小于 control。

**生产表结构：**

输出到 `output_all/optimization_v6_portfolio_v2b_dsp616/prod/20260804/`，`lookup_table_v6_spark_cluster_prod_minimal.csv` 的列名、行数（780 行）、key 集合、数据类型与 Scheme 3 生产表完全一致，可直接替换线上 serving 文件。

**部署与回滚：**

已部署到线上：

```bash
bash deploy_portfolio_v2b.sh 616 20260804
```

刷新完成时间：2026-08-04 09:13:56。

上线后监控重点：

- 收入 vs control：目标不出现 -58% 级别暴跌，争取 -10% 以内。
- 总利润 bid-bid：目标不低于 control 亏损水平。
- 赢价率是否异常跳水。

若 0804 实际收入跌幅超过 -15% 或利润显著低于 control，立即回滚到 20260802 Scheme 3 表：

```bash
scp output_all/optimization_v6_scheme3_dsp616/prod/20260802/lookup_table_v6_spark_cluster_prod_minimal.csv \
    dolphinscheduler@8.152.158.95:/home/dolphinscheduler/adx_price/lookup_table_v6_spark_cluster_prod_minimal.csv
ssh dolphinscheduler@8.152.158.95 "bash /home/dolphinscheduler/adx_price/refresh.sh"
```

### Portfolio v2c 跨 DSP 组合优化方案（2026-08-05 上线，当前线上方案）

v2c 在 v2b 基础上解决“收入无法超过 control”的瓶颈：
- **问题根因**：仅使用 dsp_id=616 的 control / treatment 两个价格点，观测区间里没有高于 control 的价格，导致优化器只能在 `[min(p0,p1), max(p0,p1)]` 凸包内搜索，收入上限就是 control。
- **解决思路**：响应曲线拟合时**去掉 `dsp_id` 限制**，使用所有 dsp_id 在同一 segment 上的出价/赢价率数据，得到更完整的价格响应曲线；最终优化与生产投放仍只针对 `dsp_id=616`。

**核心流程：**

1. `query_cross_dsp_segment_effect.R` — 按 segment key（去掉 `dsp_id`）从 Hive 查询所有 dsp_id 的多天数据，输出每天 `segment_level_cross_dsp_YYYYMMDD.csv` 与 `segment_level_dsp616_YYYYMMDD.csv`。
2. `build_response_points_cross_dsp.R` — 将跨 dsp 数据 pooling 为 `response_points.csv`，并用 dsp=616 的 control bucket 作为 `current_price.csv` 与 `segment_weights_616.csv`。
3. `optimize_portfolio_v2c.R` — 在 segment key `c("os_label","pkg_name","hour_group","fandian_ratio","dsp_lo","dsp_hi")` 上，用 `n_req_616` 作为目标权重，拉格朗日对偶求解 `max revenue + lambda * profit`。
   - OOS 评估不再把推荐价截断到 `[control, treatment]`，而是通过 `predict_at_price()` 在拟合的响应曲线上直接预测。
   - 默认 `PROFIT_FLOOR=-450`、`SAFETY_BUFFER=0`、`N_GRID=41`。
4. `make_prod_table_portfolio_v2c.R` — 把 v2c 的相对调价比例映射到当前线上基准表，输出标准格式的 minimal/full 生产表。
   - **生产表必须包含 `dsp_id` 列**（作为第一列），与 Scheme 3 / v2b 的 serving 格式完全一致。
5. `deploy_portfolio_v2c.sh` — 推送到 `/home/dolphinscheduler/adx_price/` 并刷新缓存。脚本已改为在集群节点上直接使用 `cp`，避免 `scp` 到外网 IP 的主机 key 问题。

**每日例行：**

```bash
# 在集群上执行（注意：必须在 Linux 集群节点上跑，macOS date -d 不兼容）
ssh dolphinscheduler@8.152.158.95 \
    "cd /home/dolphinscheduler/adx_opt_scheme && bash run_portfolio_v2c_routine.sh 616 20260805 -450 0 41"
```

该脚本训练 `D-3 ~ D-1`，对第 `D` 天生成生产表并自动部署。

**2026-08-05 部署验证结果：**

| 检查项 | 结果 |
|---|---|
| 线上文件 | `/home/dolphinscheduler/adx_price/lookup_table_v6_spark_cluster_prod_minimal.csv` |
| 部署时间 | 2026-08-05 02:02:49（refresh.sh 正常，时间差 0 秒） |
| 行数 | 722（与上一版 v2b 0804 相同） |
| 列数 | 8（`dsp_id, os_label, pkg_name, hour_group, fandian_ratio, dsp_lo, dsp_hi, recommended_ssp_bid`） |
| 列名与旧表 | 完全一致 |
| key 交集 | 722 / 722（100%） |
| 同 key 价格变化 | 提价 424 条，降价 260 条，持平 38 条 |

**重要教训：**

- 跨 dsp 共享响应曲线是可行的，因为 segment 内其他 dsp 的出价覆盖了高于/低于 control 的价格区间；但必须在最终优化时把请求权重限制回 dsp=616，避免用其他 dsp 的收入/利润口径替代目标 dsp。
- 生产表 minimal 格式必须保留 `dsp_id` 列，否则 serving 层会报格式错误。v2c 第一版生成时漏掉了该列，已修复并重新部署。
- 当本地历史包含大文件（如 `output_all/optimization_v6/.cache/v6_data_cache.rds`）时，`git push` 容易超过 GitHub 2 GiB pack 上限；应确保这些文件不被跟踪（已在 `.gitignore` 中排除），必要时对历史做一次 `git reset --soft origin/main` 后重新提交当前工作树。

## Input data

Pipe-delimited CSV:

- `dt_0620.csv` (~11 GB) — current dataset.

Key columns: `dsp_id`, `os`, `pkg_name`, `data_hour`, `ssp_bid`, `dsp_bid`, `bidfloor_ratio`, `fandian_ratio`, `ssp_final_price`, `dsp_final_price`, `dsp_bid_price`, `label`.

New fields in `dt_0620.csv`:

- `bidfloor_ratio` — bid floor ratio.
- `fandian_ratio` — rebate / return ratio (返点). When an impression wins, ADX returns `dsp_bid * fandian_ratio` to the DSP. Net ADX revenue is `dsp_bid * (1 - fandian_ratio)`, so `ssp_bid` must stay below this effective revenue to be profitable.

Note: the win/loss column is now correctly spelled `label` in `dt_0620.csv`. Older datasets used `lable`.

`up_lift_ratio.csv` is an existing lookup table of uplift ratios by segment and `dsp_bid_range`.

## Script architecture

### `opt_v3.R` — conditional optimization by `dsp_bid` tier

- Builds a 2D lookup table: optimal `ssp_bid` per `(SEG, dsp_bid quantile tier)`.
- Hyperparameters at the top: `N_DSP_BINS`, `N_SSP_BINS`, `MIN_N_CELL`, `MIN_SEG_N`.
- Bins `dsp_bid` into tiers per segment, then bins `ssp_bid` within each tier.
- Profit objective uses effective DSP revenue:
  - `effective_revenue = dsp_bid * (1 - fandian_ratio)`
  - `exp_profit = win_rate * (avg_effective_revenue - ssp_mid)`
- Type B losses are identified where `effective_revenue >= ssp_bid`.
- Writes `lookup_table_v3.csv` and `recommend.xlsx` to `output_all/optimization_v3/`.

### `opt_v3_spark.R` — Spark/scalable version

- Uses `sparklyr` + `dplyr` against HDFS data.
- Replaces the `mclapply` segment loop with grouped Spark window functions (`ntile`, `row_number`, `percentile_approx`).
- Writes the full lookup table to Parquet on HDFS (`hdfs:///data/adx/opt/lookup_table_v3/`).

### `opt_v5.R` — holdout-evaluated, debiased optimization (recommended)

- Evolves from `opt_v4.R` with corrections to the holdout evaluation and curve-fitting visualization.
- Key differences from `opt_v3.R`:
  - 70/30 train/holdout split per segment; reported uplifts are measured on holdout, not on the training argmax.
  - Beta shrinkage of per-cell win rates toward the segment prior.
  - Isotonic regression + optional logistic fit on a fine grid for continuous optimization.
  - Cross-tier monotonicity constraint: higher `dsp_tier` recommended price must be at least the lower tier price.
  - Holdout profit is evaluated with a row-level proxy:
    - `proxy_opt_profit_i = wr_at_opt * (effective_revenue_i - opt_ssp)`
    - `uplift_i = proxy_opt_profit_i - cur_profit_i`
    - `se_uplift = sd(uplift_i) / sqrt(n_holdout)`
  - Local `effective_revenue` is taken from the holdout `ssp_bid` bucket closest to the recommended `opt_ssp`, reducing impression-quality confounding.
  - Each recommendation includes `n_train`, `n_holdout`, `se_uplift`, `z_val`, and a reliability label (`可靠` / `谨慎` / `不可信`).
- Outputs to `output_all/optimization_v5/`.

### `opt_v5_spark.R` — Spark cluster version of v5

- Mirrors the methodology of `opt_v5.R` but runs the heavy aggregation on a Spark cluster via `sparklyr` + `dplyr`.
- Uses a deterministic per-row hash (`hash(segment_key | request_id)`) for the 70/30 train/holdout split, avoiding non-deterministic Spark RNG state.
- Pushes 2D binning, Beta-shrinkage, and row-level holdout CI computation to Spark; fits isotonic curves and enforces cross-tier monotonicity in R on the aggregated cell table (~tens of thousands of rows).
- Computes `uplift_i`, `se_uplift`, `z_val`, and local `effective_revenue` from the holdout bucket nearest to the recommended `opt_ssp` in Spark.
- Writes the full lookup table to Parquet on HDFS (`hdfs:///data/adx/opt/lookup_table_v5/`) and also emits local CSV/Excel/PNG to `output_all/optimization_v5_spark/`.

### `opt_v6.R` — post-stabilized V6 (recommended)

- Builds on the V5 t+1 lookup (train on `dt_0621.csv`) and then adds cross-day stability constraints using `dt_0620.csv`.
- For each `(SEG, dsp_tier)` it re-estimates the optimal `ssp_bid` separately on 0620 and 0621 with the same isotonic + Beta-shrink method as V5.
- Stability shrink:
  - If the two daily optima differ by more than `STABILITY_THRESHOLD` (default 0.35), the final recommendation is shrunk toward the median of the two daily estimates.
  - Differences above `2 * STABILITY_THRESHOLD` are fully replaced by the median and flagged `unstable`.
- Applies an optional baseline-deviation cap (`BASELINE_DEV_CAP`, default 0.75) around the current median `ssp_bid` and enforces cross-tier monotonicity.
- Out-of-time uplift on 22 June is ~505M, slightly above V5 t+1 (~504M), with 93.5% of recommendations marked `stable`.
- Requires `cache_v6_data.R` to have been run once; reads `output_all/optimization_v6/.cache/v6_data_cache.rds`.
- Writes `lookup_table_v6.csv` to `output_all/optimization_v6/`.

### `opt_v6_spark.R` — Spark extension of the post-stabilized V6

- Mirrors the methodology of `opt_v6.R` but is designed to run on `sparklyr` (`local[*]` by default, easy switch to `yarn`).
- Does not require the V6 cache; reads raw `dt_0620.csv`, `dt_0621.csv`, and `dt_0622.csv` directly.
- Preprocesses the raw pipe-delimited files with `data.table::fread` to strip the leading index column and header, producing clean 9-column CSVs cached under `output_all/optimization_v6_spark/.cache/`.
- Runs the per-day cell aggregation in `data.table` (fast and memory-efficient on the local machine) and uses Spark only for the 0622 out-of-time broadcast range join.
- Produces only CSV output (no plots) and writes `lookup_table_v6_spark.csv` to `output_all/optimization_v6_spark/`.
- Local-mode out-of-time uplift on 22 June matches `opt_v6.R` to within ~0.01% (~505M).
- To switch to cluster mode, uncomment the `yarn` block near `spark_connect(...)` and set the correct HDFS/input paths.

### `opt_v6_spark_cluster.R` — production Spark cluster version (Hive-only)

- Designed for `yarn` or `yarn-cluster` (or any Spark cluster). It reads only from **Hive**, using the production two-table path.
- **Data source defaults** (hard-coded; can be overridden by environment variables of the same name):
  - `ADX_HIVE_RESP_TABLE` — default `ods_tmp.adx_media_resp_hi`
  - `ADX_HIVE_IMP_TABLE` — default `ods.adx_imp_hi`
  - `ADX_HIVE_REAL_DSP_ID` — default `136`
  - `ADX_HIVE_PARTITION_COL` — default `data_date`
- **Date range**: pass `[train_start] [train_end] [oos_date]` as command-line args (`yyyyMMdd`). Training uses every partition from `train_start` through `train_end` inclusive; OOS validation uses the explicitly provided `oos_date` (typically the day after `train_end`).
- Performs cells aggregation and OOS validation entirely in Spark via SQL (`ntile`, broadcast range join, band/nearest local win-rate estimation).
- R only handles the V5 base lookup, daily isotonic curve fitting, cross-day stability shrink, baseline cap, cross-tier monotonicity, and final CSV output.
- Command-line args: `[master] [output_dir] [train_start] [train_end] [oos_date] [stability_threshold] [baseline_cap]`
- Writes `lookup_table_v6_spark_cluster.csv` to the specified `output_dir`.

### `opt_v6_spark_cluster_scheme1.R` / `make_prod_table_scheme1.R` — 短期改进方案

- 在 `opt_v6_spark_cluster.R` 基础上放宽生产过滤，降低样本门槛，细化 `dsp_bid` tier。
- 默认 `dsp_id=616`，`N_DSP_BINS=15`，`MIN_N_CELL=30`。
- `make_prod_table_scheme1.R`：`MIN_N_OOS=50`，允许 `moderate` 稳定性 segment 上线。
- 输出目录：`output_all/optimization_v6_scheme1_dsp<dsp_id>/`。

### `opt_v6_spark_cluster_scheme2.R` / `make_prod_table_scheme2.R` — 中期改进方案

- 多天训练 cells 合并作为基准，增加 `N_DSP_BINS=20`。
- 对样本少或 `unstable` 的 segment-tier 实施层级收缩（向去掉 `fandian_ratio` / `hour_group` / `pkg_name` / `os_label` / global 的父级收缩）。
- `make_prod_table_scheme2.R`：`MIN_N_OOS=30`，允许 `cautious`，对 `shrunk_from_parent` 条目使用更保守的 cap。
- 输出目录：`output_all/optimization_v6_scheme2_dsp<dsp_id>/`。

### `opt_v6_spark_cluster_scheme3.R` / `make_prod_table_scheme3.R` / `run_scheme3_routine.sh` — 提价/降价自适应改进方案

- 在 Scheme 1 基础上改变优化目标：不再强制“只能提价”或“只能降价”，而是让每段 `(SEG, dsp_tier)` 根据自身的**价格响应曲线**独立决定提价、降价或保持不变。
- 对每个 cell 集合，先用 cell 样本量加权估计 `(ssp_bid, win_rate)` 的相关方向：
  - 正相关（ssp 越高赢价率越高）→ 使用 isotonic 非降拟合；
  - 负相关或弱相关 → 使用 loess 平滑，保留“ssp 越高赢价率越低”的弹性信号，避免被强制压平。
- 在整条响应曲线上全局搜索最优点，而不是只在纯利润最优点上方搜索；优化目标为 `score = 总利润 + revenue_weight * 总收入`，并施加 `ssp_bid <= effective_revenue * PROFIT_SAFETY_FACTOR` 的安全上限。
- 输出增加 `direction`（raise/lower/same）、`base_ssp`（纯利润最优参考价）、`bid_uplift_ratio`，便于监控不同流量的调价方向。
- 统一“当前价”口径：以训练期 segment-tier 的 `ssp_bid` 中位数作为基准，`direction` 和 baseline cap 都相对该基准计算。
- `revenue_weight` 用于在“利润优先”的前提下探索收入/赢价率提升；grid-search 显示纯利润最优为 `0.0`，但 `0.1` 在只损失少量利润（OOS uplift 154M vs 156M）的同时带来更多提价 segment，因此生产默认已设为 `0.1`。
- `run_scheme3_routine.sh`：每日滚动训练（D-3 ~ D-1，评估 D），默认 `dsp_id=616`，`revenue_weight=0.1`（默认 20:00 调度），已作为当前线上例行方案。
- `run_scheme3_revenue_weight_grid.sh`：用于 grid-search `revenue_weight`。
- `compare_scheme3_vs_scheme1.R`：对比 Scheme 3 与 Scheme 1 的生产表与 OOS uplift。
- 输出目录：`output_all/optimization_v6_scheme3_dsp<dsp_id>/`。

### `opt_v6_spark_cluster_scheme4d.R` / `make_prod_table_scheme4d.R` / `make_prod_table_scheme4d_sf100.R` / `run_scheme4d_routine.sh` — 不亏损前提下最大化收入方案

- 在 Scheme 4/4b/4c 基础上进一步放宽利润约束：只要求 `expected_profit >= 0`，不要求利润比当前对照组更好。
- 目标函数：最大化 `expected_revenue`，即“可以牺牲利润，只要不亏损，最大限度提升收入”。
- 默认 `safety_factor=1.0`，允许 `ssp_bid` 最高到 `effective_revenue`（刚好盈亏平衡）。
- 相对于 `safety_factor=0.95` 版本，`sf=1.0` 的 OOS 效果：
  - 利润 uplift：~69M（当前整体亏损 -6.6M → 优化后 +62.7M）
  - 收入变化：**+4.91%**
  - 提价 segment 占比：~16.4%
- `run_scheme4d_routine.sh`：每日滚动训练（D-3 ~ D-1，评估 D），默认 `dsp_id=616`，`safety_factor=1.0`。Scheme 4d 例行已暂停，当前线上方案为 Scheme 3。
- 输出目录：`output_all/optimization_v6_scheme4d_dsp<dsp_id>_sf100/`。

### `opt_v6_longterm_gbm.R` / `make_prod_table_longterm.R` / `run_longterm_cluster.sh` — 长期 CatBoost 方案

- **长期方向**：从 2D 查找表转向模型驱动的连续定价。
- `opt_v6_longterm_gbm.R`：
  - Spark 读 Hive → 分层采样 → CatBoost 训练 win-rate 模型 `P(win | x, ssp_bid)`。
  - 在 OOS 日采样请求做 per-request argmax，评估期望利润 uplift。
  - 按 segment-tier 预计算最优价，输出 `lookup_table_v6_longterm_raw.csv`。
- `make_prod_table_longterm.R`：应用 profit safety cap、日变化 cap、过滤，生成生产表。
- `run_longterm_cluster.sh`：集群一键运行长期方案。
- 默认不自动运行；待短、中期方案评估完成后再训练。

### `run_schemes_cluster.sh` / `compare_schemes.R` — 批量运行与对比

- `run_schemes_cluster.sh`：在集群上一键运行 Scheme 1 与 Scheme 2 的训练 + 生产表生成。
- `compare_schemes.R`：读取两个方案输出的 lookup / prod 表，汇总 OOS uplift、稳定性、可靠性、收缩比例等指标。

### `sync_to_cluster.sh` / `pull_from_cluster.sh`

- `sync_to_cluster.sh`：把需要运行在集群上的 R 脚本和 shell wrapper 上传到 `dolphinscheduler@8.152.158.95:/home/dolphinscheduler/adx_opt_scheme/`。
- `pull_from_cluster.sh`：把集群 `output_all/` 拉回本地 `output_all/`。

### `opt_v6_tune.R` — cached hyperparameter tuner

- Loads the V6 cache and rebuilds the lookup table for a given stability hyperparameter set.
- Useful for grid-searching `STABILITY_THRESHOLD`, `BASELINE_DEV_CAP`, smoothing, shrink strength, and daily-recency weights without re-reading the full CSVs.
- Also runs a lightweight out-of-time evaluation on `dt_0622.csv` and writes `tune_summary.csv`.

### `cache_v6_data.R` — one-time cache builder for V6

- Reads `dt_0620.csv`, `dt_0621.csv`, and `dt_0622.csv`.
- Aggregates per-day cells for elastic segments and saves them, plus the raw validation day, to `output_all/optimization_v6/.cache/v6_data_cache.rds`.
- Running this once makes `opt_v6.R` and `opt_v6_tune.R` fast enough to iterate.

### `opt_v6_end2end.R` — experimental end-to-end multi-day V6

- Attempts to train directly on stacked 0620+0621 cells with hierarchical shrinkage, smoothing, interior safeguards, and cross-day stability shrink.
- Kept for reference but its out-of-time performance is worse than V5; the post-stabilized `opt_v6.R` is the production version.

### `verify_assumptions.R` — assumption validation before V6

- Reads multiple `dt_*.csv` daily files and stacks them.
- Checks per-segment historical `ssp_bid` coverage (range, unique values, coverage ratio vs. `effective_revenue`).
- Estimates conditional demand curves by binning `effective_revenue` and `ssp_bid`, then fits isotonic regression per `(SEG, effective_revenue bucket)`.
- Reports monotonicity (Spearman correlation), whether the profit maximum is interior, segment heterogeneity, and cross-day stability of optimal prices.
- Outputs CSV tables and PNG diagnostics to `output_all/verification_report/`.

## Migration notes

- Both `opt_v3.R` and `opt_v3_spark.R` have been repointed to `dt_0620.csv` and updated to use the correctly-spelled `label` column.
- `fandian_ratio` is now incorporated into the profit model: net revenue per win is `dsp_bid * (1 - fandian_ratio) - ssp_bid`, and the Type B / opportunity-profit boundaries use effective revenue instead of raw `dsp_bid`.
- `bidfloor_ratio` is present in the data but not currently used in the optimization logic.
- `opt_v6.R` is now the recommended version for single-machine analysis; it outperforms `opt_v5.R` on out-of-time 22 June validation while explicitly controlling cross-day price stability.
- `opt_v6_spark.R` provides the same V6 methodology on `sparklyr`. It is the starting point for a cluster-scale V6 pipeline; local-mode results match `opt_v6.R` to within ~0.01%.
- `opt_v5.R` and `opt_v5_spark.R` remain supported for comparison and cluster-scale V5 runs.
- `opt_v4.R` is kept for comparison but has known issues in its holdout profit estimation and CI calculation.
- `opt_v6_end2end.R` is an experimental multi-day trainer that underperforms; do not use it as the production V6.

## Output conventions

- `output_all/optimization_v3/` — results from `opt_v3.R`.
- `output_all/optimization_v3_spark/` — results from `opt_v3_spark.R`.
- `output_all/optimization_v4/` — results from `opt_v4.R` (experimental).
- `output_all/optimization_v6/` — results from `opt_v6.R` (recommended; `lookup_table_v6.csv` is the production V6 lookup table).
- `output_all/optimization_v6_spark/` — results from `opt_v6_spark.R` (`lookup_table_v6_spark.csv` and cached clean CSVs).
- `output_all/optimization_v6_spark_cluster/` — results from `opt_v6_spark_cluster.R` (`lookup_table_v6_spark_cluster.csv`).
- `output_all/optimization_v6_scheme1_dsp<dsp_id>/` — results from `opt_v6_spark_cluster_scheme1.R` + `make_prod_table_scheme1.R`.
- `output_all/optimization_v6_scheme2_dsp<dsp_id>/` — results from `opt_v6_spark_cluster_scheme2.R` + `make_prod_table_scheme2.R`.
- `output_all/optimization_v6_scheme3_dsp<dsp_id>/` — results from `opt_v6_spark_cluster_scheme3.R` + `make_prod_table_scheme3.R`; current production routine output.
- `output_all/optimization_v6_scheme4_dsp<dsp_id>/` — results from `opt_v6_spark_cluster_scheme4.R` + `make_prod_table_scheme4.R`.
- `output_all/optimization_v6_scheme4b_dsp<dsp_id>/` — results from `opt_v6_spark_cluster_scheme4b.R` + `make_prod_table_scheme4b.R`.
- `output_all/optimization_v6_scheme4c_dsp<dsp_id>/` — results from `opt_v6_spark_cluster_scheme4c.R` + `make_prod_table_scheme4c.R`.
- `output_all/optimization_v6_scheme4d_dsp<dsp_id>_sf100/` — results from `opt_v6_spark_cluster_scheme4d.R` + `make_prod_table_scheme4d_sf100.R`; Scheme 4d historical output.
- `output_all/optimization_v6_portfolio_v2b_dsp<dsp_id>/` — results from `optimize_portfolio_v2b.R` + `make_prod_table_portfolio_v2b.R`; deployed on 2026-08-04 to fix the 0803 portfolio revenue crash.
- `output_all/optimization_v6_portfolio_v2c_dsp<dsp_id>/` — results from `optimize_portfolio_v2c.R` + `make_prod_table_portfolio_v2c.R`; cross-dsp response curve portfolio, deployed on 2026-08-05 as the current online routine.
- `output_all/optimization_v6_longterm_dsp<dsp_id>/` — results from `opt_v6_longterm_gbm.R` + `make_prod_table_longterm.R`.
- `output_all/scheme_comparison/` — comparison summaries from `compare_schemes.R` and `compare_longterm.R`.
- `output_all/verification_v6_spark/` — out-of-time validation of the Spark V6 lookup table (run `validate_v5_effect.R` with the Spark CSV path).
- `output_all/optimization_v6/.cache/` — cache written by `cache_v6_data.R`.
- `output_all/optimization_v6/v6_*/` — experimental tuning / post-processing runs.
- `output_all/optimization_v5/` — results from `opt_v5.R`.
- `output_all/optimization_v5_spark/` — local CSV/Excel/PNG from `opt_v5_spark.R`; the full lookup table is also written to HDFS Parquet.
- `output_all/verification_report/` — tables and plots from `verify_assumptions.R`.
- Plots are saved as PNG at 150 DPI via `ggsave`.
- `save_plot()` and `theme_adx()` helper functions are duplicated across scripts; edits to styling should be applied consistently.

## Dependencies

Core R packages used across scripts:

- `data.table`, `ggplot2`, `scales`, `forcats`, `parallel`
- `openxlsx` (v3 Excel output)
- `sparklyr`, `dplyr`, `dbplyr`, `tidyr`, `patchwork` (Spark scripts)

Install missing packages with:

```r
install.packages(c("data.table", "ggplot2", "scales", "forcats", "parallel",
                   "openxlsx", "sparklyr", "dplyr", "dbplyr", "tidyr", "patchwork"))
```

## Notes for editing

- `setDTthreads(1)` is set inside `mclapply` workers in `opt_v3.R` to avoid nested parallelism conflicts with `data.table`.
- Spark scripts assume `yarn` mode by default; `opt_v6_spark_cluster.R` reads exclusively from Hive via environment variables (`ADX_HIVE_*`). Change the connection master for local testing.
