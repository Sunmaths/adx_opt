# Portfolio v2d：跨 DSP 响应曲线 + dsp=616 校准 + 绝对价组合优化

## Context

Portfolio v2c 2026-08-05 上线后效果严重偏离：
- 线上 treatment 每请求收入较 control 下降约 41%，赢价率下降约 28%。
- 根因：优化器输出的是相对 training control 价的 ratio，生产表把它乘到 Scheme3 基价上，导致 94.5% 的 segment 绝对执行价低于线上真实 control 价；同时 v2c 跳过了 OOS 评估。

用户反馈：**响应曲线可以继续使用非 dsp=616 的数据**，因为相同 segment 下其他 dsp_id 的出价能提供更丰富的价格-赢价率观测点。因此本方案保留跨 DSP 响应曲线，但做校准和绝对价输出。

## 设计原则

1. **保留跨 DSP 响应曲线**：用所有 dsp_id 在同一 segment 上的观测点扩展价格探索区间。
2. **用 dsp=616 实际 control 点做水平校准**：跨 DSP 曲线只保留“形状”，绝对赢价率水平锚定到 dsp=616 自己的 control 观测，避免 transfer bias。
3. **利润约束对齐线上口径**：以 `final_final` 利润为准，约束总利润 ≥ control 总利润（加 safety buffer）。
4. **输出绝对价**：直接把优化器算出的 `rec_price_final` 作为 `recommended_ssp_bid`，不再向 Scheme3 基价上乘 ratio。
5. **强制 OOS 门禁**：必须用 holdout 日数据模拟，利润/收入满足门槛才允许部署。

## 推荐实现

### Phase 1：响应点构建（保持旧接口）

复用 `build_response_points_cross_dsp.R`：
- 输入：`segment_level_cross_dsp_YYYYMMDD.csv` + `segment_level_dsp616_YYYYMMDD.csv`。
- 输出保持 v2c 接口：
  - `response_points.csv`（跨 dsp 聚合的价格-赢价率-利润-收入点）
  - `current_price.csv`（dsp=616 最新训练日 control 价 `p_current` + 请求量 `n_req_616`）
  - `segment_weights_616.csv`
- 指标改用 `revenue_per_req_final_final` 和 `profit_per_req_final_final`（与线上结算口径一致）。

### Phase 2：优化器（新建 `optimize_portfolio_v2d.R`）

基于 `optimize_portfolio_v2c.R`，核心改造如下：

**Segment key**：`os_label, pkg_name, hour_group, fandian_ratio, dsp_lo, dsp_hi`。

**校准响应曲线（关键新增）**：
- 对每个 segment，用跨 DSP 点 `(price, win_rate)` 拟合一条非降的 isotonic 曲线 `wr_cross(p)`（因为数据呈现正相关）。
- 读取该 segment 在 dsp=616 control 桶的实际观测：`(p_616, wr_616)`。
- 校准后曲线：
  ```
  wr_model(p) = wr_cross(p) * (wr_616 / wr_cross(p_616))
  ```
  即保持跨 DSP 曲线的形状，但把水平锚定到 dsp=616 当前赢价率。
- 收入/利润预测使用 dsp=616 的有效收入 `eff_rev_616`：
  - `revenue(p) = wr_model(p) * eff_rev_616`
  - `profit(p)  = wr_model(p) * (eff_rev_616 - p)`

**搜索区间**：
- 只在该 segment 观测到的跨 DSP 价格凸包 `[p_lo, p_hi]` 内搜索，不做外推。
- 额外硬上限：`p <= eff_rev_616 * PROFIT_SAFETY_FACTOR`（默认 0.99）。
- 额外相对 cap：`p <= p_616 * (1 + MAX_REL_RAISE)`（默认 0.30），防止跨 DSP 高价点过于激进。

**优化目标**：
- 最大化总 revenue
- 约束：总 profit ≥ 训练期 dsp=616 control 总 profit + `SAFETY_BUFFER`
- 继续使用拉格朗日对偶 + 二分搜索 `lambda`。

**单调性与输出**：
- 保留跨 tier `cummax` 单调性后处理。
- 输出 `rec_price_final` 为绝对价，同时保留 `price_ratio_to_current = rec_price_final / p_616` 仅作监控。

**OOS 评估（修复 v2c 的 bug）**：
- 默认 `TEST_PATH` 指向正确的 `segment_level_dsp616_<oos_date>.csv`。
- 用校准后的曲线预测 rec_price_final 和 p_current 在 holdout 日的 revenue/profit。
- 输出 `portfolio_test_summary.csv`。

### Phase 3：生产表（新建 `make_prod_table_portfolio_v2d.R`）

- 读取 `portfolio_recommendations.csv`。
- `recommended_ssp_bid_raw = rec_price_final * MONEY_DIVISOR`。
- 再次做跨 tier `cummax` 单调性。
- **不再乘以 Scheme3 baseline**，不应用 ratio。
- 对 optimizer 未覆盖的 segment，不写入 minimal 表（线上 fallback 到 Scheme3）。
- 输出格式与 v2c 完全一致：
  - minimal：`dsp_id, os_label, pkg_name, hour_group, fandian_ratio, dsp_lo, dsp_hi, recommended_ssp_bid`
  - full：额外保留 `current_ssp_bid, rec_price_final, price_ratio_to_current, direction, n_req` 等便于监控。

### Phase 4：日常流程 + 部署门禁（新建 `run_portfolio_v2d_routine.sh`）

1. 查询训练日 D-3 ~ D-1 的 `segment_level_cross_dsp_*.csv` 和 `segment_level_dsp616_*.csv`，以及 holdout 日 D 的 `segment_level_dsp616_*.csv`。
2. `build_response_points_cross_dsp.R` 构造响应点。
3. `optimize_portfolio_v2d.R` 训练 + OOS 模拟。
4. **部署门禁**（必须满足才能继续）：
   - OOS 模拟总利润 ≥ control 总利润 × 0.98
   - OOS 模拟总收入 ≥ control 总收入 × 0.95
   - 若任一不满足，脚本 abort 并告警，不部署。
5. 满足门禁后：
   - `make_prod_table_portfolio_v2d.R` 生成生产表。
   - `deploy_portfolio_v2d.sh` 推送到 `/home/dolphinscheduler/adx_price/` 并 `refresh.sh`。

### Phase 5：线上回收

复用现有 `evaluate_online_effect_by_hour_range.R` 和 `evaluate_portfolio_experiment.R`；上线后继续监控：
- 收入/利润 vs control
- 同 segment 实际 ssp_bid（或 predict_price）是否接近推荐价
- fallback_reason 分布

## 关键修改文件

| 文件 | 动作 |
|---|---|
| `build_response_points_cross_dsp.R` | 复用，指标切到 `final_final`（可选） |
| `optimize_portfolio_v2c.R` | 复制为 `optimize_portfolio_v2d.R`，新增 dsp=616 校准、绝对价输出、修复 OOS 路径 |
| `make_prod_table_portfolio_v2d.R` | 新建：绝对价输出，不乘 Scheme3 baseline |
| `run_portfolio_v2d_routine.sh` | 新建：D-3~D-1 训练 + D OOS + 部署门禁 |
| `deploy_portfolio_v2d.sh` | 复制 `deploy_portfolio_v2c.sh` 并改路径 |

## 关键参数默认

- `METRIC = "final_final"`
- `PROFIT_SAFETY_FACTOR = 0.99`
- `MAX_REL_RAISE = 0.30`（相对当前 control 价最大提价 30%）
- `PROFIT_FLOOR = 训练期 dsp=616 control 总利润`（自动计算）
- `SAFETY_BUFFER = max(50, 0.01 * |control_profit|)`
- `N_GRID = 41`
- OOS 部署门禁：利润 ≥ 0.98×control，收入 ≥ 0.95×control

## 预期效果

- 保留跨 DSP 的价格探索能力，有机会突破 control 价格区间。
- 通过 dsp=616 control 点校准，避免跨 DSP 的水平 bias。
- 通过绝对价输出，消除 ratio 映射导致的系统性低价。
- 通过凸包限制、利润安全 cap、相对提价 cap、OOS 门禁，控制下行风险。
- 收入 uplift 不一定很大，但方案是“彻底可靠”的：在 holdout 上已验证不会比 control 差才会上线。

## 验证计划

1. **离线回测**：用 20260802–20260804 训练，20260805 holdout，跑通 `optimize_portfolio_v2d.R`：
   - 检查校准曲线是否通过 `(p_616, wr_616)`。
   - 检查 `portfolio_test_summary.csv` 中 v2d 推荐价模拟的利润 ≥ control 利润。
   - 比较推荐价 vs 真实 control 价，确认无系统性偏低。
2. **与 v2c 对比**：同口径比较 v2d 与 v2c 在 08/05 holdout 上的预测收入、利润、价格分布。
3. **上线验证**：若离线结果符合预期，生成 20260806 表并按门禁决定是否推送；上线后回收当天效果。
