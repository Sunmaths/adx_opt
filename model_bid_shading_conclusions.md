# Model-Based Bid Shading 实施结论与现状（2026-09-04）

## 一、系统架构（已落地）

以 CatBoost 赢价率模型 `P(win | x, ssp_bid)` 为核心的连续定价系统，替代 segment×tier 查找表定价：

```
Hive resp+imp → coverage 查询（全量/采样）→ 骨架构建（segment × N tier，tier 级价格支撑）
             → CatBoost 训练（跨 dsp + 单调约束 + isotonic 校准）
             → 骨架定价（trust region [q50, q95] + OOS 实测 scale 校正 + λ 对偶 argmax）
             → 生产表（8 列 serving 契约 + 日变化 cap 锚定上一版部署价）
             → OOS 六门禁（利润/收入/赢价率/覆盖/稳定/校准）→ 按 dsp 合并部署
```

关键脚本：`opt_v6_bid_shading.R`、`build_segment_keys_bid_shading.R`、`query_hive_coverage.R`、`query_skeleton_raw.R`、`make_prod_table_bid_shading.R`、`evaluate_bid_shading_oos.R`、`merge_prod_tables.R`、`run_bid_shading_routine.sh`、`deploy_bid_shading.sh`、`run_bid_shading_lambda_grid.sh` 等。

## 二、重要发现

### 1. 数据口径
- **dsp_id → real_dsp_id 归属**：616→136、767→142、439→123（Hive 过滤必须按 dsp 配 real_dsp_id）
- 流量量级：616 ≈ 72 万行/天、767 ≈ 2052 万/天、439 ≈ 2.51 亿/天——采样率必须按 dsp 配置
- 训练窗分区会被上游 ETL 夜间重写（查询中途文件消失），例行时间要避开

### 2. serving 契约（工程侧确认的关键约束）
- serving 从 `/home/dolphinscheduler/adx_price/lookup_table_v6_spark_cluster_prod_minimal.csv` 加载，8 列格式、`dsp_id` 首列
- serving 索引按 `dsp → 小时段("13-18" 等) → os(小写) → fandian(字符串) → pkg → tier列表` 五级结构
- serving 能解析的中文小时标签是**原始 UTF-8**；sparklyr SQL 传中文 literal 会被 HTML 转义成 `<e6>...` 形式（v2f 的新行同样中招）——**中文标签必须在 R 侧生成**（已在我们的查询脚本修复）
- serving 侧还有 dsp/fandian 白名单（2026-09-02 已放开 767/439 与多 fandian）

### 3. 表格式固定价的结构性上限（核心结论）
线上 A/B 实测（0903-0904，40-tier 版）：
- 439：赢价率 **+15~21%**，但每请求利润 **-50~-53%**（分组可比，dsp_bid 差 0.6%，serving cap 绑定仅 561 请求可忽略）
- 赢价价值选择分析：control 公式化出价（随 dsp_bid 缩放）的赢价价值选择倍数是 **4.3×**，tier 固定价只有 **1.8×**——我们赢得多但赢的是 tier 内低价值请求
- 40-tier 加密只缓解不根治（439 收入 OOS +7%→+30.7%，但线上利润仍负）
- **根治需要 serving 侧 per-request 定价**（模型服务，或表格式支持按 dsp_bid 插值）

### 4. 767 的评估失真
- treatment 流量 dsp_bid 持续比 control 低 ~30%，同价位赢价率也系统性低——分流/覆盖选择导致组间不可比
- 实验臂比例在漂移（20% → 10-13%），rollout 机制不透明——**必须工程确认分流随机性**
- 767 的 pkg 更迭极快（58% 实验臂未命中），需 rare-pkg catch-all（serving 侧）

### 5. OOS 与线上的系统性背离
- 每次离线改进 OOS 六门禁全过（439 利润 +24.6~38.4%），线上实测仍为负
- 根因：OOS 评估用历史观测赢价率，无法捕捉 tier 内赢价价值选择效应与分流组成差异——**门禁是必要的但不足以保证线上效果，线上 A/B 实测（D+1~D+3）才是最终裁判**

## 三、当前线上状态（2026-09-04）

| dsp | 定价方案 | 状态 |
|---|---|---|
| 616 | v2f（未动） | 老行（0.17+原始UTF-8）正常生效；v2f 新行（转义标签+多 fandian）不被 serving 索引 |
| 439 | bid shading 40-tier λ=0.25 | 已部署；线上利润 -50%（结构性问题，待 per-request 定价） |
| 767 | bid shading 40-tier λ=0.25 | 已部署；评估失真（分流不可比），待工程确认 rollout |

例行：20:00/21:00 训练（DRY_RUN=1）、02:30 兜底合并、03:00 监控；616 的 v2f 例行 00:10 未受影响。

## 四、下一步建议（按优先级）

1. **工程**：serving per-request 定价（根治 tier 内选择效应）；767/439 rollout 随机性确认；rare-pkg catch-all
2. **线上策略**：40-tier 版保留观察或回滚，由业务方决策
3. 离线侧继续迭代（更细 tier、参数调优）边际收益已很低，不再投入

## 五、效果数据速查

### OOS 门禁（λ=0.25，40-tier，六门禁全过）
| dsp | 利润 | 收入 |
|---|---|---|
| 439 | +38.4% | +30.7% |
| 767 | +93.3% | +13.8% |

### 线上实测（treatment vs control 每请求利润）
| 版本 | 439 | 767 |
|---|---|---|
| 15-tier v1 | -38~-63% | -50~-62% |
| 15-tier v2（q50+scale+锚点） | 赢价率+8.6% / 利润-66% | 利润-58%（不可比） |
| **40-tier** | **赢价率+15~21% / 利润-50~-53%** | 利润-55~-60%（不可比） |
