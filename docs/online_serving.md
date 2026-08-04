---
output:
  html_document: default
  pdf_document: default
---
# V6 SSP 出价线上服务与 A/B 实验方案

本文档描述线上系统如何使用生产查找表进行实时 SSP 出价，以及如何设计 A/B 实验验证效果。

当前生产表中的 `recommended_ssp_bid` 已经直接考虑了可靠性等级（reliability）和日变化幅度 cap，线上只需匹配 segment + tier 并应用最终业务约束即可。

---

## 1. 生产文件位置与每日调度

当日极简生产表路径：

```text
/home/dolphinscheduler/adx_price
```

线上服务应在每天 19:00 之后加载最新日期目录下的文件。

### 极简生产表字段

| 字段 | 含义 |
|---|---|
| `dsp_id` | DSP 标识 |
| `os_label` | 操作系统标签 |
| `pkg_name` | App 包名 |
| `hour_group` | 小时段 |
| `fandian_ratio` | 返点比例 |
| `dsp_lo` | DSP 出价 tier 下限 |
| `dsp_hi` | DSP 出价 tier 上限 |
| `recommended_ssp_bid` | 算法推荐 SSP 出价（已考虑 reliability 和 cap） |

---

## 2. 实时匹配与出价

### 每请求输入

| 字段 | 来源 |
|---|---|
| `dsp_id` | 请求 |
| `os_label` | 由 `os` 映射得到：`Android` / `iOS` / `Other` |
| `pkg_name` | 请求 |
| `hour_group` | 由 `data_hour` 映射得到 |
| `fandian_ratio` | 请求 |
| `dsp_bid` | 请求中的 DSP 出价 |
| `original_ssp_bid` | 线上当前的 SSP 出价（变更前） |
| `effective_revenue` | `dsp_bid * (1 - fandian_ratio)` |

### 匹配逻辑

```text
match_key = (dsp_id, os_label, pkg_name, hour_group, fandian_ratio)

if match_key 不在索引中:
    return original_ssp_bid

candidate_tiers = 该 match_key 下的所有行
找到满足 dsp_lo <= dsp_bid <= dsp_hi 的那一行

if 没有 tier 命中:
    if dsp_bid < 所有 tier 下限:
        用最低 tier
    else:
        用最高 tier

row = 命中的 tier
```

### 最终出价计算

```text
target = row.recommended_ssp_bid
target = min(target, effective_revenue * 0.99)     # 利润安全上限
target = clamp(target, global_min_ssp_bid, global_max_ssp_bid)  # 业务绝对上下限
return round(target, 1)
```

---

## 3. A/B 实验方案

### 实验分组

- **实验组**：命中规则的使用 `applied_ssp_bid`。
- **对照组**：保持 `original_ssp_bid` 不变。
- **分组方式**：按 `request_id` 做 hash 取模，例如 `hash(request_id) % 100`：
  - 0 ~ 10：实验组
  - 11 ~ 20：对照组
  - 21 ~ 100: 剩余

按 `request_id` 分桶可以保证同一请求始终进入同一组，且两个组在 segment 分布上均衡。

### 实验流量范围

建议先小流量，例如 10% 实验组 + 10% 对照组，观察 1~2 天后再扩量。

### 核心观察指标

| 指标 | 说明 |
|---|---|
| 利润 uplift | 实验组 vs 对照组的人均/总利润差异 |
| win rate | 实验组 vs 对照组的赢价率变化 |
| ssp_bid 均值/分位数 | 实验组出价相对对照组的变化幅度 |
| 覆盖率 | 命中查找表的请求比例 |
| 被 profit cap 命中的比例 | 评估推荐价是否过于激进 |
| 兜底比例 | 未命中 segment-tier 而走兜底的请求比例 |

### 实验通过标准（建议）

- 利润 uplift 统计显著为正（可用 t 检验）。
- win rate 下降在可接受范围内（例如不超过 5% 相对下降）。
- 无明显异常 segment 出现价格暴涨暴跌。

---

## 4. 日志字段

对于每一条应用了算法出价的请求，增加以下字段：

| 字段 | 含义 |
|---|---|
| `original_ssp_bid` | 线上原始 SSP 出价（变更前） |
| `lookup_recommended_ssp_bid` | 查表得到的算法推荐价 |
| `fallback_reason` | 如果走了兜底，记录原因 |

**重点**：必须同时保留 `original_ssp_bid` 和 `lookup_recommended_ssp_bid`，前者用于对照组计算和效果归因，后者用于分析算法原始推荐与实际应用的差异。

---

## 5. 兜底规则

| 场景 | 处理 |
|---|---|
| Segment 未命中 | 使用 `original_ssp_bid` |
| `dsp_bid` 低于所有 tier | 使用最低 tier，仍应用 cap |
| `dsp_bid` 高于所有 tier | 使用最高 tier，仍应用 cap |
| `lookup_recommended_ssp_bid <= 0` | 使用 `original_ssp_bid` |
| `effective_revenue <= 0` | 使用 `original_ssp_bid` |
| 对照组 | 使用 `original_ssp_bid` |

---

## 6. 线上伪代码

```python
def get_ssp_bid(request, lookup_index, ab_bucket_count=100):
    # A/B 分桶
    ab_group = "treatment" if hash(request.request_id) % ab_bucket_count < 50 else "control"

    if ab_group == "control":
        return request.original_ssp_bid, ab_group

    # 构造 match key
    key = (request.dsp_id, request.os_label, request.pkg_name,
           request.hour_group, request.fandian_ratio)

    if key not in lookup_index:
        return request.original_ssp_bid, ab_group  # fallback

    tiers = lookup_index[key]
    row = match_tier(tiers, request.dsp_bid)
    if row is None:
        return request.original_ssp_bid, ab_group  # fallback

    if row.recommended_ssp_bid <= 0:
        return request.original_ssp_bid, ab_group  # fallback

    eff_rev = request.dsp_bid * (1 - request.fandian_ratio)
    if eff_rev <= 0:
        return request.original_ssp_bid, ab_group  # fallback

    target = row.recommended_ssp_bid
    capped_by_profit = False

    if target > eff_rev * 0.99:
        target = eff_rev * 0.99
        capped_by_profit = True

    target = clamp(target, GLOBAL_MIN_SSP_BID, GLOBAL_MAX_SSP_BID)

    return round(target, 1), ab_group
```
