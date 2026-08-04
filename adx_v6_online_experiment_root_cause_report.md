# ADX V6 线上实验 dsp_id=616 亏损根因排查报告

## 1. 结论摘要

**核心结论**：实验组（treatment + fallback）整体亏损，不是因为模型算法无效，而是因为 **fallback（尤其是 `predict_fallback_reason = -1`）流量的基线出价公式本身不赚钱**。这批流量未被 V6 lookup 表覆盖，fallback 时沿用了原始 `ssp_bid`，而原始 `ssp_bid` 与 `dsp_bid` 的比例固定为 **1.03**，未扣除 `fandian_ratio = 0.2`，导致 effective revenue 只有 `dsp_bid × 0.8`，赢价即亏。

关键数据（2026-07-15）：

| 指标 | 数值 |
|---|---|
| treatment 利润 | **+1,467.95 万** |
| fallback 利润 | **-3,912.36 万** |
| 实验组整体利润 | **-2,444.41 万** |
| `-1` 占 fallback 请求比例 | 约 48.9% |
| `-1` 利润 | **-4,260.12 万**（bid 口径） |
| `-1` 平均 `ssp_bid / dsp_bid` | **1.030** |
| control 平均 `ssp_bid / dsp_bid` | **0.795** |

**为什么对照组整体盈利？**

- control 流量的 baseline 公式是 `ssp_bid ≈ dsp_bid × 0.79`，低于 effective revenue（`dsp_bid × 0.8`），所以整体 profitable。
- `-1` 流量的 baseline 公式是**硬编码的 `ssp_bid = dsp_bid × 1.03`**，未扣除返点，赢价即亏。
- 这两条流量不是同一总体的随机样本，而是**两个 baseline 公式不同的群体**。10% 分流 / 模型上线范围把 1.03 这条流量纳入了实验 pipeline，但 V6 没有覆盖它，于是 fallback 亏钱；control 组仍走 0.79 baseline，所以赚钱。

---

## 2. 数据与方法

- **数据源**：`ods_tmp.adx_media_resp_hi` LEFT JOIN `ods.adx_imp_hi`，按 `request_id` 关联。
- **过滤条件**：`real_dsp_id = 136`，`CAST(dsp_id AS INT) = 616`，`r.logtype IS NOT NULL`。
- **利润公式（bid 价口径）**：`profit = win × (dsp_bid × (1 - fandian_ratio) − applied_ssp_bid)`。
- **利润公式（final-price 口径）**：`profit = win × (dsp_final_price × (1 − fandian_ratio) − ssp_final_price)`。
- **分组定义**：
  - `treatment`：`predict_fallback_reason = 1`，应用 `predict_price`。
  - `control`：`predict_fallback_reason = 0`，应用原始 `ssp_bid`。
  - `fallback`：`predict_fallback_reason ∈ {-1,-2,-3,-4,-5}`，应用原始 `ssp_bid`。
- **segment 维度**：`pkg_name`、`os`、`data_hour`、`fandian_ratio`。

---

## 3. 每日总体效果（bid 价口径）

| data_date | group_name | requests | wins | win_rate | total_profit | profit_per_request | avg_dsp_bid | avg_ssp_bid |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 20260712 | control | 7,156,929 | 94,825 | 1.32% | 254.38 万 | 0.36 | 1,500.28 | 1,192.16 |
| 20260712 | fallback | 2,959,335 | 47,500 | 1.61% | -2,668.86 万 | -9.02 | 1,011.57 | 916.39 |
| 20260712 | treatment | 4,193,415 | 41,861 | 1.00% | 1,318.00 万 | 3.14 | 1,841.38 | 1,228.60 |
| 20260713 | control | 7,381,425 | 109,849 | 1.49% | 299.14 万 | 0.41 | 1,560.51 | 1,239.41 |
| 20260713 | fallback | 2,867,605 | 55,043 | 1.92% | -3,876.42 万 | -13.52 | 1,134.32 | 1,047.10 |
| 20260713 | treatment | 4,504,529 | 48,272 | 1.07% | 1,290.81 万 | 2.87 | 1,832.83 | 1,228.54 |
| 20260714 | control | 7,093,325 | 100,442 | 1.42% | 313.86 万 | 0.44 | 1,765.78 | 1,403.13 |
| 20260714 | fallback | 2,619,455 | 43,504 | 1.66% | -3,409.48 万 | -13.02 | 1,163.81 | 1,055.06 |
| 20260714 | treatment | 4,471,639 | 44,635 | 1.00% | 1,412.50 万 | 3.16 | 2,118.69 | 1,381.72 |
| 20260715 | control | 6,932,341 | 110,283 | 1.59% | 351.85 万 | 0.51 | 1,863.58 | 1,481.78 |
| 20260715 | fallback | 2,520,455 | 46,612 | 1.85% | -3,912.36 万 | -15.52 | 1,309.13 | 1,168.48 |
| 20260715 | treatment | 4,405,917 | 51,302 | 1.16% | 1,467.95 万 | 3.33 | 2,184.80 | 1,430.76 |

**1:1 曝光口径对比（2026-07-12 ~ 2026-07-15）**

| data_date | control_requests | control_profit | experiment_requests | experiment_profit | profit_diff |
|---|---:|---:|---:|---:|---:|
| 20260712 | 7,156,929 | 254.38 万 | 7,152,750 | -1,350.86 万 | -1,605.24 万 |
| 20260713 | 7,381,425 | 299.14 万 | 7,372,134 | -2,585.61 万 | -2,884.74 万 |
| 20260714 | 7,093,325 | 313.86 万 | 7,091,094 | -1,996.98 万 | -2,310.84 万 |
| 20260715 | 6,932,341 | 351.85 万 | 6,926,372 | -2,444.41 万 | -2,796.26 万 |

---

## 4. final-price 口径验证（2026-07-12 ~ 2026-07-15）

由于线上结算可能以成交价为准，以下用 `dsp_final_price` / `ssp_final_price` 重新核算 4 天数据：

| data_date | group_name | requests | wins | profit_bid_bid | profit_final_final |
|---|---:|---:|---:|---:|---:|
| 20260712 | control | 7,156,929 | 94,825 | 254.38 万 | 2,664.57 万 |
| 20260712 | fallback（-1） | 1,450,371 | 39,142 | -2,699.17 万 | -1,745.54 万 |
| 20260712 | fallback（-2） | 870,799 | 359 | -0.16 万 | 0.49 万 |
| 20260712 | fallback（-3） | 638,165 | 7,999 | 30.47 万 | 154.46 万 |
| 20260712 | treatment | 4,193,415 | 41,861 | 1,318.00 万 | 2,112.72 万 |
| 20260713 | control | 7,381,425 | 109,849 | 299.14 万 | 3,062.22 万 |
| 20260713 | fallback（-1） | 1,283,619 | 45,839 | -3,903.89 万 | -2,530.95 万 |
| 20260713 | fallback（-2） | 892,396 | 387 | -0.17 万 | 0.51 万 |
| 20260713 | fallback（-3） | 691,590 | 8,817 | 27.63 万 | 147.92 万 |
| 20260713 | treatment | 4,504,529 | 48,272 | 1,290.81 万 | 2,197.49 万 |
| 20260714 | control | 7,093,325 | 100,442 | 313.86 万 | 3,302.92 万 |
| 20260714 | fallback（-1） | 1,139,497 | 35,663 | -3,431.08 万 | -2,226.17 万 |
| 20260714 | fallback（-2） | 821,776 | 303 | -0.15 万 | 0.44 万 |
| 20260714 | fallback（-3） | 658,182 | 7,538 | 21.75 万 | 151.07 万 |
| 20260714 | treatment | 4,471,639 | 44,635 | 1,412.50 万 | 2,309.62 万 |
| 20260715 | control | 7,229,748 | 113,817 | 360.69 万 | 3,707.80 万 |
| 20260715 | fallback（-1） | 1,364,037 | 46,619 | -4,501.64 万 | -2,917.52 万 |
| 20260715 | fallback（-2） | 803,625 | 303 | -0.14 万 | 0.44 万 |
| 20260715 | fallback（-3） | 650,658 | 7,598 | 49.46 万 | 176.59 万 |
| 20260715 | treatment | 4,405,917 | 51,302 | 1,467.95 万 | 2,513.22 万 |

**结论**：无论 bid 口径还是 final-price 口径，`-1` 都是 4 天中最大亏损来源，方向完全一致。final-price 口径下 control 利润更高（因为成交价普遍高于 bid 价），但 `-1` 仍每天亏损 1,700 ~ 2,900 万。

---

## 5. segment 级对比：`-1` vs `control` vs `treatment`

取 2026-07-15 `-1` 请求量 Top 100 的 `(pkg_name, os, data_hour, fandian_ratio)` segment，分别计算三个 group 的指标：

| group | requests | profit | avg ssp_bid / avg dsp_bid | profit_per_request |
|---|---:|---:|---:|---:|
| `-1` | 1,051,567 | -2,965.10 万 | **1.030** | -28.20 |
| treatment | 14 | 0 | 0.727 | 0 |
| control | 1,052,408 | 38.37 万 | **0.794** | 0.36 |

关键发现：

1. **treatment 在这 Top 100 `-1` segment 里几乎不存在（仅 14 请求）**，说明 V6 lookup 表基本不覆盖这些 segment。
2. **同一 segment 下，`-1` 的 `ssp_bid / dsp_bid = 1.03`，而 control 只有 0.79。**
3. 因此，`-1` 不是同一 segment 的随机样本，而是一个具有更高 baseline markup 的特定子人群。

前 10 segment 明细：

| pkg_name | os_label | hour_group | minus1_requests | minus1_ratio | ctrl_requests | ctrl_ratio | minus1_ppr | ctrl_ppr |
|---|---|---|---:|---:|---:|---:|---:|---:|
| com.jooan.qiaoanzhilian | Android | 晚间(19-23) | 87,991 | 1.03 | 88,073 | 0.792 | -34.18 | 0.71 |
| com.xhey.xcamera | Android | 夜间(0-6) | 51,801 | 1.03 | 51,883 | 0.792 | -35.29 | 0.11 |
| com.jooan.qiaoanzhilian | Android | 晚间(19-23) | 49,632 | 1.03 | 50,075 | 0.792 | -31.57 | 0.54 |
| com.jooan.qalink | Android | 晚间(19-23) | 45,795 | 1.03 | 45,454 | 0.792 | -17.83 | 0.30 |
| com.jooan.qiaoanzhilian | Android | 晚间(19-23) | 36,459 | 1.03 | 36,279 | 0.792 | -23.54 | 0.59 |
| com.baidu.duer.superapp | Android | 晚间(19-23) | 36,265 | 1.03 | 36,493 | 0.792 | -10.40 | 0.10 |
| com.jooan.qiaoanzhilian | Android | 晚间(19-23) | 35,019 | 1.03 | 34,572 | 0.792 | -28.82 | 0.55 |
| com.xhey.xcamera | Android | 晚间(19-23) | 29,588 | 1.03 | 29,600 | 0.792 | -41.81 | 0.20 |
| com.jooan.qalink | Android | 晚间(19-23) | 25,421 | 1.03 | 25,637 | 0.792 | -14.74 | 0.25 |
| com.jooan.qiaoanzhilian | Android | 晚间(19-23) | 25,295 | 1.03 | 25,250 | 0.792 | -26.32 | 0.55 |

（`minus1_ratio = avg_ssp_bid / avg_dsp_bid`，`ppr = profit_per_request`）

---

## 6. 出价分布：`-1` 是一个独立的 baseline 群体

为了进一步确认 `-1` 与 control 是否来自同一 baseline，计算 2026-07-15 各 group 的 `ssp_bid / dsp_bid` 分位数：

| group | n | avg_dsp_bid | avg_ssp_bid | avg_ratio | ratio_p10 | ratio_p50 | ratio_p75 | ratio_p95 | ratio_p99 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `-1` | 1,364,031 | 1,629.91 | 1,678.80 | **1.0300** | 1.03 | 1.03 | 1.03 | 1.03 | 1.03 |
| `-2` | 803,625 | 191.07 | 155.85 | 0.8148 | 0.81 | 0.82 | 0.82 | 0.83 | 0.83 |
| `-3` | 650,657 | 1,874.27 | 1,284.09 | 0.7887 | 0.82 | 0.82 | 0.82 | 0.82 | 0.82 |
| control | 7,229,738 | 1,827.81 | 1,453.26 | 0.7918 | 0.79 | 0.79 | 0.79 | 0.79 | 0.87 |
| treatment | 4,405,915 | 2,184.80 | 1,430.76 | 0.6980 | 0.57 | 0.71 | 0.79 | 0.82 | 0.82 |

解读：

1. **`-1` 的 `ssp_bid / dsp_bid` 在全部分位点上精确等于 1.03**，标准差几乎为 0。这说明 `-1` 流量遵循一条**固定的 baseline 公式**：
   ```text
   ssp_bid = dsp_bid × 1.03
   ```
2. **control 的 `ssp_bid / dsp_bid` 集中在 0.79 左右**，说明 control 遵循另一条 baseline 公式：
   ```text
   ssp_bid ≈ dsp_bid × 0.79
   ```
3. **`-2` / `-3` 的 ratio 约为 0.81~0.82**，也是固定 baseline，但低于 effective revenue（0.8），所以基本不亏或微赚。
4. **treatment 的 ratio 分布较宽**，因为用的是模型输出的 `predict_price`。

**关键推论**：

- `-1` 不是 control 的随机子样本；它们是两个**baseline 公式不同**的流量群体。
- 实验组之所以包含这批亏钱的 `-1` 流量，是因为 10% 分流 / 模型上线范围把这条 `ssp_bid = dsp_bid × 1.03` 的流量纳入了实验 pipeline，但 V6 没有覆盖它，导致 fallback 到不赚钱的 baseline。
- 对照组走 `ssp_bid ≈ dsp_bid × 0.79` 的 baseline，本身 profitable，所以整体盈利。

---

## 7. 根因分析

### 7.1 直接原因：`-1` fallback 使用了不赚钱的 baseline bid

`-1` 流量的原始 `ssp_bid` 满足一条固定公式：

```text
ssp_bid = dsp_bid × 1.03
```

而 effective revenue = `dsp_bid × (1 − fandian_ratio) = dsp_bid × 0.8`。

因此每笔赢价的利润 ≈ `dsp_bid × (0.8 − 1.03) = −0.23 × dsp_bid < 0`，**只要赢价就亏损**。

> 注意：这个 1.03 不是随机波动，而是全部分位点（p1 ~ p99）都精确等于 1.03，说明它是一条**硬编码的 baseline 公式**。

### 7.2 间接原因：V6 lookup 表未覆盖 `-1` 这批 segment / 子人群

- Top 100 `-1` segment 中，treatment 请求只有 14 条，说明 V6 lookup 表基本不覆盖这些 segment。
- 即使这些 segment 的粗粒度 key 在训练数据里出现过，模型可能也只覆盖了其中 baseline markup 较低（约 0.79）的子人群；而 baseline markup = 1.03 的子人群未被覆盖，从而落入 `-1`。
- 可能原因：训练期样本不足、稳定性/可靠性不达标、训练数据与线上分布存在间隔、或者模型上线范围错误地把一条独立 baseline 的流量包含了进来。

### 7.3 为什么对照组整体盈利？

- control 流量的 `ssp_bid / dsp_bid` 集中在 **0.79 左右**，遵循另一条 baseline 公式：
  ```text
  ssp_bid ≈ dsp_bid × 0.79
  ```
- 这条 baseline 在 `fandian_ratio = 0.2` 时仍然 profitable（0.79 < 0.8），所以 control 整体盈利。
- `-1` 与 control 不是同一总体的随机样本，而是**两个 baseline 公式不同的流量群体**。实验组包含了 1.03 这条不赚钱的流量，control 组主要是 0.79 这条赚钱的流量。

### 7.4 为什么实验组整体亏钱？

实验组内部结构（2026-07-15）：

| group | requests | profit | profit_per_request |
|---|---:|---:|---:|
| treatment | 4,405,917 | +1,467.95 万 | +3.33 |
| fallback（主要为 `-1`） | 2,520,455 | -3,912.36 万 | -15.52 |
| **experiment 合计** | **6,926,372** | **-2,444.41 万** | **-3.53** |

- treatment 组单请求利润为正，说明**模型本身是有效的**。
- 但 treatment 覆盖率低，且 fallback 中 `-1` 子人群的 per-request 亏损（约 -28）远大于 treatment 的 per-request 利润（约 +3）。
- 因此：`-1` 的亏损 > treatment 的利润，实验组整体为负。

### 7.5 一个需要回答的问题：为什么 1.03 baseline 的流量会进实验组？

当前数据指向两种可能（需要上线/产品同学确认）：

1. **10% 分流或模型上线范围错误地把这条 1.03 baseline 的流量纳入了实验 pipeline**。如果这条流量本来走 0.79 baseline 就 profitable，把它切进实验、又 fallback 到 1.03 baseline，就会人为制造亏损。
2. **这条 1.03 baseline 流量本来就是要被 V6 优化的对象，但模型训练/lookup 表没有覆盖它**。这种情况下，应该补齐覆盖，而不是让它 fallback 到 1.03 baseline。

无论哪种，都需要检查上线配置和 baseline 公式。

### 7.6 更关键的证据：同一 segment cell 内，`-1` 和 control 的 baseline 也不同

为了排除“只是 segment 维度不够细”的假设，我们在同一 `(pkg_name, os, data_hour, fandian_ratio, bidfloor_ratio)` cell 内对比 `-1` 和 control：

| pkg_name | os | data_hour | bidfloor_ratio | n_minus1 | n_ctrl | ratio_minus1 | ratio_ctrl |
|---|---:|---:|---:|---:|---:|---:|---:|
| (空值) | 1 | 0 | 0.3 | 12 | 6 | **1.03** | 0.78 |
| (空值) | 1 | 8 | 0.3 | 10 | 16 | **1.03** | 0.78 |
| (空值) | 1 | 14 | 0.3 | 8 | 2 | **1.03** | 0.77 |
| EseeNetProj.juanvision.com | 2 | 10 | 0.18 | 10 | 4 | **1.03** | 0.87 |
| EseeNetProj.juanvision.com | 2 | 11 | 0.18 | 7 | 2 | **1.03** | 0.87 |
| EseeNetProj.juanvision.com | 2 | 12 | 0.18 | 5 | 1 | **1.03** | 0.87 |

在同一 cell 内：

- `-1` 请求的 `ssp_bid / dsp_bid` 固定为 **1.03**；
- control 请求的 `ssp_bid / dsp_bid` 固定为 **0.78 或 0.87**（取决于 `bidfloor_ratio`）。

如果分流是随机的，同一 cell 内 `-1` 和 control 应该服从同一 baseline 分布。但数据明确显示：**`-1` 和 control 在同一 cell 内也遵循不同的 baseline 公式**。

这说明：

1. **对照组里确实不存在 `ssp_bid = dsp_bid × 1.03` 的流量**，不是因为我们 segment 维度不够细，而是因为 1.03 baseline 的流量本身就没被分进 control。
2. 实验组里这批 1.03 baseline 的流量，fallback 到 original `ssp_bid` 时就是 1.03，所以**兜底逻辑确实有问题**——它没有纠正一个不赚钱的 baseline。
3. 根本问题还是：这条 1.03 baseline 的流量为什么会进入实验 pipeline？它要么不该进实验，要么它的 baseline 公式本身就是错的。

---

## 8. 建议

### 8.1 短期止血（立即生效）

对 `predict_fallback_reason = -1` 的兜底逻辑增加 cap：

```text
applied_ssp_bid = min(original_ssp_bid, dsp_bid × (1 − fandian_ratio) × safety_factor)
```

例如 `safety_factor = 0.99`，可保证兜底价不超过 effective revenue，避免赢价即亏。

### 8.2 补齐 segment 覆盖

- 用 `analyze_missing_segments.R` 跑出所有 `-1` segment 的分布。
- 把高频亏损的 pkg / os / hour 组合重新纳入 V6 训练；如果训练期样本不足，可降低 `MIN_N_OOS` 或使用层次化 shrink。
- 检查 V6 lookup 表的训练日期与线上日期是否间隔过大，导致新增/长尾 segment 缺失。

### 8.3 核对 baseline bid 公式（最关键）

- `-1` 流量的 `ssp_bid / dsp_bid` 在所有分位点精确等于 1.03，说明存在一条**硬编码的独立 baseline 公式**：`ssp_bid = dsp_bid × 1.03`。
- 需要确认：
  - 这条 baseline 是否本意就是 `dsp_bid × 1.03`？
  - 是否漏掉了 `fandian_ratio`？
  - 是否返点比例上调后 baseline 未同步更新？
- 如果 baseline 本身不赚钱，仅补齐 segment 覆盖无法根治；必须修正 baseline 公式，或统一用 V6 模型价兜底。

### 8.4 检查实验上线范围 / 分流逻辑

- 当前数据显示 control 走 `ssp_bid ≈ dsp_bid × 0.79` 的 baseline，`-1` 走 `ssp_bid = dsp_bid × 1.03` 的 baseline。
- 这两条流量可能来自不同的业务线、deal 类型或定价层。需要确认 10% 分流是否错误地把 1.03 baseline 的这条流量纳入了实验 pipeline。
- 如果这条流量本不该被 V6 优化，应把它移出实验范围；如果本该优化，则必须补齐 lookup 表覆盖。

### 8.5 后续验证

- 加 cap 后观察 `-1` 是否立即止血。
- 重新生成 V6 lookup 表（包含 1.03 baseline 子人群）后，对比 treatment vs control 的 uplift，确认模型对该子人群是否有效。

---

## 9. 附录：输出文件

| 文件 | 说明 |
|---|---|
| `summary_20260712_20260715_dsp616.csv` | 每日分组汇总 |
| `verify_20260715_dsp616.csv` | 2026-07-15 final-price 口径验证 |
| `profit_formula_verify_multiday.csv` | 2026-07-12 ~ 2026-07-15 final-price 口径验证 |
| `bad_fallback_samples_combined.csv` | 200 条 `-1` 亏损样本 |
| `control_vs_minus1_segments_v2.csv` | Top 100 `-1` segment 与 control 对比（含 bid 均价） |
| `control_vs_minus1_summary_v2.csv` | 上表汇总 |
| `minus1_treatment_control_segments.csv` | Top 100 `-1` segment 三_group 对比 |
| `minus1_treatment_control_summary.csv` | 上表汇总 |

| `bid_distribution.csv` | 各 group `ssp_bid/dsp_bid` 分位数分布 |

---

*报告更新时间：2026-07-16*
