# W4 实验统计分析报告（B 类（读取 / 路由））

> 本文件由 `scripts/w4_analyze.py` 自动生成；所有数值均来自实验原始数据文件，未做人工修改。

## 0. 运行信息

- 实验根目录：`D:\大作业\分布式数据库大作业\分布式数据库大作业优化版\组员材料包-20261206-v2\后续优化版本\B_读取路径\优化版本\结果\正式_c32`
- 输出目录：`D:\大作业\分布式数据库大作业\分布式数据库大作业优化版\组员材料包-20261206-v2\后续优化版本\B_读取路径\优化版本\图表\正式_c32`
- 分析模式：B 类（读取 / 路由）（`--mode b`，识别自数据布局）
- 分组：`native-rr-base-c32`（n=5）、`native-rr-lag-c32`（n=5）、`router-opt-base-c32`（n=5）、`router-opt-lag-c32`（n=5）
- 总运行次数：20
- 主指标：吞吐（QPS）
- SLO 阈值：不适用（B 类为读延迟，主表不统计违规率）
- 对照组：`native-rr-base-c32`
- 组级统计：中位数；bootstrap 95% CI（10000 次重采样，seed=42，百分位法）
- 组间检验：双侧 Mann–Whitney U（秩和 + 正态近似 + ties 校正 + 连续性校正），effect size r = Z / √N；样本量小时附精确置换 p（组合数 ≤ 50000，表中 † 标记）
- 图表：`charts/` 下 4 张（300 dpi，中文字体 Microsoft YaHei）

### 计算口径

- 吞吐 = `requests_per_sec`（QPS，含失败请求）；`成功 QPS` 取 `statements_per_sec`。
- 有 lat.csv / part-c*.csv 时，p50/p99/p99.9/max 与违规率由逐请求延迟重算（numpy 线性插值分位数）；否则取 summary.json 字段。
- 违规率 = 延迟 > SLO 阈值的请求数 / 有效请求数；错误率 = errors / requests。
- C 类：`快照次数（目录）` 取 snapshots.txt，`快照事件（controller）` 取 controller.json 的 events 数，两者口径不同，报告中需说明。

## 1. 组级汇总

> 主表各列：组名 / n / 吞吐中位数 [bootstrap 95% CI] / p50（ms）/ p99（ms）/ 违规率或错误率与可选指标 / 与对照组的 p 值（主指标）；可选列仅在数据具备时才出现。

| 组名 | n | 吞吐中位数（QPS）[95% CI] | p50（ms） | p99（ms） | p99.9（ms） | 成功 QPS | 错误率 | Leader CPU（%） | Δ吞吐（vs native-rr-base-c32） | Δp99（vs native-rr-base-c32） | p（Mann–Whitney，主指标：吞吐） | 效应量 r |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| native-rr-base-c32 | 5 | 28,100 [24,987, 28,695] | 0.71 | 5.49 | 7.66 | 28,100 | 0.00% | 25.2 | — | — | 对照 | — |
| native-rr-lag-c32 | 5 | 18,746 [17,483, 19,560] | 0.75 | 5.95 | 8.99 | 18,746 | 0.00% | 32.7 | -33.3% | +8.4% | 0.0122† | -0.79 |
| router-opt-base-c32 | 5 | 17,486 [16,137, 17,743] | 1.47 | 6.25 | 8.94 | 17,486 | 0.00% | 30.7 | -37.8% | +13.9% | 0.0122† | -0.79 |
| router-opt-lag-c32 | 5 | 15,715 [12,048, 16,099] | 1.54 | 7.20 | 9.97 | 15,715 | 0.00% | 31.0 | -44.1% | +31.2% | 0.0122† | -0.79 |

> † 表示样本量小、已计算精确置换 p（详见 §2）。

## 2. 与对照组的 Mann–Whitney U 检验

对照组：`native-rr-base-c32`。检验基于每次重复的指标值（非 bootstrap 样本）。

| 组 | 指标 | n（组/对照） | U（组） | p（正态近似） | p（精确置换） | Z | 效应量 r | 组中位数 | 对照中位数 | 变化 | α=0.05 |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| native-rr-lag-c32 | 吞吐（QPS） | 5/5 | 0.0 | 0.0122 | 0.0079 | -2.51 | -0.79 | 18,746 | 28,100 | -33.3% | **显著** |
| native-rr-lag-c32 | p99 | 5/5 | 21.0 | 0.0947 | 0.0952 | 1.67 | +0.53 | 5.95 | 5.49 | +8.4% | 不显著 |
| native-rr-lag-c32 | 错误率 | 5/5 | 20.0 | 0.0720 | 0.1667 | 1.80 | +0.57 | 0.00% | 0.00% | — | 不显著 |
| native-rr-lag-c32 | Leader CPU | 5/5 | 25.0 | 0.0122 | 0.0079 | 2.51 | +0.79 | 32.7 | 25.2 | +29.6% | **显著** |
| router-opt-base-c32 | 吞吐（QPS） | 5/5 | 0.0 | 0.0122 | 0.0079 | -2.51 | -0.79 | 17,486 | 28,100 | -37.8% | **显著** |
| router-opt-base-c32 | p99 | 5/5 | 22.0 | 0.0601 | 0.0556 | 1.88 | +0.59 | 6.25 | 5.49 | +13.9% | 不显著 |
| router-opt-base-c32 | 错误率 | 5/5 | 12.5 | 1.0000 | 1.0000 | 0.00 | +0.00 | 0.00% | 0.00% | — | 不显著 |
| router-opt-base-c32 | Leader CPU | 5/5 | 22.0 | 0.0601 | 0.0556 | 1.88 | +0.59 | 30.7 | 25.2 | +21.9% | 不显著 |
| router-opt-lag-c32 | 吞吐（QPS） | 5/5 | 0.0 | 0.0122 | 0.0079 | -2.51 | -0.79 | 15,715 | 28,100 | -44.1% | **显著** |
| router-opt-lag-c32 | p99 | 5/5 | 25.0 | 0.0122 | 0.0079 | 2.51 | +0.79 | 7.20 | 5.49 | +31.2% | **显著** |
| router-opt-lag-c32 | 错误率 | 5/5 | 12.5 | 1.0000 | 1.0000 | 0.00 | +0.00 | 0.00% | 0.00% | — | 不显著 |
| router-opt-lag-c32 | Leader CPU | 5/5 | 25.0 | 0.0122 | 0.0079 | 2.51 | +0.79 | 31.0 | 25.2 | +23.0% | **显著** |

## 3. 缺失重复、数据问题与计算说明

### 3.2 数据问题与提示

- [native-rr-lag-c32 r2] errors=15（错误率 0.00%；若为故障注入场景属预期）
- [native-rr-lag-c32 r4] errors=8（错误率 0.00%；若为故障注入场景属预期）
- [native-rr-lag-c32 r5] errors=2（错误率 0.00%；若为故障注入场景属预期）

> 说明：n 很小（W3 验证数据每组 1–2 次）时 bootstrap CI 与 Mann–Whitney 检验的功效有限，结论只用于验证脚本流程；W4 正式实验请保证每组 ≥5 次重复。

## 4. 每重复明细

| 组 | 重复 | 目录 | 吞吐（QPS） | p50（ms） | p99（ms） | p99.9（ms） | 错误率 | 成功 QPS | Leader CPU（%） | 分位来源 |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---|
| native-rr-base-c32 | 1 | `native-rr-base-c32-r1` | 24,987 | 0.78 | 6.34 | 9.08 | 0.00% | 24,987 | 26.2 | summary.json |
| native-rr-base-c32 | 2 | `native-rr-base-c32-r2` | 27,712 | 0.72 | 5.51 | 7.68 | 0.00% | 27,712 | 24.7 | summary.json |
| native-rr-base-c32 | 3 | `native-rr-base-c32-r3` | 28,695 | 0.69 | 5.39 | 7.49 | 0.00% | 28,695 | 25.4 | summary.json |
| native-rr-base-c32 | 4 | `native-rr-base-c32-r4` | 28,303 | 0.71 | 5.38 | 7.66 | 0.00% | 28,303 | 25.2 | summary.json |
| native-rr-base-c32 | 5 | `native-rr-base-c32-r5` | 28,100 | 0.71 | 5.49 | 7.64 | 0.00% | 28,100 | 24.6 | summary.json |
| native-rr-lag-c32 | 1 | `native-rr-lag-c32-r1` | 17,483 | 0.80 | 6.55 | 9.77 | 0.00% | 17,483 | 33.1 | summary.json |
| native-rr-lag-c32 | 2 | `native-rr-lag-c32-r2` | 19,560 | 0.72 | 5.70 | 8.27 | 0.00% | 19,559 | 30.4 | summary.json |
| native-rr-lag-c32 | 3 | `native-rr-lag-c32-r3` | 18,746 | 0.75 | 5.95 | 8.61 | 0.00% | 18,746 | 32.9 | summary.json |
| native-rr-lag-c32 | 4 | `native-rr-lag-c32-r4` | 18,743 | 0.75 | 6.04 | 8.99 | 0.00% | 18,742 | 32.5 | summary.json |
| native-rr-lag-c32 | 5 | `native-rr-lag-c32-r5` | 18,956 | 0.74 | 5.94 | 9.09 | 0.00% | 18,956 | 32.7 | summary.json |
| router-opt-base-c32 | 1 | `router-opt-base-c32-r1` | 16,137 | 1.59 | 6.90 | 10.03 | 0.00% | 16,137 | 31.7 | summary.json |
| router-opt-base-c32 | 2 | `router-opt-base-c32-r2` | 17,724 | 1.46 | 6.12 | 8.78 | 0.00% | 17,724 | 25.1 | summary.json |
| router-opt-base-c32 | 3 | `router-opt-base-c32-r3` | 17,096 | 1.50 | 6.38 | 9.01 | 0.00% | 17,096 | 31.0 | summary.json |
| router-opt-base-c32 | 4 | `router-opt-base-c32-r4` | 17,743 | 1.46 | 5.96 | 8.44 | 0.00% | 17,743 | 30.7 | summary.json |
| router-opt-base-c32 | 5 | `router-opt-base-c32-r5` | 17,486 | 1.47 | 6.25 | 8.94 | 0.00% | 17,486 | 30.4 | summary.json |
| router-opt-lag-c32 | 1 | `router-opt-lag-c32-r1` | 12,048 | 1.98 | 9.67 | 13.76 | 0.00% | 12,048 | 33.7 | summary.json |
| router-opt-lag-c32 | 2 | `router-opt-lag-c32-r2` | 15,705 | 1.55 | 7.20 | 9.97 | 0.00% | 15,705 | 31.0 | summary.json |
| router-opt-lag-c32 | 3 | `router-opt-lag-c32-r3` | 15,777 | 1.54 | 7.09 | 9.52 | 0.00% | 15,777 | 30.7 | summary.json |
| router-opt-lag-c32 | 4 | `router-opt-lag-c32-r4` | 16,099 | 1.50 | 7.00 | 9.44 | 0.00% | 16,099 | 31.5 | summary.json |
| router-opt-lag-c32 | 5 | `router-opt-lag-c32-r5` | 15,715 | 1.54 | 7.27 | 10.18 | 0.00% | 15,715 | 30.5 | summary.json |

## 5. 图表

### 5.1 QPS 与错误率对比（左：QPS；右：错误率）

![QPS 与错误率对比（左：QPS；右：错误率）](charts/b_01_qps_errors.png)

### 5.2 Leader 节点 CPU 使用率（pidstat Average %CPU）

![Leader 节点 CPU 使用率（pidstat Average %CPU）](charts/b_02_leader_cpu.png)

### 5.3 读延迟分位对比（对数纵轴）

![读延迟分位对比（对数纵轴）](charts/b_03_latency_quantiles.png)

### 5.4 路由器副本命中分布

![路由器副本命中分布](charts/b_04_router_stats.png)

---

由 `scripts/w4_analyze.py` v1.0 生成于 2026-12-27T04:35:20+08:00。
