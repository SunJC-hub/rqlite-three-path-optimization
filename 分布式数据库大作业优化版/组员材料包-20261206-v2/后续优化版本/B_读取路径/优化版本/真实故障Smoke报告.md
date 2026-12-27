# B 路线 P0 真实故障 Smoke 报告

日期：2026-12-27（04:39–04:42 +08:00）
范围：P0 补丁合入后的真实五节点 rqlite 10.8.1 集群；**小样本 smoke，不是正式 5 轮统计**。

关联文件：

- 最终实现：[代码/rqrouter.go](代码/rqrouter.go)；P0 前版本（仅对照）：[代码/rqrouter.pre_p0.go](代码/rqrouter.pre_p0.go)
- 新增测试：[代码/rqrouter_edge_test.go](代码/rqrouter_edge_test.go)
- 复现脚本：[脚本/16_b_fault_smoke.sh](脚本/16_b_fault_smoke.sh)、[脚本/使用说明.md](脚本/使用说明.md)
- 原始证据：[结果/真实故障Smoke](结果/真实故障Smoke)、环境说明：[结果/真实故障Smoke/_environment-baseline.txt](结果/真实故障Smoke/_environment-baseline.txt)

## 1. 结论（先看）

1. **P0 的核心修复在真实集群上得到验证**：让 node4 的 Raft 4008 端口被 `tc` 丢弃、HTTP 4007 仍可达并通过 `freshness=1s` 检查时，node4 真实返回 `HTTP 200 {"results":[],"error":"stale read"}`。  
   - P0 前优化版（preP0）：**42,859 / 100,884 次读被计为客户端错误（42.5%）**；路由器 stats 中 `errors=0`、`fallbacks=0`，即完全没意识到失败。  
   - P0 最终版（candidate）：**0 / 91,797 错误**；`replica_semantic_errors=15`、`fallbacks=15`、`successful_fallbacks=15`、`client_errors=0`，全部语义失败都回退 Leader 成功。  
   - 这是本次最有说服力的结果：不是单元测试 mock，而是真实 rqlite 的 HTTP 200 stale-read 响应。
2. **运行中 `kill -9 node4` 两轮均 0 客户端错误**：两轮 router 均记录 `errors=8`、`fallbacks=8`、`successful_fallbacks=8`；node4 被标记不健康；两轮重启 RTO 分别约 449 ms / 444 ms。说明在途/连接断开错误确实走到了回退路径。
3. **SIGSTOP 两轮均 0 客户端错误，但两轮走了不同路径**：r2 复现了原正式的 8 次 250 ms 超时 → 8 次成功回退，`read.max=253.3 ms`；r1 的注入窗口内没有在途读命中（`timeouts=0`、`errors=0`），整轮只记录了 node4 的探测失败/冷却（`cooldown_entries=14`），所以 r1 验证的是“无在途命中 + 0 错误”，**不能算 250 ms 超时路径的又一次验证**。这属于 smoke 小样本的正常波动，已如实标注。
4. **SQL 错误不被误判**：两个版本的 SQL 探针均通过：4/4 次 `no such table` 以 HTTP 200 + `results[0].error` 原样透传；`fallbacks`、`errors`、`successful_fallbacks`、副本错误数均不变，副本保持健康；candidate 的 `replica_semantic_errors=0`、`replica_status_errors=0`。说明“顶层 error 才算代理/语义失败、SQL 错误不重试”的分类有效。
5. **503 与客户端取消**：本次真实集群未自然触发 503；客户端取消需要精确控制慢响应时序。这两个路径由新增单元测试覆盖（`TestRetryable503FallsBack`、`TestClientCancelDoesNotPoisonReplica`），**不在本报告的 real-cluster 证据范围**，不混写。

## 2. 环境与可解释性边界

- 本次运行在当前 WSL 会话。当前 `/data` 落在 ext4（非原正式实验的 SSD VHD），实测 fsync 中位约 50 ms；在 `/data` 首轮试跑时写吞吐只有约 35 stmt/s，明显失真。因此 smoke 改用 `/dev/shm/rqlite-b-smoke`（tmpfs）跑集群，写吞吐约 **3.45–3.70k 条/s**（tmpfs），与原正式 1.5–1.9k 条/s 不同。
- **当前会话的宿主/WSL 噪声很大**：同一 tmpfs 配置下，04:20 原生 native-rr 直读只有 **2.7k QPS、p99 47 ms**；04:44 再测恢复到 **14.5k QPS、p99 2.26 ms**；原正式是 **20.5k、p99 1.34 ms**。同一环境两次原生基线都能差 5 倍。
- 因此：
  - **不要把本报告/smoke 的绝对 QPS、p99 与正式 5 轮表混比**，也不要用它更新正式优化数据；
  - 本报告只使用**路径级、计数级、语义级**证据：客户端错误数、router 的 timeout/fallback/semantic/status 计数、真实响应体、是否发生回退；
  - 环境对照详见 `结果/真实故障Smoke/_environment-baseline.txt`。
- 正式 5 轮结果仍是 P0 之前的优化版；P0 不改超时/冷却/选择逻辑，只在失败路径加语义分类、取消保护和一个 `bytes.Contains` 快路径；P0 合入后**没有重跑正式 5 轮**。本 smoke 不替代正式统计，只回答“P0 在真实 rqlite 上是否按预期工作”。

## 3. 实验配置

- 集群：3 投票节点（HTTP 4001/4003/4005，Raft 4002/4004/4006）+ 2 只读副本（4007/4009，Raft 4008/4010），rqlite 10.8.1（commit unknown, go1.27.4），每场景新集群 + 预载 20k orders + 快照。
- 路由器：`rqrouter-candidate`（最终版）或 `rqrouter-preP0`（仅分区对照），参数 `-lag-threshold 200 -poll-interval 300ms -cooldown 3s -proxy-fast=true -replica-timeout 250ms`。
- 读负载：`rqload -mode read -addr 127.0.0.1:5001 -concurrency 8 -level none -freshness 1s -rows 20000`；SIGSTOP/kill 场景同时有 `-mode write -addr 4001 -batch 8 -concurrency 1` 写干扰；partition 场景**无写**，确保 node4 的 entries lag 不先触发 200 过滤，从而真正测到语义层。
- 构建哈希（本次）：candidate `23d5530b…`，preP0 `4277e106…`，original `1e2a7f92…`，rqload `6b9c3f3b…`；见 `结果/真实故障Smoke/_build-info.txt`。

## 4. 结果

### 4.1 运行中 `kill -9`（midkill）

| 轮 | 读请求 / 错误 | 读 QPS* | p99（ms）* | max（ms）* | Router errors / fallbacks / ok | node4 healthy | 重启 RTO |
|---|---:|---:|---:|---:|---|---|---:|
| r1 | 91,711 / **0** | 5,094.7 | 5.93 | 45.17 | 8 / 8 / 8 | false | 449 ms |
| r2 | 96,737 / **0** | 5,373.5 | 5.54 | 27.45 | 8 / 8 / 8 | false | 444 ms |

\* 绝对性能受环境噪声影响，仅记录，不用于正式比较。

- 两轮写干扰均 0 错误，写吞吐约 3.48k / 3.70k 条/s。
- `kill -9` 分别在约 5.02 s 注入；node4 的请求失败被捕获后回退 Leader，成功回退计数与请求错误数一致（8/8）。
- 该场景验证了“运行中硬故障”的在途/连接错误回退；原正式 `router-opt-fault` 是**负载开始前已 kill**，不能代替这个场景。

### 4.2 SIGSTOP 5 秒（回归检查）

| 轮 | 读请求 / 错误 | 读 QPS* | p99（ms）* | max（ms）* | timeouts / fallbacks / ok | 说明 |
|---|---:|---:|---:|---:|---|---|
| r1 | 93,854 / **0** | 5,212.8 | 5.71 | 35.23 | 0 / 0 / 0 | 注入窗口内无在途读命中；整轮 cooldown_entries=14 来自 node4 探测失败；验证 0 错误与恢复 |
| r2 | 92,094 / **0** | 5,115.9 | 5.79 | **253.27** | **8 / 8 / 8** | 复现原正式的 250 ms 超时 → Leader 重试路径；max 与正式 260.5/258.1 ms 量级一致 |

- 两轮 `client_errors=0`、写错误 0。
- r2 的 `read.max=253.3 ms` 与 250 ms deadline 对齐，说明 P0 改动没有破坏短超时路径。
- r1 的“无 timeout”并非故障注入失败（node4 的 poll 失败导致 `cooldown_entries=14`，且恢复后 healthy=true），但从计数上不能区分“注入前已被冷却”还是“注入窗口内恰好没有在途读”；如实保留，不把它当成超时回退证据。

### 4.3 Raft 分区 → 真实 `stale read`（P0 关键对照）

**故障注入**：在读负载启动约 2 s 后，用 `tc` 在 loopback 上丢弃 node4 的 Raft 4008 端口（`dport`/`sport` 双向），HTTP 4007 保持不变；实机直接探测确认：

```text
node 4007, level=none&freshness=1s          -> HTTP 200 {"results":[],"error":"stale read"}
node 4007, level=none&freshness=1s&freshness_strict -> HTTP 200 {"results":[],"error":"stale read"}
node 4009, level=none&freshness=1s          -> HTTP 200 {"results":[{"values":[[20000]]}]}
```

（证据：`partition-preP0/partition-direct-probe.txt`、`partition-candidate/partition-direct-probe.txt`。）

| 版本 | 读请求 / 错误 | 成功请求 | 错误率 | 成功请求/s* | Router errors / fallbacks / ok / semantic | 说明 |
|---|---:|---:|---:|---:|---|---|
| **preP0（P0 前）** | 100,884 / **42,859** | 58,025 | **42.48%** | 4,463 /s | 0 / 0 / 0 / — | 把 HTTP 200 stale read 当成功透传；副本仍 healthy=true；未回退/未冷却 |
| **candidate（P0 后）** | 91,797 / **0** | 91,797 | **0%** | 7,060 /s | **15 / 15 / 15 / 15** | 每次语义失败都标记失败、冷却并回退 Leader；node4 仍 HTTP 健康但被 blocked |

\* 两次运行同一时段但单轮、环境噪声大；成功请求/s 仅作描述性对照，不作为正式吞吐结论，也不由它与原 5 轮表格比较。

- preP0 的 `router-stats.json`：`errors=0`、`fallbacks=0`、`successful_fallbacks=0`，两个副本 `attempts=54,350` 各半；这与“读出 42.5% 客户端错误但路由器完全无感”一致。
- candidate：`replica_semantic_errors=15`、`fallbacks=15`、`successful_fallbacks=15`、`client_errors=0`、`replica_status_errors=0`、`replica_timeouts=0`；node4 `healthy=true`（HTTP/status 探测成功）但 `blocked_until` 在未来——这正说明语义失败必须单独识别，单靠 `/status` 健康探测摘不掉它。
- candidate 的 max 仅 14.5 ms（没有走 250 ms 超时）；错误是即时 `stale read` 响应触发的语义回退，路径与 P0 设计一致。
- 该场景直接验证了报告第 3 节 P0-1 的核心论断；preP0 的失败率 42.5% 也说明若只做传输层回退，网络分区/副本失联场景仍会大量失败。

### 4.4 SQL 错误透传探针

- 在 partition 注入前，对同一 router 发送 4 次 `SELECT * FROM definitely_missing_smoke_table`；真实 rqlite 返回 HTTP 200 + `results[0].error`（含 `error_v2` 嵌套）。
- 两个版本均 `sql-probe.json: ok=true`：
  - 4/4 响应携带 `no such table`；
  - `fallbacks`、`errors`、`successful_fallbacks`、副本 `errors` 前后不变；
  - 两个副本保持 healthy，且 4 次查询确实走了副本（attempts 增加）；
  - candidate 的 `replica_semantic_errors=0`、`replica_status_errors=0`。
- 这证明新增的“2xx 顶层 error 才重试”的分类不会把 SQL 查询错误当成副本故障重试/冷却。

## 5. 单元测试与边界（不冒充真实集群）

2026-12-27 在 WSL2 go1.27.4 下，对最终 [代码/rqrouter.go](代码/rqrouter.go) 运行：

- 原 3 个测试 + 新增 4 个边界测试：**7/7 PASS**；
- `go test -tags rqrouter -race`：PASS；
- `go vet -tags rqrouter`：PASS；
- 新增测试覆盖：
  1. HTTP 200 `{"results":{},"error":"stale read"}` → 回退 Leader、semantic 计数 +1；
  2. HTTP 503 → 回退 Leader、status 计数 +1；
  3. 客户端取消 → 不标记副本失败、不冷却、不回退、返回 499；
  4. SQL 错误（`results[].error`）→ 原样透传、不重试、不冷却。

这 4 个测试在 P0 前代码上为 3 FAIL + 1 PASS（SQL 透传原本就是对的）；P0 后 7/7 PASS。完整命令与输出见 [脚本/使用说明.md](脚本/使用说明.md) 与评估目录 `B路线优化评估/证据/`。

## 6. 不能从本次 smoke 得出的结论

- 不能把 smoke 的 QPS/p99 当作 P0 后的正式性能结果；正式 5 轮没有重跑，且当前环境绝对性能显著漂移。
- 不能声称“所有故障场景 0 错误”：本次只验证了单副本 SIGSTOP、单副本运行中 kill、单副本 Raft 分区；未测双副本同时失效、Leader 失效/切换、真实 503、客户端取消真实流量、慢查询/大结果集。
- 不能声称 503 已在真实 rqlite 上验证：真实集群未自然触发 503，503 回退由单元测试覆盖。
- 不能由单轮 partition 的成功请求/s 推导“P0 提升了吞吐”：preP0/candidate 各自 n=1，且环境噪声大；正式结论仍需独立、轮换顺序、CPU 可比的复跑。

## 7. 复现

先构建（会编译最终版、preP0、跑单测）：

```bash
cd "/mnt/d/大作业/分布式数据库大作业/分布式数据库大作业优化版/组员材料包-20261206-v2/后续优化版本"
sudo bash 运行脚本/00_prepare.sh
```

再运行 smoke：

```bash
sudo bash 运行脚本/16_b_fault_smoke.sh
# 或单独场景：sigstop / midkill / partition
```

- 默认输出 `B_读取路径/优化版本/结果/真实故障Smoke/`；本次交付的就是该目录。
- 默认 ROOT 为 `/dev/shm/rqlite-b-smoke`；若 `ROOT=/data/...` 覆盖，请先确认磁盘 fsync 性能。正式数据根见 `脚本/使用说明.md`。
- 原始产物：`_build-info.txt`、`_runs.txt`、`_summary.csv`、`_environment-baseline.txt`、各场景 `read.json`/`write.json`/`router-stats.json`/`env.json`/`fault.json`、分区 `partition-direct-probe.txt`、`sql-probe.json`、`sql-error-responses.txt`。
