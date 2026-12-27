# rqroute — 进程内 rqlite 读取路由原型

`rqroute` 把 B 路线独立代理中的读取路由策略实现为一个 Go `http.RoundTripper`。Go 调用方在自己的进程里直接连接 rqlite 节点和只读副本，省掉 `client → rqrouter → rqlite` 的额外 HTTP 服务端与转发跳数。独立代理 [rqrouter.go](../rqrouter.go) 保持不变，继续作为非 Go 客户端的兼容入口。

该目录是 P1-1 原型实现与开发性实测的代码，不改变既有 `正式`、`正式_c32` 数据。

## 使用方式

```go
route, err := rqroute.New(rqroute.Config{
	Leader:          "127.0.0.1:4001",
	Replicas:        []string{"127.0.0.1:4007", "127.0.0.1:4009"},
	LagThreshold:    200,
	PollInterval:    300 * time.Millisecond,
	PollTimeout:     800 * time.Millisecond,
	Cooldown:        3 * time.Second,
	ReplicaTimeout:  250 * time.Millisecond,
})
if err != nil { /* handle */ }
defer route.Close()

ctx, cancel := context.WithTimeout(context.Background(), time.Second)
defer cancel()
route.PollNow(ctx) // 可选：开始敏感流量前同步完成第一轮健康/lag 探测

client := &http.Client{Transport: route, Timeout: 60 * time.Second}
resp, err := client.Get("http://rqlite.local/db/query?level=none&freshness=1s&q=SELECT+1")
```

调用方 URL 中的主机名只是占位；`RoundTrip` 会把 scheme/host 改写为实际选中的节点，保留路径、查询、请求头和调用方 context。正常的 `http.Client` 重定向、Cookie 等能力由客户端自身继续处理。

## 路由与回退语义

- 只有 `GET`/`HEAD`/`POST /db/query` 且第一个 `level` 参数为 `none` 或 `auto` 的请求允许下沉副本；`weak`、`strong`、`linearizable`、缺省 level、写请求和其他路径全部直走 Leader。
- 后台每 `PollInterval` 并发探测 Leader 与副本的 `/status`。副本必须同时满足：最近一次探测健康、已过 `BlockedUntil`、`applied_index != 0`、`leader_commit - applied_index <= LagThreshold`。在合格副本中选择 lag 最小者，lag 相同时轮转。
- 选中副本后，为本次尝试施加独立的 `ReplicaTimeout`（0 表示关闭），并把完整响应读入有界内存缓冲后才交给上层。若响应头或响应体读取超时，尚未向调用方暴露任何字节，因此可以安全回退 Leader 一次。
- 传输错误、超时、HTTP 502/503/504，以及 2xx 顶层 `error`/`error_v2` 命中可重试语义（如 `stale read`、`not leader`、`leadership lost`、`i/o timeout`、`not ready`）时，标记副本失败并进入冷却，然后回退 Leader 一次。
- SQL 错误（`results[].error`，如 `no such table`）、4xx 和其他非重试状态原样返回，不重试、不冷却。
- 调用方取消或自己的 deadline 到期时返回对应的 context 错误，不标记副本失败、不冷却、不重放。
- 可重放的 `POST` 请求通过 `Request.GetBody` 重放；没有 `GetBody` 的请求体会在首次副本尝试前按 `MaxRequestBytes` 缓冲一次。仅 Leader 使用的非安全请求不预读请求体。
- `MaxResponseBytes` 默认 64 MiB，`MaxRequestBytes` 默认 8 MiB。超过响应上限是本地策略错误，不会重试或把健康副本打入冷却。

`Stats()` 返回与独立代理同名的核心计数：`total`、`leader_hits`、`replica_hits`、`fallbacks`、`errors`、`client_errors`、`client_cancels`、`replica_timeouts`、`successful_fallbacks`、`replica_status_errors`、`replica_semantic_errors` 以及每个副本的 attempts/errors/successes/cooldown。`fallbacks` 沿用代理口径，包含“没有合格副本而直接走 Leader”和“副本失败后回退”；`errors` 包含已恢复的副本错误，`client_errors` 才是最终失败的 `RoundTrip` 数。当前 `successful_fallbacks` 按最终 Leader 响应为 2xx 计数；即使 Leader 自己返回 2xx 顶层语义错误，该计数也不解析 Leader 响应体，这是与代理一致的观测边界。

## 与原代理保持一致的边界

- 首版只实现 `proxy-fast` 对应的单次扫描选择，没有保留旧的多分配选择器或 `pprof` 接口。lag/健康/冷却/超时/重试分类与 P0 最终代理相同。
- `inFlight` 只观测，不参与选择。
- Leader `/status` 探测失败仍沿用旧 `leaderCommit`，尚未加入 `leader_commit_age` 或 fail-closed；这属于后续 P2 保护。
- 尚未做 `freshness_strict` 的客户端负载、A+B 联合写入或自适应超时/冷却。原型中的 `rqloadrt -freshness-strict` 只提供开关，不表示已完成严格新鲜度实验。
- 缓冲副本响应会多一次内存拷贝，这是保留“响应体读到一半超时仍可回退”性质的代价。Leader 直走或失败后的 Leader 重试直接返回流式响应体。

## 构建、测试与对照

在本目录执行：

```bash
go vet ./...
go test -count=1 ./...
go test -race -count=1 ./...
go build -o /tmp/rqloadrt ./cmd/rqloadrt
```

或从 `后续优化版本/` 执行 `sudo bash 运行脚本/00_prepare.sh`，它会构建现有两个路由器、`rqload`、`rqloadrt`，同时运行旧代理 7 个测试与 `rqroute` 的测试、vet、race。

实现文件：

- `transport.go`：配置、轮询、状态、选择、超时/回退、缓冲体、请求体重放和统计；
- `policy.go`：安全读过滤与可重试响应分类；
- `transport_test.go`、`polling_concurrency_test.go`：行为与竞态边界；
- `benchmark_test.go`：真实 loopback HTTP 服务的串行吞吐/分配基准；
- `cmd/rqloadrt/main.go`：与原 `rqload -mode read` 同口径的只读闭并发压测入口。

真实五节点对照使用 `运行脚本/19_b_inproc_compare.sh`，真实 Raft 分区语义回退使用 `20_b_inproc_partition.sh`。原始产物在 `优化版本/结果/进程内路由原型/`（初评开发性批次），分析与结论见工作区 `B路线优化评估/P1-1_进程内路由/评估报告.md`。

2026-12-27 晚在宿主安静窗口又以 `DUR=20s WARM=2s` 完成两批独立的 c=32 稳定复测，原始产物在 `优化版本/结果/进程内路由原型_稳定复测{,_第二批}/`。最终口径：c=8 约九成 native（原开发性批次配对中位 89.9%）；c=32 第二批配对中位 80.2%、两批合并 10 轮 79.4%，健康与 SIGSTOP 均零最终错误，SIGSTOP 10 轮中 8 轮真触发 32 次超时回退、最大延迟 ≤269 ms。详见工作区 `B路线优化评估/P1-1_进程内路由/稳定复测分析/稳定复测评估.md`。
