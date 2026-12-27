# CLIENT TRACKING 混合连接唯一 reader 收口（2026-12-27）

## 1. 范围与结论

修复 RESP3 `CLIENT TRACKING` 接收方在同一连接进入 Pub/Sub 或 MONITOR 后，
旧 tracking reader 与后续命令循环之间的所有权断裂。修复后，tracking 启动的
`connectionCommandReader` 贯穿普通命令、Pub/Sub、MONITOR 整个连接生命周期；
模式切换只交接事件处理，不再创建第二个 `bufio.Reader` 消费者，同时继续投递
`invalidate` 推送。

本工作包未发版、未部署；线上仍为 v8.65.0。

## 2. Redis 8.2.1 语义探针

本机 Redis 8.2.1（端口 6410）raw-RESP 探针确认：

- `HELLO 3` + `CLIENT TRACKING ON BCAST` + `SUBSCRIBE` 后，其他连接写入与发布消息，
  同一连接可收到 `>invalidate` 与 `>message`，顺序允许交错；
- tracking + MONITOR 可同时收到 MONITOR simple-string 行与 `>invalidate`；
- 推送可以先于下一条命令响应，因此测试不能假设“先响应、后推送”的固定帧序；
- Pub/Sub 中 RESET 返回 `+RESET`、退订并保持连接可用。

## 3. Pre-fix 判别证据

新增 `internal/server/tracking_loop_test.go` 两个真实 TCP/RESP3 用例，旧实现
（`1fda084` 对应代码）在 118 以 `go test -race -count=1` 运行，双双失败：

| 用例 | 旧实现失败证据 |
|---|---|
| `TestTrackingLoopPubSubMixedMode` | 订阅连接被关闭，`PUBLISH` 返回 `:0`（预期 `:1`） |
| `TestTrackingLoopMonitorMixedMode` | MONITOR 后读取混合帧直接 `EOF` |

根因分两层：

1. `runTrackingLoop` 遇到 `subscriber != nil` / `monitoring` 后返回，主循环在 tracking
   仍开启时直接结束连接；
2. 若继续走 Pub/Sub/MONITOR 循环，它们会各自基于同一 reader/conn 再启动读取 goroutine，
   与旧 tracking reader 竞争，可能吞掉后续命令。单纯切循环还会停止消费 `trackingOut`，
   丢失失效推送。

## 4. 实现

- `internal/server/connection_command_reader.go`：新增唯一异步命令读取流；
  创建者持有并 Close `done`，`commands/errors` 以只读 channel 交接；
- `internal/server/tracking_loop.go`：返回显式 `replicationOwned`；OFF 后继续处理普通命令，
  进入 Pub/Sub/MONITOR 时传递原 `cmdCh/errCh/trackingOut`，不再退回主读取循环；
- `internal/server/pubsub_lifecycle.go`：Pub/Sub 与 MONITOR options 支持复用既有命令流，
  只有 `Commands == nil` 才创建 reader；两个事件循环都增加 invalidate case；
- `internal/server/handler_core.go`：tracking 分支直接返回其连接所有权结果，
  不再根据 tracking 标志猜测是否应退回主循环；
- 提取 `writePubSubCommandResponse`，保持非测试长函数不超过 150 行。

## 5. Post-fix 验证（118 编译容器，全部 `-race`）

| 门禁 | 结果 |
|---|---|
| 两个混合模式用例，post-fix 定向 | PASS，1.157s |
| 两个混合模式用例，`-count=20` | PASS，3.775s |
| `internal/server` 全包，`-count=1` | PASS，32.056s |
| tracking/PubSub/MONITOR/PubSub 生命周期相关 `cmd/integration` | PASS，16.324s |
| gofmt / 生产 lint / 测试 lint | 无格式输出；均 0 issues |
| `go fix -diff ./...` / `go vet ./...` | 无 diff / PASS |
| `go tool govulncheck ./...` | No vulnerabilities found |

测试覆盖：

- Pub/Sub：SUBSCRIBE、SET 触发 invalidate、PUBLISH 触发 message、TRACKING OFF、PING、
  UNSUBSCRIBE、重新 SUBSCRIBE、RESET 后 PING；
- MONITOR：SET 同时触发 invalidate 与 MONITOR 行、PING、QUIT + EOF；
- RESP3 解析允许 push 与普通响应交错，不要求固定帧序。

## 6. 边界

- 本工作包覆盖 tracking → Pub/Sub 与 tracking → MONITOR 两条路径；不改变 RESP2 受限
  Pub/Sub 命令矩阵，也不新增三重模式（tracking + Pub/Sub + MONITOR）语义声明。
- MONITOR 命令集仍保持既有 `PING / QUIT` 子集；Redis 8.2.1 的 MONITOR 内 RESET 语义不在
  本次 reader 所有权修复中扩展。
- 普通非 tracking 连接的主循环快路径不变。
