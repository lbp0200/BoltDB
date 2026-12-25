# R2：新能力端到端客户端回归（三语言套件 + 真实 RESP3 推送）报告

> 日期：2026-12-25　基线 HEAD `d703a08`（C1–C3 已推送、未发版）
> 范围：`docs/plans/remaining-roadmap.md` **R2a/R2b/R2c**（测试工程 + 暴露缺陷修复；不含发版）
> 结论：三套客户端兼容套件全绿，顺带修复 2 处由真实客户端 RESP2/RESP3 解析暴露的协议缺陷。

## 1. 套件结果（真实客户端，真实退出码）

| 套件 | 结果 | 新增覆盖 |
|---|---|---|
| `scripts/redis_py_compat.py`（redis-py 6.4.0） | **355 PASS / 0 FAIL**（exit 0） | R2a REST/配置/Lua，R2b RESP3 Connection 解析器 + 缓存失效全模式 |
| `scripts/redis_node_compat.mjs`（node-redis 5.12.1） | **222 PASS / 0 FAIL**（exit 0） | R2a REST/配置/Lua，R2b RESP3 `emitInvalidate` 事件（含 REDIRECT） |
| `scripts/redis_cli_compat.sh`（redis-cli 8.x） | **150 PASS / 0 FAIL**（exit 0） | R2a REST/配置/Lua |

执行方式：各脚本自行 `go build` 临时二进制并启动独立实例（不影响生产/不碰 2.16）。
修复前判别：`TestLuaNilRESP2RESP3`、`TestTrackingModeToggleAndOptIn` 均 **pre-fix 红**
（RESP2 收到 `*proto.Null` 而非 nil bulk；TRACKING OFF 后下一条 PING 读超时
`read tcp ... i/o timeout`），修复后转绿。

## 2. R2a：maxmemory / save / appendonly / Lua（套件新增）

三套件均覆盖：
- `save` 默认值 `3600 1 300 100 60 10000`、`CONFIG SET save` 规范化（`900 1`）、非法值
  `Invalid save parameters` 且不改变生效值；
- `appendonly yes` 明确拒绝（`not supported`），仍为 `no`；
- `SAVE` / `BGSAVE` / `LASTSAVE` 与 INFO persistence 七字段（changes/in_progress/lastsave/
  status/last_time/current_time/saves）；
- `maxmemory 1` + 默认 `noeviction`：写命令 OOM（redis-py 为 `OutOfMemoryError`，node 为
  `OOM command not allowed`，CLI 为同文案），`GET`/`DEL` 放行，重置后写恢复；
- Lua：`EVAL` 整数/字符串/false/nil/缺失 GET、KEYS/ARGV、`redis.call SET/GET`、
  `SCRIPT LOAD/EXISTS`、`EVALSHA`、`FUNCTION LOAD/LIST`、`FCALL`。

**暴露并修复缺陷（Lua RESP2 Null）**：`luaToRESP` 无条件返回 `*proto.Null`（RESP3 `_`），
RESP2 客户端收到非法帧（redis-py 解析报 `InvalidResponse: Protocol Error: b'_'`）。
修复：`luaToRESP(l, v, respVersion)`，false/nil 用 `nilBulkString(respVersion)`（RESP2 `$-1`、
RESP3 `_`），数组内元素与 `FUNCTION LIST` description 同样按协议版本；单测
`TestLuaNilRESP2RESP3`（RESP2/RESP3 及数组内元素）。

## 3. R2b：真实 RESP3 CLIENT TRACKING 推送

- **redis-py**：`redis.connection.Connection(protocol=3)` + RESP3 解析器
  `set_invalidation_push_handler`（真实库解析 push 帧）；验证 ON→OFF→PING 模式切换、
  默认读写失效、TTL 过期（SET PX 1000）失效、BCAST+NOLOOP（自己的写不推/他人写推）、
  OPTIN（无 CACHING YES 不追踪/CACHING YES 追踪）、REDIRECT（GETREDIR 与目标连接收到推送/
  源不收到）、`TRACKINGINFO` flags、INFO clients `tracking_clients>0` 与 INFO stats
  `tracking_total_keys/items/prefixes`、`tracking_backpressure_closed`、`tracking_table_evictions`。
- **node-redis**：`RESP: 3, emitInvalidate: true` 真实客户端事件（含 TRACKINGINFO flags、
  TTL 过期、BCAST NOLOOP、OPTIN、REDIRECT 目标事件、INFO 指标）。
- **副本 apply 失效**：由 Go 集成测试 `TestClientTrackingReplicaLiveInvalidation`
  （主节点 SET/DEL 经复制 apply 到副本，RESP3 客户端收 invalidate）覆盖；本轮 118 重新通过。

**暴露并修复缺陷（tracking loop 模式切换吞命令）**：`runTrackingLoop` 在
`CLIENT TRACKING OFF`（以及进入 pubsub/monitor）后返回主循环，但该 loop 创建的独立 reader
goroutine 仍阻塞在同一个 `bufio.Reader` 上；主循环与原 reader 并发抢读，后续命令被孤儿
reader 吞进已关闭 done 通道，表现为真实客户端 OFF 后下一条命令超时/挂起。
修复：TRACKING OFF 后不退出 tracking loop（继续由本 loop 处理命令；仅 pubsub/monitor/
关闭时退出），响应写出统一经 `writeCommandResponses`（保留 `NoReplySignal`/`MultiResponse`/
`CLIENT REPLY OFF` 语义），closingFlag 检查后退出。集成判别
`TestTrackingModeToggleAndOptIn` pre-fix 超时红 → 修复后绿（含模式切换周期、OPTIN、
BCAST NOLOOP、INFO 分片指标）。
**已知边界**：进入 pubsub/monitor 的退出路径沿用原实现（本轮未覆盖、未改），后续如涉及
tracking+pubsub 混合连接应走统一 reader 收口。

**客户端缓存偏差声明**：redis-py 6.4 原生 `CacheConfig` 会校验 HELLO `server=="redis"` 且
版本 ≥7.4；BoltDB HELLO 保持 `server=boltdb`（既有声明），故本轮以 redis-py RESP3 解析器
显式断言 push 帧与指标，node-redis 用 `emitInvalidate` 事件；不修改 HELLO server 字段冒充 Redis。

## 4. R2c：端到端探针（既有集成 + 补强断言）

- 自动 BGSAVE 落盘：`cmd/integration/save_autosave_test.go` 断言 `save "1 1"` 后 RDB 文件
  出现、`rdb_saves/changes/in_progress/status` 正确（本轮回归通过）。
- 淘汰：`cmd/integration/maxmemory_eviction_test.go` 补充主节点 INFO stats `evicted_keys > 0`
  断言（原先仅注释说明），主从 key 集一致且副本 `evicted_keys:0`（118 回归通过）。
- 客户端驱逐：`cmd/integration/maxmemory_clients_test.go` 大缓冲 MULTI 连接被断（EOF）、
  普通客户端存活、`evicted_clients:1`、`mem_clients_normal/slaves`（本轮回归通过）。

**额外修复（TimeSeries RESP2 Null）**：真实 redis-py 套件执行 `TS.INFO` 时暴露
duplicatePolicy/sourceKey 在 RESP2 返回 `_`（RESP3 Null）导致 RESP2 解析失败；修复
`tsInfoRESP` 与 `tsLabels` 按 resp3 分支使用 `nilBulkString`/Null。`scripts/redis_py_compat.py`
的 `test_timeseries` 改用显式递增时间戳（避免同毫秒 `TS.ADD *` 触发 BLOCK duplicate
导致 `TS.INFO` 被跳过），新增单测 `TestTSInfoRESP2NullFields`（RESP2 nil bulk / RESP3 Null）。

## 5. 118 验证与静态门禁

- `go test -race ./internal/server/` 全包 PASS。
- `cmd/integration` 目标回归 PASS：`TestTrackingModeToggleAndOptIn`、
  `TestClientTrackingReplicaLiveInvalidation`、`TestLua*`、`TestTimeSeries*`、
  `TestMaxmemoryEviction*`、`TestMaxmemoryClients*`、`TestSave*`、`TestConfigGet/Set`、
  `TestCommandCompleteness`。
- `go test -race ./internal/replication/` PASS；复制回归三件套 PASS；
  `TestReplicationMasterSlaveBasic/DEL`、`TestGracefulShutdown`、`TestShutdownWithReplication` PASS。
- `gofmt -l .` 空；`golangci-lint run ./...` 0；`golangci-lint run -c .golangci-test.yml ./...` 0；
  `go fix -diff ./...` 0；`go vet ./...` 0。

## 6. 变更文件

- 代码修复：`internal/server/lua_sandbox.go`、`lua_commands.go`、`lua_function.go`、
  `internal/server/tracking_loop.go`、`internal/server/timeseries_commands.go`。
- 测试：`internal/server/lua_resp2_test.go`（并更新 `lua_commands_test.go` 旧 RESP2 预期）、
  `internal/server/resp2_null_test.go`、`cmd/integration/tracking_mode_toggle_test.go`、
  `cmd/integration/maxmemory_eviction_test.go`。
- 客户端套件：`scripts/redis_py_compat.py`、`scripts/redis_node_compat.mjs`、
  `scripts/redis_cli_compat.sh`。
