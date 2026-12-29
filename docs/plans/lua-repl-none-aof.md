# Lua `REPL_NONE` / `REPL_AOF` 执行方案（2026-12-29）

> 状态：已实现并完成验收（未发版；验收报告
> `docs/audits/lua-repl-none-aof-2026-12-29.md`）。
> 当前实现（`internal/server/lua_sandbox.go`）对 `REPL_NONE`/`REPL_AOF` 返回
> `ERR REPL_NONE and REPL_AOF are not supported by BoltDB`；本工作包把它们升级为
> 可验证的 local-only effects 语义。

## 1. Redis 8.2.1 探针结论

本机 Redis 8.2.1 主从（`appendonly no`）实测：

| 场景 | master | replica |
|---|---|---|
| `set_repl(REPL_NONE); SET k v` | `v` | 无 key |
| `set_repl(REPL_AOF); SET k v` | `v` | 无 key |
| `set_repl(REPL_ALL); SET k v` | `v` | `v` |
| 默认（未调用 `set_repl`）脚本写入 | `v` | `v`（每个脚本默认重置为 ALL） |
| `set_repl(NONE); SET a 1; set_repl(REPLICA); SET b 2` | a=1,b=2 | 仅 b=2 |
| `set_repl(NONE); SET a 1; set_repl(ALL); SET b 2` | a=1,b=2 | 仅 b=2 |
| `set_repl(NONE); FLUSHDB; SET local 1` | seed 删除、local=1 | seed 保留、local 无 |
| `set_repl(NONE); SET a 1; replicate_commands(); SET b 2` | a=1,b=2 | 两者均无（**不重置** repl mode） |
| `set_repl(99)` | `ERR Invalid replication flags. Use REPL_AOF, REPL_REPLICA, REPL_ALL or REPL_NONE.` | — |
| `EVAL_RO` 内 `set_repl(REPL_NONE)` | 允许，返回 nil | — |

结论：

- `REPL_NONE=0` / `REPL_AOF=1` / `REPL_REPLICA=2` / `REPL_ALL=3`；`set_repl` 返回 nil，
  非法 flags 文案保持现状。
- **`REPL_AOF` 在 AOF 关闭时与 `REPL_NONE` 一样是 local-only**：本地数据变更，不发送到副本。
  BoltDB 没有 AOF（`appendonly yes` 明确拒绝），因此 `REPL_AOF` 接受并表现为 local-only；
  若未来实现 AOF，需重新评审该语义。
- **`replicate_commands()` 是 no-op（返回 1），不重置 `set_repl`**。当前 BoltDB 实现
  把它当成“恢复 REPL_ALL”，与 Redis 8.2.1 不符；本工作包一并修正，恢复复制需显式
  `set_repl(REPL_ALL)` 或 `set_repl(REPL_REPLICA)`。
- 模式按脚本调用重置为默认 ALL；脚本内可逐条切换模式。
- local-only `FLUSHDB` 只清空 master，不影响副本（BoltDB 的 FLUSHDB 会清空/重建
  REPLLOG，需专门验证并保持现有复制恢复边界）。

## 2. 目标与非目标

**目标**

1. `redis.set_repl(redis.REPL_NONE)` / `redis.set_repl(redis.REPL_AOF)` 不再报不支持；
   后续脚本写命令修改本地数据，但不对副本产生数据变更。
2. 保持 REPLLOG ts 域连续性：local-only 写提交在同事务写一条 `NOOP` 墓碑帧占住 ts，
   副本收到 NOOP 仅推进 `lastAppliedTS`/offset，不 apply、不触发 tracking 失效。
3. 不污染并发连接：local-only 作用域期间，其他连接/复制 apply 的写提交不得被误写成 NOOP。
4. `replicate_commands()` 对齐 Redis 8.2.1：返回 1 且不改变当前 repl mode。
5. 既有 ALL/REPLICA effects replication、tracking 失效、maxmemory 准入、RDB 快照和
   FULLRESYNC 行为不回归。

**非目标**

- 不实现 AOF 子系统；`appendonly yes` 仍明确拒绝；`REPL_AOF` 不创建任何 AOF 文件/缓冲。
- 不改变脚本原子互斥（`scriptMu`）和 `SCRIPT KILL` 语义；不实现脚本回滚。
- 不改变普通非脚本写命令的复制路径。

## 3. 实现设计

### 3.1 Store 层：local-only 提交与 NOOP 墓碑

在 `BotreonStore`（`internal/store/define.go` / `ts_source.go`）增加：

```go
replPolicyMu    sync.RWMutex   // 外部写 RLock；local-only 作用域 Lock
suppressReplLog atomic.Bool    // 仅 local-only 作用域为 true
```

导出给 server/replication 的协作方法：

- `BeginExternalReplWrite()` / `EndExternalReplWrite()`：普通外部写持 `replPolicyMu.RLock()`。
- `WithLocalOnlyReplication(fn func())`：持 `replPolicyMu.Lock()`，置 `suppressReplLog=true`，
  `defer` 复位并解锁后执行 `fn`（作用域内本 goroutine 的 store 写不再次拿锁，避免重入死锁）。
- `commitTS` / `commitTSLazy`：当 `suppressReplLog` 为 true 且本应有日志值（含 lazy 求值后
  非空）时，将 log 值替换为 `noopLogValue()`，仍与数据变更同事务写入并调用
  `noteReplLogCommit(ts)`；空 log 值语义保持不变；失败提交仍走 `writeNoopTombstone`。

为什么用 NOOP 而不是不写日志：`tsSource` 的 ts 连续性/feed 的 `verifyFeedTSContinuity`
要求每个已分配 ts 有日志键；不写会在下一次正常写后形成空洞，导致从侧断连/重连风暴。
NOOP 是既有墓碑协议（`feed_source.go` / `reconnect.go` 已跳过并推进水位），无需新增协议帧。

### 3.2 Handler/Server 层：作用域门与并发隔离

`BotreonStore` 的写策略门由所有可能写 store 的路径共同遵守：

| 路径 | 门策略 |
|---|---|
| 普通外部非脚本写命令 / `EXEC`（`processRequest`） | 从 `admitCommandMemory` 前到执行结束持 `RLock`；阻塞命令等待期间通过现有 `requestSnapshotFence.onBlockingWait` 同步释放/恢复（避免 BLPOP 等待阻塞 local-only 脚本） |
| `CONFIG`（可能触发 `maybeEvictForMemory` 删除） | 执行期间持 `RLock` |
| `EVAL`/`EVALSHA`/`FCALL`（含 `_RO`）的 admission | admission 期间持 `RLock`（防止淘汰删除撞上 local-only 作用域）；释放后再进入脚本，脚本内 local-only 写自行取 WLock |
| 脚本内 local-only 写命令（`redisCallCommon`） | `WithLocalOnlyReplication` 持 WLock 执行该命令；ALL/REPLICA 脚本写不取 WLock（`scriptMu` 已串行脚本，且无 local-only 作用域并存） |
| 复制 apply（`executeReplicatedCommand`） | `WriteCommand` 执行期间持 `RLock`，避免从节点本地脚本作用域误抑制 apply 日志 |
| 其它 metadata 写（`SaveReplID` 等空 log 值） | 不受 suppress 影响（空 log 不替换） |

实现落点：

- `internal/server/handler_core.go`：`processRequest` 的 gate 获取/释放与 `requestSnapshotFence`
  扩展；`EVAL/FCALL` admission gate；`CONFIG` gate。
- `internal/server/lua_sandbox.go`：
  - `set_repl` 接受 4 个常量；删除 unsupported 错误分支；非法值保持原错误文案。
  - 增加 `replicationMode()` / `replicationEffectsEnabled()` / `replicationLocalOnly()`；
    默认 ALL。
  - `redisCallCommon`：local-only 写命令在 `WithLocalOnlyReplication` 中执行；执行后不调用
    `propagateCommandResult`，但若 master 且响应非错误，调用
    `h.Replication.PropagateCommand(nil)` 唤醒 feed 发送 NOOP（保证副本水位/ACK 及时前进；
    FeedSlave 只读 REPLLOG，不会发送原命令）；ALL/REPLICA 路径保持原 `propagateCommandResult`。
  - `replicate_commands()` 改为仅返回 `1`，不再改 `replMode`/`replModeSet`。
- `internal/replication/psync.go`：`executeReplicatedCommand` 包裹
  `BeginExternalReplWrite/EndExternalReplWrite`。

### 3.3 语义细节

- 本地写入成功才可能产生 NOOP；命令失败/OOM/被拒绝不产生数据帧（按现有 `commitTS`
  失败语义）；脚本后续抛错不回滚已提交 local-only 写（Redis 行为）。
- local-only 写仍走 `executeCommandWithAdmission`：保留 maxmemory 准入、ACL、tracking 本地
  失效、`rdb_changes_since_last_save` 计数；不触发副本 apply 的 tracking 失效（NOOP 跳过）。
- local-only 写后若脚本继续 `set_repl(REPL_ALL)` 或下一脚本恢复默认 ALL，后续写正常生成
  数据帧并复制；同一 REPLLOG 流中 NOOP 与正常帧连续。
- FULLRESYNC 快照包含 master 当前数据（包括 local-only 写）；已有副本不会收到 local-only
  数据变更；副本断开后若触发 FULLRESYNC 会拿到 master 快照（与 Redis 一致，文档说明）。
- `FLUSHDB`/`FLUSHALL` 在 local-only 下本地清库并写 NOOP；需验证其清库后 REPLLOG 重建
  路径不破坏后续复制（若现有 FLUSHDB 清空 REPLLOG 导致已有副本必然 FULLRESYNC，需在测试
  中明确并记录边界，不新增协议）。
- 阻塞命令在脚本内 `state.inExec=true` 已走立即返回语义（`blockCtx` 立即 cancel），
  local-only WLock 不会长期持有；外部阻塞命令通过 `onBlockingWait` 暂停 gate。

## 4. 测试与验收矩阵

### 4.1 判别测试（实现前先写，旧实现应为红）

- `TestLuaReplicationAPI`：NONE/AOF `set_repl` 返回 nil（RESP2 `$-1` / RESP3 Null），
  非法 flags 仍报原错误。
- `TestLuaReplicationModesControlPropagation`：NONE/AOF 写成功、本地可见、REPLLOG 增长 1
  且帧为 `NOOP`（不是 SET）；REPLICA/ALL 仍为 SET。
- `TestLuaReplicateCommandsIsNoop`：`set_repl(NONE); replicate_commands(); SET` 仍 local-only
  （REPLLOG 为 NOOP）；`set_repl(REPLICA)` 后写仍复制。
- 新测试：脚本内 NONE→ALL/REPLICA 切换；AOF 模式；脚本错误前已 local-only 写保留；
  `FLUSHDB` local-only；`EVAL_RO` 的 `set_repl` 行为。
- 并发隔离测试：一个连接跑 local-only 写循环，另一个连接并发正常写；断言正常写全部为
  数据帧（无 NOOP 污染）、local-only 写全部为 NOOP；`-race` 下稳定。
- 阻塞命令门测试：外部 `BLPOP` 等待期间，local-only 脚本可获取 WLock 完成写入；
  `BLPOP` 被唤醒后的 pop 提交不被抑制（验证 `onBlockingWait` 释放/恢复 gate）。
- Store 层测试：`WithLocalOnlyReplication` 下 `Set` 数据生效且 REPLLOG 为 NOOP；
  空 log 值/失败提交语义不变。
- 集成测试（`cmd/integration/lua_replication_test.go` 或同包新增）：
  真实 master/replica 启动复制后，脚本 NONE/AOF 写只在 master 可见、replica 无 key；
  同一脚本后续 ALL 写复制到 replica；replica 水位/feed 正常推进不触发断连风暴；
  `replicate_commands` 不恢复模式；脚本默认模式跨调用恢复 ALL。

### 4.2 必跑门禁

| 门禁 | 命令/范围 |
|---|---|
| 118 定向 | `go test -race -count=1 -p=1 -run 'TestLuaReplication|TestLuaReplicateCommands' ./internal/server` + store 定向 + integration Lua 复制测试 |
| 118 包级 | `go test -race -count=1 -p=1 ./internal/server ./internal/store ./internal/replication` |
| 118 集成 | `go test -race -count=1 -p=1 -run 'TestLua' ./cmd/integration`（并至少跑完整 `./cmd/integration/...` 发版前门禁） |
| 静态 | gofmt / `go fix -diff ./...` / `go vet ./...` / 生产与测试 golangci-lint / govulncheck |
| 三语言套件 | 本机 redis-py / node-redis / redis-cli 更新后全绿；必要时 118 Linux 临时实例复核 |
| 文档 | `compatibility.md`、`CHANGELOG.md`、`TODO.md`、`remaining-roadmap.md`、审计报告 |

## 5. 分工

- **Worker A（Go 核心与 Go 测试）**：
  - 允许修改：`internal/store/define.go`、`internal/store/ts_source.go`、
    `internal/server/lua_sandbox.go`、`internal/server/handler_core.go`、
    `internal/replication/psync.go`、`internal/server/lua_replication_test.go`、
    `internal/server/maxmemory_eviction_test.go`（如需 gate 测试夹具）、
    `cmd/integration/lua_replication_test.go`（可新增 `lua_replication_local_only_test.go`）、
    新增 `internal/store/repl_policy_test.go`。
  - 约束：不编辑 `scripts/` 与 `docs/`；不 commit/push；不运行本机 Go 测试/长后台任务；
    保持默认 ALL/REPLICA 路径与既有 maxmemory/tracking/RDB 行为。
- **Worker B（三语言客户端套件）**：
  - 允许修改：`scripts/redis_py_compat.py`、`scripts/redis_node_compat.mjs`、
    `scripts/redis_cli_compat.sh`。
  - 约束：把 NONE/AOF unsupported 断言改为成功 + 本地数据可见断言；补充
    `replicate_commands` 返回 1 与非法 flags 文案回归；不编辑 Go/docs；不 commit/push。
- **主 Agent**：方案/文档（本文件、`compatibility.md`、CHANGELOG、审计报告、TODO/roadmap）、
  合并后 118 全量/静态门禁、三语言实跑、reviewer 审查、最终验收；不自动发版。

## 6. 风险与回滚边界

- 最大风险是 gate 与阻塞命令/淘汰/复制 apply 的锁序；必须用 `-race` 并发测试覆盖，
  锁序保持 `replPolicyMu` 只包裹短临界区，不嵌套 `SnapshotMuLock`（WLock）路径；
  阻塞命令通过 `onBlockingWait` 暂停，避免 BLPOP 0 等永久等待卡死 local-only 脚本。
- 不在 store 全局关闭日志、不删除 REPLLOG、不用全局复制开关伪装；所有 local-only 提交
  仍走同事务 NOOP 墓碑。
- `REPL_AOF` 仅声明 local-only（AOF 未实现）；在 `compatibility.md` 明确声明偏差。
