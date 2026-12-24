# B6 执行方案：Lua / EVAL / FUNCTION（纯 Go 沙箱）

> 登记：backlog `docs/plans/backlog-by-demand.md` B6（P3 大工程，需明确需求 + 前置设计评审）。
> 本文是**执行方案**（未实施）。规划日期 2026-12-24，基线 HEAD `5bd5b90`。
> **核心纪律**：**不能以「能运行 Lua」冒充兼容**——必须覆盖原子执行、effects replication、
> SCRIPT KILL、类型转换、Cluster 约束五项设计，缺一不立项。

## 1. Redis Lua 命令集（源码 + 本机 8.2.1 实测）

### 1.1 脚本执行

| 命令 | 语义 |
|---|---|
| `EVAL script numkeys [key...] [arg...]` | 执行脚本（可读写） |
| `EVALSHA sha numkeys ...` | 按 SHA 执行已缓存脚本 |
| `EVAL_RO` / `EVALSHA_RO` | 只读变体；写脚本报错 `ERR Can not execute a script with write flag using *_ro command.` |

### 1.2 SCRIPT 管理

`SCRIPT LOAD`（返回 SHA）、`SCRIPT EXISTS sha...`、`SCRIPT FLUSH`、`SCRIPT KILL`
（中断正在运行的超时脚本）。

### 1.3 FUNCTION 库

`FUNCTION LOAD`（需 `#!lua name=<lib>` 头部）、`FUNCTION LIST`、`FUNCTION DELETE`、`FUNCTION FLUSH`、
`FCALL name numkeys ...`、`FCALL_RO`（只读变体）。

### 1.4 类型转换（实测）

| Lua 值 | RESP 结果 |
|---|---|
| `return 1` | Integer 1 |
| `return {1,2,"x"}` | 数组 `[1,2,"x"]` |
| `return {ok="OK"}` | SimpleString `OK` |
| `return {err="ERR custom"}` | Error `ERR custom` |
| `return true` | Integer 1 |
| `return false` / `return nil` | nil |
| `redis.call("SET",...)` | 该命令的 RESP 结果 |
| 运行时 `error("x")` | `ERR user_script:1: x script: <sha>, on @user_script:1.` |

### 1.5 时间与资源限制

`busy-reply-threshold=5000ms`、`lua-time-limit=5000ms`（超时脚本可被 SCRIPT KILL 中断）。

### 1.6 复制语义

**effects replication**（默认）：脚本内 `redis.call` 的**写命令效果**逐个复制到 replica
（实测 `EVAL 'redis.call("SET",...)'` 后 replica 可见），而非脚本本身逐字复制。

## 2. 五个必须先设计的关键点

### 2.1 原子执行

**Redis 语义**：脚本作为整体执行，执行期间不被其他客户端命令交错（单线程模型天然保证）。

**BoltDB 挑战**：BoltDB 是并发 server（多 goroutine 处理连接）。需要脚本级串行化：
- 方案：脚本执行时持 **脚本全局互斥锁**（`scriptMu sync.Mutex`）+ **snapshotMu 写锁**，
  使脚本内的所有 `redis.call` 在同一临界区完成，其他客户端写被阻塞。
- 备选（更细粒度）：按脚本涉及的 KEYS 加 key 锁（`keyLockMgr`），但跨 key 原子性需全局锁兜底。
- **决策**：脚本级全局互斥锁（与 Redis 单线程语义对齐），脚本内 `redis.call` 走内部
  直接分发（不再独立取锁，避免重入死锁）。

### 2.2 effects replication

**方案**：脚本内 `redis.call` 的写命令**复用正常写路径**（store 层 `retryUpdate` 写
`REPLLOG_` 帧 + server 层 `propagateCommandResult` 写 backlog），**天然产生 effects replication**。
- 关键：脚本内 `redis.call` 不能走"只读快照"路径，必须走真实写路径（产生传播帧）。
- 脚本本身**不**作为整体逐字复制（默认 effects 模式）。
- **决策**：`redis.call` 经内部 `executeCommand` 分发到真实命令 handler（产生传播），
  与客户端直接执行该命令的复制行为完全一致。

### 2.3 SCRIPT KILL（长脚本中断）

**方案**：gopher-lua 支持 `context.Context` 取消（`LState.SetContext`）。
- 脚本执行带 `lua-time-limit`（默认 5000ms）超时 context；超时返回执行错误。
- `SCRIPT KILL`：向正在运行的脚本 context 发取消信号（按连接/脚本 ID 注册）。
- 超时后脚本进入"可被杀"状态，仅允许只读命令，直到 SCRIPT KILL 或自然结束。

### 2.4 Redis↔Lua 类型转换

实现 `respToLua` 与 `luaToResp` 双向映射（对齐实测 §1.4）：
- Lua number → Integer（整数）/ Double（浮点）。
- Lua string → BulkString。
- Lua table（数组部分）→ NestedArray；`{ok=...}` → SimpleString；`{err=...}` → Error。
- Lua `true` → Integer 1；`false`/`nil` → Null/nil。
- `redis.call` 的返回按被调命令的 RESP 结果反向映射为 Lua 值。

### 2.5 Cluster 约束

**Redis 语义**：EVAL 的所有 KEYS 必须同槽（跨槽报 CROSSSLOT/MOVED）。
**方案**：EVAL 前用现有 `checkAndHandleMultiKeyRedirect`（bitmap/geo 已用）对 KEYS 做同槽
校验；非集群模式跳过。脚本内 `redis.call` 的 key 也须落在同槽（脚本作者责任，文档声明）。

## 3. 纯 Go 沙箱选型：gopher-lua

**选型**：`github.com/yuin/gopher-lua`（7019 stars，2026-12 仍活跃，未归档，纯 Go 无 CGO，
完整 Lua 5.1 语义）。备选 `Shopify/go-lua`（3471 stars，C 移植，语义保真但维护弱）。

**理由**：纯 Go（与 BoltDB 一致，无 CGO 交叉编译负担）、活跃维护、context 取消支持、
API 稳定。Lua 5.1 与 Redis 内嵌 Lua 5.1 语义对齐。

**需要实现的 redis.* API**：
- `redis.call(cmd, ...)` / `redis.pcall`：经内部分发执行 BoltDB 命令（真实写路径）。
- `redis.error_reply` / `redis.status_reply`。
- `KEYS` / `ARGV` 全局表。
- `redis.log(level, msg)`、`redis.sha1hex`（EVALSHA 需要）。
- 只读命令集（EVAL_RO 白名单）。

## 4. 分阶段实施

### 阶段 1：EVAL/EVALSHA/EVAL_RO/EVALSHA_RO + 核心 redis.call + 原子执行 + effects replication + 类型转换

- gopher-lua 沙箱 + `redis.call/pcall` 内部分发（真实写路径）+ 类型转换 + 脚本全局互斥锁。
- `KEYS`/`ARGV` 注入、`EVALSHA`（SHA1 缓存）、只读白名单。
- Cluster 同槽校验。
- **验收**：实测 §1.4 全部类型转换、原子性（并发下脚本不被交错）、effects replication
  （EVAL 写命令在 replica 可见）。

### 阶段 2：SCRIPT LOAD/EXISTS/FLUSH/KILL + 时间限制

- SCRIPT 缓存管理 + 超时 context + SCRIPT KILL 中断。

### 阶段 3：FUNCTION/FCALL/FCALL_RO

- `#!lua name=` 库加载、`register_function`、FCALL 调用、库管理命令。

## 5. 测试与验收

- **差分 Redis 8.2.1**：EVAL/EVALSHA/EVAL_RO 各类型返回、错误格式、只读拒绝。
- **原子性**：并发客户端下脚本执行不被交错（写-读-写序列）。
- **effects replication**：EVAL 写命令在 replica 可见（与直接 SET 一致）。
- **时间限制**：超时脚本被 SCRIPT KILL 中断。
- **类型转换**：§1.4 全部映射。
- **Cluster 约束**：跨槽脚本报错。
- 全量 118 `-race -p=1` + 静态门禁。

## 6. 边界（必须满足才立项）

1. **不能以「能运行 Lua」冒充兼容**：必须完成 §2 全部五项设计并通过 §5 验收，
   否则不宣称支持 EVAL。
2. **redis.call 命令子集**：阶段 1 支持核心命令（string/hash/list/set/zset/key 操作），
   管理/复制/PubSub 命令在脚本内禁止（与 Redis 限制对齐）。
3. **原子执行的性能**：脚本全局互斥锁会串行化所有脚本执行（与 Redis 单线程一致，
   但 BoltDB 其他命令的并发性在脚本执行期间受影响——文档声明）。
4. **FUNCTION 为独立阶段**：阶段 3 才做，阶段 1/2 不宣称 FUNCTION 支持。
5. **依赖**：B4（sanitize-payload）已完成，不再依赖 B6。

## 7. 交付物（实施时）

- `internal/server/lua_sandbox.go`：gopher-lua 沙箱 + redis.* API + 类型转换。
- `internal/server/lua_commands.go`：EVAL/EVALSHA/EVAL_RO/EVALSHA_RO/SCRIPT/FUNCTION/FCALL。
- 原子执行锁 + Cluster 同槽校验 + effects replication 接线。
- 测试：差分脚本、原子性、复制、时间限制、类型转换。
- 报告：`docs/audits/lua-eval-function-2026-12-24.md`；更新 TODO/backlog/compatibility。
