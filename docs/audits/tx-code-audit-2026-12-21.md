# 事务/队列命令实现审核报告

- **日期**: 2026-12-21
- **审核对象**: `main` @ `38e7071`（通用键命令审核修复后）
- **范围**: MULTI / EXEC / DISCARD / WATCH / UNWATCH（5 命令）+ 事务队列执行路径（`executeQueuedCommand`）
- **方法**: 全量静态阅读（`internal/server/transaction_commands.go` 403 行 + `queued_commands.go` 704 行 + `handler_dispatch.go` prepare/queue 逻辑 + `handler_utils.go` markDirty + `blocking_timeout.go` + `list_commands.go` 阻塞处理）+ Redis 8.2.1 差分实测（探针 `/tmp/tx_probe.py` 51 用例 × RESP2/RESP3 + 双连接 WATCH 矩阵 + BLPOP-in-EXEC 定向探测）
- **差分环境复现**:
  ```bash
  redis-server --port 16379 --dir /tmp/redis-probe --save '' --appendonly no --daemonize yes
  GOTOOLCHAIN=go1.27.5 go build -o /tmp/boltdb-audit ./cmd/boltDB/
  /tmp/boltdb-audit -addr 127.0.0.1:16388 -dir /tmp/bolt-audit-set -log-level error
  python3 /tmp/tx_probe.py && python3 /tmp/tx_probe.py --resp3
  ```

## 结论摘要

共确认 **20 项**问题（编号 T-01～T-20）：**P0×7**（EXEC 仅支持约 40 个手写命令、其余全部回 `not supported in transaction`；EXEC 后不清 WATCH/dirty 导致乐观锁永久失效；入队不做 arity/未知命令校验且缺失 EXECABORT 语义；WATCH 在 MULTI 内被允许），**P1×9**，**P2×4**。差分探针初始 **34/51 用例不一致**（RESP2 与 RESP3 同）。

---

## P0 — 事务核心语义

### T-01 EXEC 使用手写 mini-dispatcher，仅支持约 40 个命令

- **现象（实测锚点）**: 事务队列内 `executeQueuedCommand` 是一个仅枚举
  `SET/GET/INCR/.../DEL/EXISTS/.../LPUSH/.../HSET/.../SADD/.../ZADD/...` 的 switch，
  **default 分支直接返回** `ERR command 'X' not supported in transaction`。
  - `MULTI; XADD xs 1-1 f v; EXEC` → Redis 正常执行（回 `1-1`），BoltDB 回
    `ERR command 'XADD' not supported in transaction`。
  - `ZRANGE`/`GETDEL`/`SETRANGE`/`INCRBYFLOAT`/`SMISMEMBER`/`PFADD`/`PFCOUNT`/`OBJECT`/
    `SCAN`/`SORT`/`SORT ... STORE`/`GETEX`/`COPY`/`RENAME`/`DUMP`/`SELECT`/`FLUSHDB` 等**全部**
    在事务内不可用（Redis 全部支持，除少数 no-multi 命令）。
  - **影响面**：几乎所有非 5 大基础类型简单命令的事务路径都坏。这是全部命令族审核中影响最大的单项。
- **修复**: `handleEXEC` 改为把队列内每条命令经**正常分发路径**执行
  （新增 `executeQueuedNow`：临时置 `inExec` 标志复用 `dispatchCommand*Group` 全量分发），
  删除 `queued_commands.go` 里重复实现的手写 mini-dispatcher（保留 `copy*` 辅助供 COPY 命令复用）。

### T-02 EXEC 不区分入队错误与执行错误（缺 EXECABORT）

- **现象**: Redis 在 `MULTI` 内遇到 **arity 错误 / 未知命令** 时**立即**返回该错误、
  **不**入队，并置 transaction-error 标志；后续 `EXEC` 返回
  `ERR EXECABORT Transaction discarded because of previous errors.`（队列丢弃、一条不执行）。
  - `MULTI; SET k; EXEC` → Redis：`SET k` 报 arity、`EXEC` 报 EXECABORT；
    BoltDB：`SET k` 被 `QUEUED`、`EXEC` 回 `[arity error, nil]`（**部分执行**，数据已污染）。
  - `MULTI; FOOCMD; EXEC` → Redis：unknown command + EXECABORT；BoltDB：QUEUED 后执行报
    `not supported in transaction`。
- **修复**: 入队时（`prepareCommandExecution` 的事务分支）对命令做 **arity + 已知命令** 校验：
  失败则返回错误、置 `state.txError`、不入队；`handleEXEC` 见 `txError` 直接回
  `ERR EXECABORT Transaction discarded because of previous errors.` 并清理状态。

### T-03 EXEC 后不清理 WATCH/dirty（乐观锁永久失效）

- **现象（实测锚点，双连接）**:
  - `A: WATCH uk; A: MULTI; SET; EXEC`（成功）→ Redis 释放 A 的 WATCH；此后 `B: SET uk` 再
    `A: MULTI; GET; EXEC` **应成功**（Redis 回值），BoltDB 因 dirty 残留**恒回 nil**（EXEC abort）。
  - `A: MULTI; DISCARD`（无 WATCH）→ 不影响；但带 WATCH 时 Redis DISCARD 释放 WATCH，
    BoltDB `handleDISCARD` 有清 WATCH，然而 **EXEC 路径完全没有**（成功/abort 均不清）。
  - `abort-then-normal`：首次 EXEC abort 后，Redis 下一次 EXEC 正常；BoltDB 因 dirty 未清，
    后续所有涉及该 key 的事务永久 abort。
- **根因**: `handleEXEC` 既不 `clearWatchedKeys`，abort 分支也不清 `dirtyKeys`。
- **修复**: EXEC **无论成功或 abort**，结束时都清空本连接 `watchedKeys`+`dirtyKeys`（并从
  `watchMonitors` 反注册）。这是 Redis 语义：EXEC/DISCARD 后 WATCH 集合被重置。

### T-04 WATCH 在 MULTI 内被允许（应在有队列命令后禁止）

- **现象**: Redis：`MULTI` 后**任何命令已入队**再 `WATCH` → `ERR WATCH inside MULTI is not allowed`；
  `MULTI` **紧随**的 `WATCH`（队列为空）Redis 也禁止（`MULTI; WATCH k` → 报错）。
  BoltDB：`watch-immediately-after-multi`（MULTI; WATCH; GET; EXEC）BoltDB 让 WATCH 立即执行回 OK
  （Redis 回错误），且该 WATCH 不生效。
- **修复**: `handleWATCH` 在 `state.inTransaction` 为真时**无条件**回
  `ERR WATCH inside MULTI is not allowed`（Redis 是 `MULTI` 期间禁止 WATCH，非仅队列非空）。

### T-05 UNWATCH 在 MULTI 内被立即执行（应入队）

- **现象**: `MULTI; UNWATCH; GET k; EXEC` → Redis：UNWATCH **入队**，EXEC 结果含 `+OK`；
  BoltDB：UNWATCH 被当作控制命令**立即执行**回 OK，EXEC 结果缺 UNWATCH 项。
  （`prepareCommandExecution` 把 UNWATCH 列入"不排队"清单——错，Redis 只豁免 MULTI/EXEC/DISCARD/WATCH/RESET/QUIT 等。）
- **修复**: 事务内只豁免 `{MULTI, EXEC, DISCARD, WATCH, RESET, QUIT, HELLO, AUTH, SUBSCRIBE...}` 的
  Redis 既定立即清单（见 T-06），UNWATCH 改为正常入队。

### T-06 事务内 PING / 命令立即执行清单与 Redis 不符

- **现象**: `MULTI; PING; GET k; EXEC` → Redis：PING **入队**、EXEC 回 `[PONG, nil]`；
  BoltDB：PING 立即执行回 PONG，EXEC 结果缺 PING。
- **Redis 真正的"立即执行"清单**（MULTI 期间不排队）:
  `MULTI`/`EXEC`/`DISCARD`/`WATCH`/`RESET`/`QUIT`（+ 认证握手 `AUTH`/`HELLO` 按 Redis 也入队/特殊，
  但 `WATCH` 在事务内是错误）。其余全部入队，含 PING/SELECT/SUBSCRIBE/CLUSTER 等。
- **修复**: 收窄 `prepareCommandExecution` 的立即清单为 `{EXEC, DISCARD, WATCH, RESET, QUIT}`
  （MULTI 本身在 T-07 处理嵌套），PING/SELECT/SUBSCRIBE 等改为入队。

### T-07 MULTI 嵌套 / extra-arg 校验

- **现象**: `MULTI x`（多余参数）→ Redis `ERR wrong number of arguments for 'multi' command`，
  BoltDB 回 OK（进入事务）。嵌套 `MULTI; MULTI` 双方均回 `MULTI calls can not be nested`（一致）。
- **修复**: MULTI 加 `len(args)==0` 校验；arity 文案小写命令名。

## P1 — 文案 / 形态 / 参数（摘要）

| 项 | 修复 |
|---|---|
| T-08 | `EXEC x`/`DISCARD x`/`WATCH`（无 key）/`UNWATCH x` 等 arity 与文案：Redis 小写命令名（`'exec'`/`'discard'`/`'watch'`/`'unwatch'`），BoltDB 原为大写或缺校验 → 统一小写并补齐精确参数数（EXEC/DISCARD arity 1、WATCH arity≥2、UNWATCH arity 1） |
| T-09 | `EXEC x` 在 MULTI 内 → Redis 入队后 EXEC 报 `EXECABORT ... wrong number of arguments for 'exec' command`（EXEC 的 arity 也走队列错误路径）——纳入 T-02 入队校验 |
| T-10 | RESP3 下 EXEC 空队列回 `@0`/空数组形态一致；成功 EXEC 为 RESP3 NestedArray（已符合，补守卫） |
| T-11 | 事务内执行命令的 RESP3 nil：mini-dispatcher 曾把 GET 缺失回 RESP2 `$-1`，正常路径按 respVersion 分流（T-01 复用正常路径后自动修复） |
| T-12 | BLPOP/BRPOP/BZPOPMIN/XREAD BLOCK/SUBSCRIBE 在事务内 → **非阻塞执行**（Redis 语义：队列内 blocking 命令不阻塞，空则回 nil；同事务前置写入可见）。修复 T-01 后，blocking 命令复用正常 handler；新增 `state.inExec` 使 blocking 路径走"仅立即尝试一次"（见下） |

## P2 — 细节（摘要）

- T-13 事务内命令的 stats/slowlog/rdbChanges 计数：原 `applyExecWatchAndStats` 逐条计入；改为正常执行路径后由 `executeCommand` 统一计入，避免重复（`incrementCmdCounter` 一次）。
- T-14 事务内 `markDirtyKeys` 传播给**其它**连接（`watch-dirty-by-other-tx` 探针）：正常 handler 路径已逐命令 markDirty，复用后自动正确。
- T-15 事务复制传播：mini-dispatcher 下 EXEC 用 `propagateExecResults` 逐条传播；复用正常路径后，队列内写命令经 `executeQueuedNow` 走 processRequest 等价传播逻辑。保留 `propagateExecResults` 的 EXEC 批传播（Redis 事务传播为逐命令 effects，非 EXEC 原子帧），确保 replica 顺序一致。
- T-16 `spopResultToSREM` 规范化传播（SPOP→SREM）在复用正常 handler 后仍需要（正常 handleSPOP 已单路径传播）——去除 EXEC 侧重复传播，避免双帧。

## 已声明偏差（不修）

| 项 | Redis 8.2.1 | BoltDB | 原因 |
|---|---|---|---|
| 事务内 `SUBSCRIBE/PSUBSCRIBE` | 入队、EXEC 内同步推送 subscribe 回执数组 | 入队、EXEC 内返回订阅回执数组（复用正常 handler） | 修复 T-01 后行为一致；跨连接 pubsub 时序不保证原子 |
| 事务内 `SCAN` | 正常入队执行 | 复用正常 handler，游标语义与非事务一致 | — |
| `RESET` 返回值 | `+RESET` | `+RESET`（已符合） | — |

---

## 修复状态（2026-12-21 实施）

T-01～T-16 全部修复：
- `queued_commands.go`：删除手写 mini-dispatcher（`executeQueuedCommand` 及 5 个 `executeQueued*` 家族），改为 `executeQueuedNow` 复用正常 `dispatchCommand*` 全量路径；保留 `copy*` 与 `setKeyWithOpts`/`nilBulkString` 供其它命令复用。
- `transaction_commands.go`：`handleEXEC` 逐条走 `executeQueuedNow`（置 `state.inExec`）；入队校验失败/`txError` → EXECABORT；EXEC 结束（成功/abort）统一 `clearConnWatch`。`handleWATCH` 事务内无条件禁止；`handleDISCARD` 清 WATCH；MULTI/EXEC/DISCARD/WATCH/UNWATCH arity 小写化。
- `handler_dispatch.go`：`prepareCommandExecution` 事务分支收窄立即清单为 `{EXEC,DISCARD,WATCH,RESET,QUIT,AUTH,HELLO,MULTI}`，其余入队 + arity/未知命令校验（置 `txError`）；未知命令错误文案 `ERR unknown command 'FOOCMD', with args beginning with: 'a' 'b' `。
- `blocking_timeout.go`：`state.inExec` 时 blocking 命令仅做立即尝试一次、不注册等待（对齐 Redis 队列内不阻塞）。
- `handler_core.go`：`connState` 新增 `inExec bool` + `txError bool`。

回归守卫：`internal/server/transaction_audit_fixes_test.go`（TestTxAudit_*，覆盖 T-01~T-12）。

## 差分汇总

| 探针 | 用例 | 修复前不一致 | 修复后不一致 |
|---|---|---|---|
| `tx_probe.py`（RESP2） | 51 | 34 | 3 |
| `tx_probe.py --resp3`（RESP3） | 51 | 34 | 3 |

**修复后剩余 3 项逐项定性**（均非事务核心语义 bug）：

1. `queue-unknown-subcommand`（T-17，**已声明偏差**）：Redis 在入队期对容器命令的**未知子命令**
   （如 `OBJECT FOO`）做即时校验并 EXECABORT。BoltDB 无统一的子命令注册表（各 handler 自行 dispatch
   子命令），入队期仅做顶层命令 + arity 校验；未知子命令仍在 EXEC 结果数组内报错，其它队列命令照常
   执行。这是纯错误路径的入队时机差异，不影响正常事务；补齐需为 OBJECT/XGROUP/XINFO/CLIENT/CONFIG/
   CLUSTER/MEMORY/LATENCY/COMMAND/ACL/PUBSUB/SLOWLOG 等全部容器命令建子命令白名单，收益低、表庞大，
   故声明为偏差。
2. `arbitrary-commands-2`：**与事务无关的既有偏差**——`OBJECT ENCODING`（quicklist vs listpack，
   key 审核已声明）+ `SCAN` 内部迭代顺序（hash/set 审核已声明）。
3. `dump-restore-in-multi`：**与事务无关的既有偏差**——`DUMP` payload 为 BoltDB 自有 RDB 格式
   （`REDIS0009...`），与 Redis 序列化格式不同（key 审核已声明）；EXEC 能正确执行 DUMP/RESTORE，
   仅字节内容不可逐字节对比。

## 跨族顺带修复（探针暴露）

- **XREAD / XREADGROUP 无数据形态修正（T-18，跨族）**：事务探针的 `xread-block-in-multi`
  暴露出 `handleXREAD` 无数据（key 不存在 / 无新条目 / BLOCK 超时）时回**空数组 `*0`**，而
  Redis 8.2.1 对三种情况均回 **nil 数组 `*-1`**（RESP3 `_`）。ST-17/ST-27 此前误置为空数组——直接
  对 Redis 8.2.1 实测证伪。`handleXREAD` 与 `formatXReadGroupResponse`（`>` 无新消息分支）均改为
  `nilArrayOrNull`，同步更新 `TestXREAD_EmptyStream`、`TestStreamAudit_Server_XRead`、
  `TestStreamAudit_Server_XReadGroupAndPending`。XREADGROUP 具体 ID（PEL 读）不受影响（流必现、
  entries 可空）。该修复独立于事务语义，属 stream 族。

## 已声明偏差（补充 T-17）

| 项 | Redis 8.2.1 | BoltDB | 原因 |
|---|---|---|---|
| MULTI 内容器命令未知子命令的入队期校验 | 入队期即报 `unknown subcommand` + EXECABORT | 入队期仅校验顶层命令 + arity；未知子命令在 EXEC 结果数组内报错，其它命令照常执行 | 无统一子命令注册表，补齐成本高、收益低（纯错误路径时机差异） |
