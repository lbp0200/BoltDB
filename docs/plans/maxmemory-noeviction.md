# C2.1 maxmemory + noeviction — 方案与实测

日期：2026-12-25（C1b 之后，路线的下一项）
范围：只做「内存上限 + OOM 拒绝」（noeviction）；**不做 LRU/LFU/volatile 淘汰**（留待后续
独立立项，不支持的策略明确拒绝，不静默伪装）。

## 1. 口径选定（先实测后定，依据 Redis 8.2.1）

### 1.1 Redis 8.2.1 实测（本地 6399，`maxmemory-policy noeviction`）

- `used_memory > maxmemory` 时：
  - **拒绝**（`-OOM command not allowed when used memory > 'maxmemory'.`）：`SET`/`SETEX`、
    `INCR`、`LPUSH`/`HSET`/`SADD`/`ZADD`/`XADD` 等增长内存的写命令；`RESTORE` 同类
    （COMMAND INFO 带 `denyoom`）。
  - **允许**（COMMAND INFO 无 `denyoom` 的写命令）：`GET`/`MGET`/`TTL`/`INFO`、`DEL`/`UNLINK`/
    `PERSIST`/`EXPIRE`/`GETEX`/`GETDEL`/`HDEL`/`LPOP`/`LTRIM`/`SREM`/`ZREM`/`XDEL`/`XTRIM` 等
    读取、释放或元数据类；`PUBLISH`/`RENAME`/`FLUSHDB`/`FLUSHALL`/`MIGRATE` 亦允许。
  - `MULTI` 内：入队期超限 → 该命令直接报 OOM 并置 dirty（`EXECABORT`）；
    **入队时未超限、EXEC 时已超限** → `EXECABORT Transaction discarded because of: OOM command not allowed...`
    整事务不执行（含 GET）。仅含非写命令的事务在超限时正常执行。
  - Lua：脚本内 `redis.call('SET',...)` 抛 OOM 错误（`ERR ... script: ...`），`redis.call('GET')`
    正常返回；`EVAL` 本身不被 OOM 拒绝。
  - 副本：`CONFIG SET maxmemory 1` 的 replica 仍正常 apply 主节点写入（忽略上限），客户端直写
    replica 仍是 `READONLY`。
  - `CONFIG SET maxmemory 100mb` 后 `CONFIG GET maxmemory` 返回规范化字节数 `104857600`；
    `INFO memory` 的 `maxmemory_human` = `100.00M`。`INFO stats` 无 `oom_commands` 字段。
  - `used_memory` 在 `INFO memory` 里是 Redis 自身的内存记账（非 RSS）；`maxmemory` 比较的是
    `used_memory`，非进程 RSS。

### 1.2 BoltDB 内存口径实测（118 编译容器，`GOGC=100 GOMEMLIMIT=4GiB`）

| 场景 | `used_memory`（Go `MemStats.Alloc`） | 进程 VmRSS |
|---|---|---|
| 空库启动 | ≈ 86–90 MB（runtime/二进制固有底噪） | 15–21 MB |
| 写入 40k × 1KB（payload ≈ 40MB） | 仍在 Alloc 口径内 | ≈ 205 MB |
| 20mb 上限下写 1KB key | 立即 OOM（used 远大于 20MB） | — |
| 20k × 100B 后再设 30mb | used > 30MB → OOM（见下） | ≈ 237 MB |

- 口径选 **`runtime.MemStats.Alloc`**（与现有 `INFO memory used_memory` 一致）：
  - `maxmemory > 0` 时写命令按 `used_memory > maxmemory` 判定；`maxmemory = 0` 无限制。
  - 底噪 ≈ 90MB：上限设成低于此值时（如 `20mb`）**无需写入即立即 OOM**，这与 Redis 的行为
    一致（Redis 空库 `used_memory` 也在几 MB，设 1 字节也立刻 OOM）。
  - `GOMEMLIMIT` 可辅助约束 runtime 保留，但本实现不做自动设置（用户自行配）。
  - 未纳入逐 key 精确内存记账（Badger 压缩/索引开销不精确可读）；这是本实现的口径边界，
    已在此声明。`used_memory_rss` 自 2026-12-27 起按 Linux `/proc/self/statm` 的 resident
    pages 报告，并以 `used_memory_rss_source` 标明来源；非 Linux 不用 `MemStats.Sys` 冒充 RSS。

## 2. 实现（`internal/server`）

- `maxmemory.go`：`parseMemoryBytes`（非负整数 + k/m/g/t 可带 b，溢出/负值拒绝）、
  `usedMemoryBytes`（MemStats.Alloc）、`memoryOverLimit`、`isOOMCommand`、`checkOOMCommand`。
  `oomExemptWriteCommands` = Redis 8.2.1 COMMAND INFO（write 且无 denyoom）中 BoltDB 写命令集
  （BLMPOP/BLPOP/.../DEL/EXPIRE/.../PUBLISH/RENAME/.../ZREMRANGEBYSCORE，共 52 条；扩展命令
  JSON.*/TS.*/XNACK/XCFGSET 不在豁免表内，超限 OOM）。
- `handler_core.go`：`maxMemoryBytes atomic.Int64`（读路径无锁原子）。
- `config_commands.go`：`CONFIG SET maxmemory` 解析并立即生效、`CONFIG GET`/`CONFIG REWRITE`
  存规范化字节数；`InitRuntimeConfig`（启动 TOML）解析生效；**`CONFIG SET maxmemory-policy`
  仅接受 `noeviction`**，其它值返回错误；启动配置非 noeviction 时告警并回退 noeviction。
- `handler_dispatch.go`（`prepareCommandExecution`）：ACL 之后、事务入队之前检查 OOM →
  `rejectCommandForTransaction`（事务内入队报 OOM 置 dirty，EXEC 报 `EXECABORT ... because of: OOM ...`）。
- `transaction_commands.go`（`handleEXEC`）：WATCH 检查后、执行前按当前内存重检每个排队命令，
  任一 OOM 写命令 → 整事务 `EXECABORT ... because of: OOM command not allowed...`（对齐 Redis）。
- Lua：`redis.call` 走 `executeCommand` 同路径，写命令超限得 OOM error → 脚本错误；
  `EVAL` 自身不在 `writeCommandSet` → 不被拒；只读脚本不受影响。
- 副本 apply：`executeReplicatedCommand → store.WriteCommand` 绕过 `executeCommand` 的 OOM 门，
  与 Redis 副本忽略上限一致。
- `info.go`：`INFO memory` 的 `maxmemory` / `maxmemory_human` / `maxmemory_policy` 返回生效值。

## 3. 判别测试（`internal/server/maxmemory_test.go`，pre-fix 红 → post-fix 绿）

1. `TestMaxmemoryNoEvictionRejectsWriteAllowsReadDelete`：SET 拒 / INCR 拒 / GET 允 /
   DEL 允 / 解除后恢复 / INFO memory 生效值（pre-fix 红）。
2. `TestMaxmemoryMultiQueuedSetRejected`：MULTI 内 SET 入队即 OOM、GET QUEUED、EXEC 因
   dirty 中止且未写入（pre-fix 红）。
3. `TestMaxmemoryLuaWriteRejectedReadAllowed`：`redis.call SET` OOM、`redis.call GET` 正常
   （pre-fix 红）。
4. `TestMaxmemoryReplicaApplyBypassesLimit`：`store.WriteCommand` 直写（副本路径）不受限。
5. `TestMaxmemoryConfigCanonicalBytes`：`100mb` → `104857600`、`maxmemory_human:100.00M`、
   负值/abc 拒绝。
6. `TestMaxmemoryExecRechecksAtExecTime`：入队后、EXEC 前超限 → `EXECABORT ... because of: OOM`；
   仅含 GET 的事务可执行。
7. `TestMaxmemoryRESTOREAndRenameBoundaries`：RESTORE 拒（denyoom）、RENAME 允（非 denyoom）、
   BLMOVE 拒（denyoom）、BLPOP 豁免。
8. `TestMaxmemoryINFOValuesExact` / `TestMaxmemoryStartupConfigApplied`。

## 4. 门禁与验证

- 118 容器 `go test -race ./internal/server/` 全包 PASS；`cmd/integration` `TestConfigGet|
  TestConfigSet|TestServerAdvanced|TestCommandCompleteness` `-race` PASS。
- 静态门禁：`gofmt -l .` 空、`golangci-lint run ./...` 0 issues、`golangci-lint run -c
  .golangci-test.yml ./...` 0 issues、`go fix -diff ./...` 空、`go vet ./...` 0。
- 端到端二进制探针（118，`-addr=127.0.0.1:6398`）：40k×1KB 写入 → `CONFIG SET maxmemory 20mb`
  → 下一个 SET 即 `-OOM command not allowed when used memory > 'maxmemory'.`；GET/DEL 正常；
  `CONFIG SET maxmemory 0` 后 SET 恢复。

## 5. 明确不做 / 边界

- LRU/LFU/volatile-* 淘汰策略、`maxmemory-clients`、`maxmemory-samples`、客户端驱逐：**未实现**。
  `maxmemory-policy` 仅接受 `noeviction`。
- `CLIENT NO-EVICT` 仍是纯标志（对齐 Redis 8.2.1 语义：只关联 `maxmemory-clients`，不是 OOM 豁免）。
- 内存记账用 Go runtime `Alloc`，非逐 key 精确记账（已声明口径边界）。
- 不自动设置 `GOMEMLIMIT`。
