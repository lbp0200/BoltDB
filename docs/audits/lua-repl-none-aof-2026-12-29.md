# Lua `REPL_NONE` / `REPL_AOF` local-only 实现与验收（2026-12-29）

## 1. 范围与契约

按 `docs/plans/lua-repl-none-aof.md` 把 R3 阶段 4 的 `REPL_NONE`/`REPL_AOF`
“明确不支持”升级为可验证 local-only 语义（已随 **v8.68.0** 发版并部署 118/2.16）：

- `redis.set_repl(REPL_NONE/REPL_AOF)` 返回 nil；脚本写命令本地生效，但 REPLLOG
  同一 commit 写 `NOOP` 墓碑保持 ts 连续，副本只推进水位不 apply 数据。
- BoltDB 无 AOF（`appendonly yes` 仍明确拒绝），`REPL_AOF` 与 `REPL_NONE` 同为
  local-only，不创建 AOF 文件/缓冲。
- `replicate_commands()` 对齐 Redis 8.2.1：返回 1、**不重置** `set_repl`；
  恢复复制需显式 `set_repl(REPL_ALL/REPL_REPLICA)`。
- 默认每个脚本调用为 ALL；脚本内可逐条切换 NONE/AOF/REPLICA/ALL。
- local-only FLUSHDB/FLUSHALL 只清 master 用户数据、保留旧 REPLLOG，清库内部 commit
  也写连续 NOOP；副本保留原数据，不因 ts 空洞重连/FULLRESYNC。
- local-only 写仍保留 maxmemory 准入、tracking 本地失效、`rdb_changes` 计数；
  FLUSHDB 在脚本结束发出全库失效并清理过期调度。

## 2. 并发与快照设计

- Store `replPolicyMu` + `suppressReplLog`：外部写 RLock，local-only 脚本写 WLock；
  local-only 作用域内所有 commit（含空 log 内部清库批次）写 NOOP。
- 锁序 `replPolicyMu → snapshotMu`；所有 local-only 命令持 `SnapshotMuRLock`，
  防止 RDB/FULLRESYNC 快照撕裂；EXEC 内 local-only 脚本先暂放外层双读锁再按锁序恢复。
- 阻塞命令 `onBlockingWait` 暂停/恢复双读锁，避免 BLPOP 0 卡死 local-only writer。
- 外部写门覆盖：processRequest 写/EXEC、CONFIG、EVAL/FCALL admission、PubSub 普通命令、
  复制 apply、FULLRESYNC 的 LoadRDB/LoadRDBWithStore、CLUSTER。
- CLUSTER 门 owner 唯一：`commands.go` 走内部无门实现；公开
  `MigrateSlotCrashSafe`/`DelKeysInSlotExternal`/`MigrateSlotExternal` 只供直接调用方，
  避免外层 RLock + 内层 RLock 遇排队 writer 的自死锁。

## 3. 验证

| 门禁 | 结果 |
|---|---|
| 118 定向 `TestReplPolicy` / `TestLuaReplication*` / `TestLuaReplicateCommands*` | PASS，exit 0 |
| 118 CLUSTER 门/迁移死锁回归（DELKEYSINSLOT、顶层/EXEC CLUSTER、迁移提交） | PASS，exit 0 |
| 118 真主从 local-only 集成（含 FLUSHDB seed 保留/无重连） | PASS，exit 0 |
| 118 `internal/server` + `internal/store` + `internal/replication` + `internal/cluster` 全包（最终代码） | PASS，exit 0（server 49.676s、store 134.109s、replication 59.451s、cluster 5.443s） |
| 118 完整 `cmd/integration` | PASS，exit 0（1086.089s） |
| 118 复制关键回归（duplicate-window / snapshot-fullresync-offset / psync-reconnect-no-loss） | PASS，exit 0（87.700s） |
| 118 静态门禁 gofmt/go fix/vet/生产 lint/测试 lint/govulncheck | 全 exit 0（0 issues / No vulnerabilities found） |
| 三语言套件 | redis-py 410 / node-redis 277 / redis-cli 209，0 FAIL |

覆盖用例：

- REPL 常量、RESP2 nil / RESP3 Null、非法 flags 原文案；
- NONE/AOF 本地数据 + NOOP、lazy log、空 log/失败提交、模式切换、跨脚本默认 ALL；
- `replicate_commands` no-op；脚本错误前 local-only 写不回滚；
- 并发外部写与 local-only 隔离、阻塞等待、EXEC 内脚本、快照栅栏；
- local-only FLUSHDB 保留 REPLLOG/连续 NOOP、真主从副本 seed 保留、tracking 全库失效；
- CLUSTER DELKEYSINSLOT 与 MIGRATESLOT 提交在 writer 排队下无嵌套 RLock 死锁、DEL 保留数据帧。

## 4. 评审发现与修复闭环

独立 reviewer 初审发现 4 个 P1：

1. local-only FLUSHDB 删除旧 REPLLOG → 副本 FULLRESYNC 同步本地数据：
   改为只清用户数据保留 REPLLOG，所有 local-only commit 写 NOOP，新增真主从回归。
2. CLUSTER 删除/迁移绕过外部写门：纳入 processRequest/EXEC 门；PubSub 与 RDB loader
   同步补齐；内部直接调用使用 External wrapper。
3. 顶层 local-only 写缺快照读锁：所有 local-only 命令持 SnapshotMuRLock。
4. local-only FLUSHDB 缺 tracking 全库失效：flushAll 标记 + trackingFlushAll + 过期调度清理。

二次复核发现 CLUSTER 门产生嵌套 RLock 自死锁：改为唯一 gate owner；随后补出
`MIGRATESLOT` wrapper 仍二次取门，改为 `commands.go` 调无门实现，并新增迁移提交
死锁回归。最终 reviewer verdict **OK**，所有 P1 关闭。

## 5. 边界

- 不实现 AOF；`REPL_AOF` 当前为 local-only，若未来实现 AOF 需重新评审。
- local-only 数据可能通过后续 FULLRESYNC 快照到达新副本（与 Redis 语义一致），
  已有副本不会因 local-only FLUSHDB 的 ts 空洞而重连。
- 不改变脚本原子互斥、SCRIPT KILL 语义；不做脚本回滚。
