# C3：`save` 规则自动 BGSAVE（实现记录）

> 日期：2026-12-25　状态：**已完成**（AOF 仍明确不做）
> 范围：`save` 规则解析/规范化/调度、`SAVE`/`BGSAVE`/`LASTSAVE` 语义、BGSAVE 互斥与状态、
> INFO persistence 字段、`CONFIG SET/GET/REWRITE` 与启动配置、`appendonly` 明确边界。
> 后续 R5a `max-rdb-snapshots` 保留策略与 R5b `load-latest-rdb = "on-startup"` 启动恢复
> 均已于 2026-12-27 完成（未发版），报告 `docs/audits/rdb-snapshot-retention-2026-12-27.md`、
> `docs/audits/rdb-startup-restore-2026-12-27.md`。R5c `scripts/rdb_snapshot.sh` 快照工具亦已完成
> （未发版），报告 `docs/audits/rdb-snapshot-tool-2026-12-27.md`。

## 1. Redis 8.2.1 前置实测结论

在本机 Redis 8.2.1（新实例 `--save ""` / 默认实例 + 故障注入）实测：

| 项 | Redis 行为 |
|---|---|
| 默认 `save` | `"3600 1 300 100 60 10000"`（启动配置 `--save ""` 才是空） |
| 解析 | 单串按字面单个空格拆成成对 `seconds changes`；`seconds >= 1`、`changes >= 0`；空串 `""` 表示清空规则；`" 900 1"`/`"900  1"`/`"900 1 "`/`"900"`/`"900 x"`/`"900 -1"`/`"0 1"` 全部 `ERR CONFIG SET failed (possibly related to argument 'save') - Invalid save parameters`；`"900 0"`/`"1 0"` 合法；`"+5 2"` 规范化为 `"5 2"` |
| 自动保存 | 规则满足 `dirty >= changes` 且 `(unixtime - lastsave) > seconds`（严格大于）时触发 BGSAVE；多规则为 OR；`save "1 0"` 无写入也会按秒保存；`GET` 不增加 dirty |
| 失败重试 | 自动 BGSAVE 失败 → `rdb_last_bgsave_status:err`、`lastsave`/`dirty` 不变；距上次尝试 > 5 秒（`CONFIG_BGSAVE_RETRY_DELAY`）后自动重试（实测失败重试间隔 ~5.96s） |
| 脏计数 | 成功写入计变更；失败写（如非整数 `INCR`）、`SET NX` no-op 不计；后台保存成功按 `dirty_before_bgsave` 扣减，保留保存期间写入 |
| SAVE | 同步保存成功返回 OK、清零 dirty、更新 `rdb_last_save_time`；失败返回 `ERR`、状态/lastsave/dirty 不变；`rdb_saves` 尝试即递增（失败也递增） |
| BGSAVE | 返回 `Background saving started`；仅接受无参或 `SCHEDULE`（其余 `ERR syntax error`，多参也 syntax）；已有 RDB 子进程时 SAVE/BGSAVE/`BGSAVE SCHEDULE` 均报 `ERR Background save already in progress`；EXEC 内 BGSAVE 返回 `Background saving scheduled` |
| INFO persistence | `rdb_changes_since_last_save`、`rdb_bgsave_in_progress`、`rdb_last_save_time`、`rdb_last_bgsave_status:ok/err`、`rdb_last_bgsave_time_sec`、`rdb_current_bgsave_time_sec`、`rdb_saves`；非活动中 `rdb_last_bgsave_time_sec` 成功/失败完成都更新，`rdb_current_bgsave_time_sec` 非活动为 -1 |
| 失败 SAVE | `SAVE` 失败不改变 `rdb_last_bgsave_status`（保持 ok）；`BGSAVE` 失败置 `err` |
| appendonly | Redis 接受 yes/no；**BoltDB 未实现 AOF，明确拒绝 yes（声明偏差）** |

## 2. 实现

### 2.1 配置与解析（`internal/server/save_config.go`）

- 默认 `save = "3600 1 300 100 60 10000"`（对齐 Redis 默认；`CONFIG GET save` 返回该值）。
- `parseSaveRulesValue`：空串 → 禁用；否则按 `" "` 拆分（保留空 token 使其非法），奇数/非整数/
  `seconds < 1`/`changes < 0` 拒绝，输出规范化 `"<sec> <chg> ..."`。
- `CONFIG SET save`：失败返回 `ERR CONFIG SET failed (possibly related to argument 'save') - Invalid save parameters`，
  不改既有生效值；成功写入 runtimeConfig 并触发 `saveConfigChanged()`。
- `CONFIG SET appendonly`：必须为 `yes`/`no`（否则 Redis 通用错误文案）；`yes` 返回
  `appendonly yes is not supported: AOF is not implemented ...` 明确拒绝；`no` OK。启动配置
  `appendonly=yes`/非法值告警并回退 `no`。
- 启动配置 `save` 非法告警回退默认规则；显式 `save = ""` 关闭自动保存
  （`cmd/boltDB/config.go` 将 `Save` 改为 `*string` 区分未配置 nil 与显式空串；main 无条件调用
  `InitRuntimeConfig`，无配置文件也启用默认规则）。
- `CONFIG REWRITE` 写回规范化单串到 `[server].save`（TOML 字段，声明偏差：非 Redis 多行 `save` 指令）。

### 2.2 自动保存调度（`internal/server/auto_save.go`）

- Handler 持 `autoSaveMu`/`autoSaveStop`/`autoSaveWake`/`autoSaveRules`；`saveConfigChanged` 仅在
  规则非空且 `Backup != nil` 时懒启动 100ms ticker 的调度 goroutine（纳入 `Handler.wg`）。
- `checkAutoSave`：无进行中保存 → 遍历规则，`dirty >= changes && now.Unix()-lastSaveTime > seconds`
  且（上次成功或距上次尝试 > 重试延迟 `5s`，测试可缩短）即调用 `startBackgroundSave`，命中一条即返回。
- 保存成功回调按 Redis `dirty_before_bgsave` 语义扣减启动时基线（保留保存期间并发写入）。
- `Handler.Shutdown`：先 `stopAutoSave()` 停止调度、`h.wg.Wait()` 后调用 `Backup.Wait()` 等待在途
  后台保存完成，确保不留下访问 DB 的 goroutine（main 的 `backupMgr.Wait` 幂等保留）。

### 2.3 BackupManager 状态与互斥（`internal/backup/backup.go`）

- 新增 `SaveStats` 快照：`InProgress`、`LastSaveTime`、`LastStatusOK`、`LastDurationSec`、
  `CurrentDurationSec`、`Saves`、`LastTry`。
- `mu` 串行状态转换与互斥：`Save` 与 `BGSaveWithCallback` 互斥，冲突返回 `ErrBackgroundSaveInProgress`；
  `Saves` 每次尝试递增（含失败）；同步 SAVE 失败不更新最后保存时间/状态；后台保存完成更新
  `LastDurationSec`、成功更新 `LastSaveTime`/状态，失败置 err。
- 初始 `LastSaveTime = 启动时刻`（对齐 Redis 启动即已保存）；`BGSave(ctx)` 兼容原签名。
- `BGSaveWithCallback(ctx, onDone)` 单 goroutine 执行、经 `WaitGroup` 跟踪；`Wait` 等待完成。
- 包内 `saveOverride` 仅测试用，精确控制阻塞/失败。

### 2.4 命令与 INFO（`internal/server/admin2_commands.go`、`info.go`、`handler_dispatch.go`）

- `SAVE`：arity `save`；与 BGSAVE 互斥错误；失败返回 `ERR`；成功扣减基线 dirty。
- `BGSAVE [SCHEDULE]`：参数校验 `ERR syntax error`；互斥返回 `ERR Background save already in progress`；
  EXEC 内（`state.inExec` 且无活动保存）返回 `Background saving scheduled`；成功返回
  `Background saving started`。
- `LASTSAVE`：arity `lastsave`；返回 `Backup.LastSave()`。
- INFO persistence 输出完整 7 字段（Backup nil 时默认 lastsave 0 / status ok / duration -1 / saves 0）。
- 脏计数移动至 `executeCommand` 实际分发成功后（`isWriteCommand && !isErrorResponse`）：排队命令、
  未知/被拒/失败写不再计数。

## 3. 测试与验证（pre-fix 红 → post-fix 绿）

- `internal/server/save_bgsave_test.go`（7 测试，实现前全部失败）：
  配置默认/规范化/非法值/appendonly 拒绝与启动回退；INFO 全字段与脏计数（失败写、MULTI 入队、
  EXEC、SAVE/BGSAVE、LASTSAVE、文件落盘）；SAVE/BGSAVE 参数校验与 EXEC scheduled；自动触发
  `save "1 1"`（GET 不触发、禁用后不触发）；changes 阈值与多规则 OR；失败置 err/lastsave 不变/
  5 秒重试成功；Shutdown 停止调度不再产生保存。
- `internal/backup/bgsave_state_test.go`：BGSAVE 互斥（并发 BGSave/Save 均返回
  `ErrBackgroundSaveInProgress`）、Wait 阻塞直到在途保存完成、状态/失败语义。
- `cmd/integration/save_autosave_test.go`：真实 TCP 端到端默认 save 配置、非法值错误、`save "1 1"`
  自动保存、INFO persistence 与 RDB 文件落盘、BGSAVE 参数错误。
- `cmd/boltDB/config_test.go`：TOML `save` 未配置（nil）/显式空串（关闭）/有值三态。
- 更新既有测试：`config_rewrite_test`（appendonly 改 no）、`handler_coverage3_test`（save/
  appendonly 从 no-op 列表移出并加校验断言）、`backup_test`（初始 LastSave=启动时刻）。

### 118 验证

- `go test -race ./internal/backup/ ./cmd/boltDB/` PASS；`./internal/server/` 全包 PASS（1:05 批里）。
- `cmd/integration` 配置/服务端/`TestSaveAutoBGSAVEIntegration`/`TestCommandCompleteness` PASS。
- `./internal/replication/` 全包 PASS；复制回归三件套 PASS；复制/关闭集成 PASS。
- 静态门禁全 0：`gofmt -l .`、`golangci-lint run ./...`、`golangci-lint run -c .golangci-test.yml ./...`、
  `go fix -diff ./...`、`go vet ./...`。

## 4. 已声明偏差

- **AOF 不做**：`CONFIG SET appendonly yes` 明确报错，启动配置告警回退 no；`BGREWRITEAOF` 维持既有
  Redis no-AOF 响应形态，不冒充 AOF。
- **dirty 为命令级近似**：成功写命令计 1（Redis 按实际修改键数；如 MSET 两键 Redis=2，BoltDB=1）；
  失败写/no-op 一定不增。
- **重试延迟按实际时间差**：实现用 `now.Sub(LastTry) > 5s`（Redis 整数秒比较），误差亚秒级。
- **BGSAVE SCHEDULE/EXEC**：BoltDB 无 fork 子进程与 AOF 子进程，EXEC 内返回 scheduled 并立即异步启动，
  无单独排程队列。
- **CONFIG REWRITE save 形态**：TOML 单字符串字段，非 Redis 多行 `save <sec> <chg>` 指令。
- **SHUTDOWN SAVE/NOSAVE**：仍仅触发优雅关闭（Badger 持久化），不额外落最终 RDB；但会停止调度并
  等待在途 BGSAVE 完成。未配置/关闭文件启动时 main 无条件 `InitRuntimeConfig` 使默认规则生效。
