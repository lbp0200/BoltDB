# R5a RDB 快照保留策略（2026-12-27）

## 1. 范围与结论

实现 `max-rdb-snapshots`：成功 SAVE/BGSAVE 后限制 BoltDB 受管 RDB 快照数量。
默认 `0=不限制`，不改变既有磁盘增长行为；只有显式设置正整数后才在下一次成功备份时清理。
R5b 启动自动加载 RDB、R5c 运维工具不在本工作包内。

本工作包未发版、未部署；线上仍为 v8.65.0，未操作任何线上快照。

## 2. 行为契约

- 配置值必须是非负整数；CONFIG SET 拒绝负数/非整数，启动配置非法时告警并回退 `0`。
- 仅处理备份目录中普通文件 `dump_*.rdb` 与 `dump_*.rdb.gz`；手工 RDB、其他扩展名、
  目录与 `.dump-*.rdb.tmp` 临时文件均不清理。
- 当前刚成功提交的文件始终保留；其余受管快照按 mtime 从新到旧，最多保留 `keep-1` 个。
  因此 `keep=1` 只保留当前文件，`keep=2` 保留当前文件加最新一份旧快照。
- 清理只发生在完整备份成功之后（流式备份 rename + stat 成功；压缩备份关闭成功）。
  SAVE 失败、RDB 生成失败或部分文件不会触发清理。
- 读取目录、stat 或删除失败只记录 Warn 与错误计数，不把已经成功的 SAVE/BGSAVE 改判失败。
- CONFIG SET 只更新后续成功备份的保留策略，不在设置命令本身同步删除历史文件。

## 3. Pre-fix 判别证据

新增：

- `internal/backup/rdb_backup_retention_test.go`；
- `internal/server/save_bgsave_retention_test.go`；
- `cmd/boltDB/config_test.go` 的 TOML 字段覆盖。

旧实现于 118 以 `-race` 执行：

| 用例 | 结果 |
|---|---|
| 默认不限制 | PASS（既有行为守护） |
| 保留最新/数量上限 | FAIL：`RDBBackupManager` 无 retention API |
| 失败 SAVE 不清理 | FAIL：`BackupManager` 无 retention API |
| CONFIG + SAVE + INFO | FAIL：CONFIG GET 返回空数组 |
| 启动配置 + REWRITE | FAIL：配置项不存在 |

## 4. 实现面

- `internal/backup/rdb_retention.go`：保留策略、受管文件筛选、mtime 排序、当前文件保护、
  日志与原子计数；
- `internal/backup/rdb_backup.go`：普通/压缩备份成功提交后调用清理；
- `internal/backup/backup.go`：向 Handler 暴露设置与统计，SaveStats 增加清理计数；
- `internal/server/config_commands.go`：默认值、校验、CONFIG GET/SET、启动生效；
- `internal/server/config_rewrite.go`、`cmd/boltDB/{config.go,main.go}`：TOML/REWRITE 链路；
- `internal/server/info.go`：新增 BoltDB 扩展指标
  `rdb_snapshots_pruned`（累计成功删除数）与 `rdb_snapshot_prune_errors`（累计清理错误数）。

## 5. Post-fix 验证（118 编译容器，全部 `-race`）

| 门禁 | 结果 |
|---|---|
| backup retention 定向 | 3 项 PASS，包结果 1.053s |
| server retention 定向 | 2 项 PASS，包结果 1.060s |
| main TOML/default 定向 | PASS，1.019s |
| `internal/backup` 全包 | PASS，1.970s |
| `internal/replication` 全包（含 RDB 编码守护） | PASS，57.650s |
| `internal/server` 全包 | PASS，36.992s |
| `cmd/boltDB` 全包 | PASS，1.150s |
| SAVE/BGSAVE/CONFIG/自动保存集成 | PASS，3.000s |
| gofmt / 生产 lint / 测试 lint | 无格式输出；均 0 issues |
| `go fix -diff ./...` / `go vet ./...` | 无 diff / PASS |
| `go tool govulncheck ./...` | No vulnerabilities found |

行为断言覆盖：默认保留全部、keep=1/2、当前文件不删、mtime 顺序、手工/临时文件保护、
失败 SAVE 不清理、非法 CONFIG SET 不污染生效值、启动非法值回退、REWRITE/TOML 往返、
INFO 清理计数。

## 6. 后续边界

- R5b `load-latest-rdb on-startup` 仍按需：必须处理空 Badger 库判定、已有数据保护、
  损坏文件与复制 FULLRESYNC 时序，不能复用本次清理逻辑直接上线。
- R5c 快照检查脚本仍可选。
- 本工作包未做全量发版门禁或 soak；若进入发版，按 R1 清单重新执行完整门禁。
