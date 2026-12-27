# R5b RDB 启动恢复（2026-12-27）

## 1. 范围与结论

实现 `load-latest-rdb = "on-startup"`：进程启动时，如果本地 Badger 物理上没有用户
`TYPE_` 记录，则从备份目录选择 mtime 最新的受管 `dump_*.rdb[.gz]`，完整预验后加载。
默认 `off`，不改变现有启动行为；已有数据绝不合并或覆盖。

本工作包未发版、未部署；线上仍为 v8.65.0，未操作任何常驻实例或线上快照。

## 2. 安全契约

- 仅支持 `off` / `on-startup`（大小写规范化）；空值等价 off。CONFIG SET 拒绝其他值，
  启动配置非法时告警回退 off。
- CONFIG SET 只改变下次启动行为，不在运行中立即加载；CONFIG REWRITE 后可由下一次重启使用。
- 空库判断使用物理 `TYPE_` 记录，不用 `DBSize=0`：即使所有逻辑键已过期，只要物理记录仍在，
  也按非空处理并跳过快照恢复。
- 非空库直接跳过，不要求备份目录存在；空库启用后找不到受管快照则启动失败，避免静默以空库服务。
- 最新快照只从普通文件 `dump_*.rdb` / `dump_*.rdb.gz` 中选择，mtime 相同按文件名确定性决胜；
  手工文件、目录与 `.dump-*.rdb.tmp` 不参与。
- 先在独立临时 Badger 库完整执行 RDB 加载预验，再加载目标空库。损坏快照直接启动失败，
  不在目标库留下部分解析结果，也不静默回退到较旧快照。
- 主流程在 `NewReplicationManager` / `StartSlaveReplication` 之前完成恢复；后续若配置副本，
  仍按正常 PSYNC/FULLRESYNC 以主节点为准。本功能不恢复或伪造复制游标。
- 临时库预验需要额外一次完整解析、临时磁盘与启动时间，仅显式开启时付出。

## 3. Pre-fix 判别证据

新增 `internal/backup/startup_restore_test.go` 与
`internal/server/save_bgsave_startup_restore_test.go`。旧实现于 118 以 `-race` 运行：

- 四个启动恢复用例均因 `RestoreManager` 不支持启动恢复而 FAIL；
- `TestLoadLatestRDBConfig` 因 CONFIG GET 返回空数组而 FAIL；
- TOML 配置字段用例同步加入 `cmd/boltDB/config_test.go`。

## 4. 实现面

- `internal/store/scan.go`：`HasAnyUserKey` 物理判空；
- `internal/backup/startup_restore.go`：模式解析、最新快照选择、非空跳过、临时库预验、目标加载；
- `internal/backup/restore.go`：抽取统一 RDB/gzip 读取 helper，并去掉重复 Close 的错误日志；
- `cmd/boltDB/main.go`：在复制初始化前执行启动恢复；
- `internal/server/config_commands.go`、`config_rewrite.go`：CONFIG GET/SET、启动校验与 REWRITE；
- `cmd/boltDB/config.go`：TOML 字段与配置模板。

## 5. 验证（118 编译容器）

| 门禁 | 结果 |
|---|---|
| 启动恢复 post-fix 定向 | 4 项 PASS，包结果 1.166s |
| CONFIG post-fix 定向 | PASS，1.065s |
| main TOML/default 定向 | PASS，1.026s |
| 真实二进制首次启动 | 空库恢复后 `GET startup:key = recovered` |
| 真实二进制第二次启动 | 修改为 changed 后重启仍 `changed`，证明非空跳过 |
| backup 全包（含过期物理记录判空） | PASS，3.669s |
| store 全包 `-race` | PASS，98.805s |
| replication 全包 `-race` | PASS，56.184s |
| server 全包 `-race` | PASS，33.863s |
| main 全包 `-race` | PASS，1.159s |
| SAVE/BGSAVE/CONFIG 集成 `-race` | PASS，2.697s |
| gofmt / 生产 lint / 测试 lint | 无格式输出；均 0 issues |
| `go fix -diff` / `go vet` | 无 diff / PASS |
| govulncheck | No vulnerabilities found |

首次真实进程测试因容器没有 `redis-cli` 未能执行客户端命令；日志确认服务已正常监听。
改用 Python raw-RESP 后，同一端到端场景完整通过，未将该夹具问题计为产品失败。

## 6. 边界与后续

- R5c `scripts/rdb_snapshot.sh` 快照列举/校验工具仍是独立可选项。
- 预验和目标加载是两阶段保护，不是将 Badger 数据目录原子替换；目标加载若发生实际 I/O 错误，
  启动仍失败，不会转为提供部分数据。
- 未做发版全量门禁或 soak；进入发版时按 R1 清单重新执行。
