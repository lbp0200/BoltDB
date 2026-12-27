# R5c RDB 快照运维工具（2026-12-27）

## 1. 范围与结论

实现只读快照运维工具 `scripts/rdb_snapshot.sh`，底层为 `cmd/rdbcheck`：

```bash
scripts/rdb_snapshot.sh list [backup_dir]
scripts/rdb_snapshot.sh latest [backup_dir]
scripts/rdb_snapshot.sh validate <path|latest> [backup_dir]
```

默认目录为 `$BOLTDB_BACKUP_DIR`（未设置则 `./backup`）；设置 `RDBCHECK_BIN` 可直接使用
预编译二进制，避免在运维机器上编译。脚本保留调用方 cwd，不连接或修改运行中的数据库。

本工作包未发版、未部署；线上仍为 v8.65.0。

## 2. 行为契约

- `list`：仅列受管普通文件 `dump_*.rdb` / `dump_*.rdb.gz`，按 mtime 从新到旧，
  同名时间按文件名降序；输出 RFC3339 时间、字节大小、路径。手工文件、目录、`.tmp` 不列出。
- `latest`：输出同一排序下的最新路径，与 R5b 启动恢复选择顺序一致；无快照/目录不可读返回非零。
- `validate`：读取指定快照，或 `latest [backup_dir]` 指定的最新快照，在独立临时 Badger 库
  完整加载并校验 CRC/解析路径；成功输出 `OK\t<path>`，损坏返回非零。
- 校验不修改快照、不触碰运行实例；临时库在校验后删除。
- 参数错误退出码 2，目录/快照/校验错误退出码 1；没有 Go 且未设置 `RDBCHECK_BIN` 时退出码 127。
- 入口脚本不是替代 RDB 复制/备份流程，也不声称校验 RDB 与另一实例的键级一致性。

## 3. Pre-fix 判别证据

新增：

- `internal/backup/rdb_snapshot_test.go`；
- `cmd/rdbcheck/main_test.go`；
- `scripts/rdb_snapshot_test.sh`。

旧实现于 118 执行，导出 API 未定义、`cmd/rdbcheck.run` 未定义、脚本不存在，三类均 FAIL。

## 4. 实现面

- `internal/backup/rdb_snapshot.go`：`RDBSnapshotInfo`、`ListManagedRDBSnapshots`、
  `LatestRDBSnapshot`、`ValidateRDBSnapshot`；
- `internal/backup/startup_restore.go`：R5b 最新选择复用同一导出 API；
- `internal/backup/restore.go`：RDB/gzip 读取提取为包级 helper，供恢复和校验共用；
- `cmd/rdbcheck/main.go`：最小 CLI，分离参数处理与输出以便测试；
- `scripts/rdb_snapshot.sh`：稳定 shell 入口，支持 `RDBCHECK_BIN`；
- `scripts/rdb_snapshot_test.sh`：可重复执行的脚本功能测试。

## 5. 验证（118 编译容器）

| 门禁 | 结果 |
|---|---|
| API 定向 `-race` | 3 项 PASS，包结果 1.088s |
| CLI 定向 `-race` | 2 项 PASS，1.139s |
| 脚本端到端 | `RDB_SNAPSHOT_SCRIPT_OK` |
| backup/store/replication/server/main/rdbcheck 全包 | 3.471s / 94.006s / 56.287s / 32.224s / 1.151s / 1.109s，全绿 |
| SAVE/BGSAVE/CONFIG 集成 `-race` | PASS，3.400s |
| gofmt / 生产 lint / 测试 lint | 无格式输出；均 0 issues |
| go fix / go vet | 无 diff / PASS |
| 两个 shell 脚本 `bash -n` | PASS |
| govulncheck | No vulnerabilities found |
| 仓库外 + `RDBCHECK_BIN` + `validate latest` | `EXTERNAL_VALIDATE:OK` |
| 校验前后快照 mtime/大小 | `SNAPSHOT_MTIME_UNCHANGED:yes` |

首次静态门禁发现 4 处 CLI 输出错误返回值未检查，已补齐 errcheck 并重跑全部门禁与 CLI 测试。
