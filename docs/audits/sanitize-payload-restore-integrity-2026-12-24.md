# B4：sanitize-payload / RESTORE payload 深度完整性校验（2026-12-24）

按方案 `docs/plans/sanitize-payload-restore-integrity.md` 实施。执行前先纠正 backlog 的
理解偏差：`sanitize-payload` 与 Lua/module 无关，是 Redis `RESTORE` 的 RDB payload
深度完整性校验（`USER_FLAG_SANITIZE_PAYLOAD` / `rdbLoadObject` deep integrity validation）。
BoltDB 有 RESTORE，存在真实场景。

## Redis 语义基线（源码 + 本机 8.2.1 实测）

- 全局配置 `sanitize-dump-payload`：`no`（Redis 默认）/ `yes` / `clients`。
- ACL flag：`sanitize-payload`（默认）/ `skip-sanitize-payload`；`clients` 模式下
  `skip-sanitize-payload` 用户跳过（RDB 加载、master 复制路径也跳过）。
- `INFO` Stats 段：`dump_payload_sanitizations:<n>`（深度校验成功计数）。
- 基本校验（总是）：magic、版本、CRC64、**尾随垃圾字节拒绝**（实测 Redis 两种模式均拒）。

## 实现

### 1. 深度完整性校验（`internal/store/dump_restore.go`）

- 新增 `RestoreOptions{DeepValidation bool}` 与 `RestoreWithOptions(...)`；`Restore` 默认
  `DeepValidation: true`。
- 深度校验：在分配/迭代前用 `rdbExceedsRemaining` 校验集合声明长度不超过剩余可读字节数
  （每元素至少 1 字节），覆盖 LIST/SET/HASH/ZSET/GEO/STREAM（entries/fields/groups/
  consumers/pending）/TIMESERIES(8,16)。
- **预分配钳制（所有模式）**：`rdbPreallocHint` 把不可信 length 钳制到
  `min(length, buf.Len(), 4096)`——即使 `no` 模式也不做巨额预分配（修复真实 OOM 缺口：
  `make([]string, 0, length)` / `make([]ZSetMember, 0, length)` /
  `make(map[string]string, numFields)` / `make([]TimeSeriesDataPoint, 0, length)`）。
- 尾随垃圾：`restoreValueByType` 返回后 `buf.Len() != 0` → `errDumpPayload`（两模式均拒）。
- 计数器：`BotreonStore.dumpPayloadSanitizations`（成功深度校验 +1），
  `GetDumpPayloadSanitizations()` 读取。

### 2. 配置与 ACL flag 生效

- `internal/server/config_commands.go`：`sanitize-dump-payload` 默认 `yes`（**已声明安全增强
  偏差**，Redis 默认 `no`）；`CONFIG GET` 暴露；`CONFIG SET` 校验 `no|yes|clients`，非法值
  报 Redis 文案 `... argument(s) must be one of the following: no, yes, clients`。
- `InitRuntimeConfig` / `CONFIG SET` 同步调用 `h.Db.SetSanitizeDumpPayloadMode`（供复制重放
  路径使用）。
- `internal/server/key_commands.go` `handleRESTORE`：`restoreDeepValidation(state)` 按配置与
  当前用户 `SanitizePayload` flag 决定深度校验（`clients` + `skip-sanitize-payload` → 跳过）。
- `internal/store/write_command.go` 复制重放 `RESTORE`：`yes` 校验、`clients`/`no` 跳过
  （对应 Redis `CLIENT_MASTER` 在 clients 模式跳过）。
- `CONFIG REWRITE` 回写 `[server] sanitize-dump-payload`；TOML `[server]` 新增字段并在
  `main.go` 经 `InitRuntimeConfig` 加载。

### 3. INFO 统计

- `internal/server/info.go` Stats 段输出 `dump_payload_sanitizations:<n>`。

## 验证

- **pre-fix 判别红**（HEAD 快照 + 旧 API 测试，118）：
  `TestB4PrefixTrailingGarbageRejected` FAIL（尾随垃圾被接受）；
  `TestB4PrefixHugeLengthNoPrealloc` FAIL（声明 length=1<<20 触发 **16,777,768 字节**预分配）。
- **post-fix 定向绿**（118 `-race`）：store 新增 4 测试（含两种模式分配上界、0xFFFFFFFF
  级 length 快速拒绝、计数/模式语义）+ 既有 Dump/Restore 回归；server 新增 3 测试
  （配置默认/三值/非法值、RESTORE 矩阵 no/yes/clients×skip 用户、CONFIG REWRITE 回写与重启
  恢复）+ 既有 ConfigRewrite 回归。
- 本机 Redis 8.2.1 差分：CONFIG GET/SET 文案、flag 显示、尾随垃圾两模式拒绝、INFO 段位置。
- 全量门禁与静态门禁：见提交记录。

## 已声明边界

1. **默认 `yes`**（Redis 默认 `no`）：BoltDB 默认开启深度校验作为健壮性基线（安全增强偏差），
   已写入 `docs/dev/compatibility.md` 与方案。
2. BoltDB RDB 是自有简化格式（非 Redis listpack/ziplist），深度校验按自有格式的集合长度/结构
   定义，不追求与 Redis 字节级一致。
3. `redactArgs`（MONITOR/SLOWLOG 脱敏）与本项无关，未改动。

## 交付物

- `internal/store/dump_restore.go`、`internal/store/define.go`、`internal/store/write_command.go`
- `internal/server/config_commands.go`、`config_rewrite.go`、`key_commands.go`、`info.go`
- `cmd/boltDB/config.go`、`cmd/boltDB/main.go`
- 测试：`internal/store/dump_restore_sanitize_test.go`、`internal/server/sanitize_payload_test.go`
- 文档：`docs/plans/sanitize-payload-restore-integrity.md`、本报告、compatibility/TODO/backlog 更新
