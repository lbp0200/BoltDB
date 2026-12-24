# B4 执行方案：sanitize-payload（RESTORE/DUMP payload 深度完整性校验）

> 登记：backlog `docs/plans/backlog-by-demand.md` B4。
> 本文是**执行方案**（未实施）。规划日期 2026-12-24，基线 HEAD `adb58c4`。

## 0. 先纠正 backlog 的理解偏差

backlog 原文写「无 Lua/module payload 场景」。**这个理解是错的**——Redis 的
`sanitize-payload` 与 Lua/module **无关**，也不是 MONITOR/SLOWLOG 脱敏（那是另一套
`redactArgs`，已实现）。它是 **RESTORE/DUMP 命令的 RDB payload 深度完整性校验**
（deep integrity validation，反序列化安全）。

证据（Redis 8.2.1 源码 `server.h`）：
```c
#define USER_FLAG_SANITIZE_PAYLOAD      /* deep RESTORE payload sanitization */
#define USER_FLAG_SANITIZE_PAYLOAD_SKIP /* skip the deep sanitization of RESTORE payload */
```

**BoltDB 有 RESTORE，因此存在真实场景**（接受不可信 DUMP payload 时的反序列化安全）。
本方案据此重新定位 B4。

## 1. Redis 真实语义（源码 + 本机 8.2.1 实测）

### 1.1 三层结构

| 层 | 项 | 值/行为 |
|---|---|---|
| 全局配置 | `sanitize-dump-payload` | `no`（默认）/ `yes` / `clients`，`CONFIG SET` 可运行时改 |
| ACL 用户 flag | `sanitize-payload`（默认）/ `skip-sanitize-payload` | `clients` 模式下决定是否跳过深度校验 |
| 统计 | `INFO` → `dump_payload_sanitizations` | 深度校验执行次数 |

### 1.2 深度校验触发逻辑（`rdb.c rdbLoadObject`）

```c
deep = (sanitize_dump_payload == SANITIZE_DUMP_YES);
if (sanitize_dump_payload == SANITIZE_DUMP_CLIENTS) {
    skip = server.loading                              // RDB 加载跳过
        || current_client 来自 master                   // 主从复制 RESTORE 跳过
        || current_client->user 带 skip-sanitize-payload; // ACL skip 用户跳过
    deep = !skip;
}
```

- `no`：不做深度校验（**Redis 默认**）。
- `yes`：总是做。
- `clients`：仅对来自普通客户端的 RESTORE 做；RDB 加载、主从复制、`skip-sanitize-payload` 用户跳过。

### 1.3 基本校验 vs 深度校验

- **基本校验**（`cluster.c verifyDumpPayload`，RESTORE 总做）：RDB magic、版本、CRC64 校验和。
- **深度校验**（`rdbLoadObject` 内 `deep_integrity_validation`）：反序列化每个对象时校验
  结构完整性与长度合法性，防恶意/损坏 payload 致内存损坏；命中计入 `dump_payload_sanitizations`。

## 2. BoltDB 现状核查

| 项 | 现状 |
|---|---|
| `SanitizePayload` ACL 字段 | **死 flag**——`rules.go` 可 SETUSER、`types.go` 可 GETUSER 显示，但**无任何代码读取它产生行为** |
| RESTORE 基本校验 | 已有：`dump_restore.go` 校验 RDB magic `REDIS` + CRC64 footer + 版本（对齐 Redis `verifyDumpPayload`） |
| `sanitize-dump-payload` 全局配置 | **无** |
| 深度完整性校验 | **缺失且存在真实缺口**：反序列化直接用不可信长度字段分配内存 |
| `dump_payload_sanitizations` 统计 | **无** |

### 2.1 真实安全缺口（本方案核心动机）

`internal/store/dump_restore.go` 反序列化时，长度字段来自客户端提供的 RDB payload（不可信）：

```go
length, err := readRDBLength(buf)      // length 不可信
members := make([]string, 0, length)   // 直接按 length 预分配 → 恶意 length=2^60 致 OOM
```

同类点：`make([]ZSetMember, 0, length)`（L762）、list/hash/set/stream 的 `numEntries/numFields/numGroups/nCons`
等（L677~880）。恶意或损坏的 DUMP payload 可致 **OOM / 越界读 / 超长循环**。

## 3. 实现方案（分三阶段）

### 阶段 1：反序列化深度完整性校验（核心安全价值，独立可交付）

在 `dump_restore.go` 增加深度校验层，对所有不可信长度/结构做约束：

1. **长度上限**：`readRDBLength` 之后、按 length 分配内存之前，校验
   `length <= 剩余可读上限`（每元素至少 1 字节 ⇒ `length <= buf.Len()`）且
   `length <= 绝对上限`（如 `1<<28`，防 2^60 级 OOM）。
2. **字符串长度**：`readRDBString/readRDBBytes` 的 length 不得超过 `buf.Len()`。
3. **结构完整性**：list/zset/hash/stream 的声明元素数与实际可读字段数一致；
   嵌套结构（stream group/consumer）逐层校验。
4. **类型合法性**：`typeByte` 必须落在已知集合（已有 `default` 分支兜底，保留）。

> 校验失败统一返回 `errDumpPayload`（与 Redis「DUMP payload version or checksum are wrong」
> 对应的 BoltDB 文案），不新增错误类型。
> **默认开启**此校验（见 §5 边界：Redis 默认 `no` 不做，但 BoltDB 选择默认开启深度校验作为
> 健壮性基线，属于**有意的安全增强偏差**，需在文档声明）。

### 阶段 2：`sanitize-dump-payload` 全局配置 + ACL flag 生效

1. 新增全局配置 `sanitize-dump-payload` = `no|yes|clients`（默认 `no`，对齐 Redis）：
   `cmd/boltDB/config.go` 增加字段 + `CONFIG SET/GET` + `CONFIG REWRITE` 回写。
2. `restoreValueByType`/反序列化入口按 §1.2 逻辑决定是否执行阶段 1 的深度校验：
   - `no` → 不做（仅基本 magic+CRC 校验）；
   - `yes` → 总做；
   - `clients` → RDB 加载 / 主从复制 / `skip-sanitize-payload` 用户跳过，其余做。
3. 让 ACL `SanitizePayload` flag **真正生效**：`skip-sanitize-payload` 用户在 `clients`
   模式下跳过深度校验（`handleRESTORE` 需把当前用户 flag 透传到 store 层——
   经 `restoreValueByType` 的调用上下文参数，而非全局变量）。

### 阶段 3：`INFO dump_payload_sanitizations` 统计

`internal/server/info.go` 增加 `dump_payload_sanitizations` 计数（store 层原子计数器，
深度校验每执行一次 +1），`INFO`/`INFO everything` 输出。

## 4. 测试方案

- **阶段 1 判别测试**（pre-fix 红 → post-fix 绿）：构造恶意 DUMP payload——
  超大 length 字段（`2^60`）、length 超过剩余字节、嵌套结构字段数不符、非法 typeByte；
  断言返回 `errDumpPayload` 且**不 panic / 不 OOM**（用 `-race` + 受限 GOMEMLIMIT 验证）。
  合法 DUMP→RESTORE 往返不受影响。
- **阶段 2**：`CONFIG SET sanitize-dump-payload no/yes/clients` 行为矩阵 ×
  `sanitize-payload`/`skip-sanitize-payload` 用户 × RESTORE；主从复制路径在 `clients` 下跳过校验。
- **阶段 3**：深度校验后 `INFO` 计数递增。
- 本机 Redis 8.2.1 差分：`CONFIG GET`、flag 显示、合法/非法 RESTORE 行为。
- 全量 118 `-race -p=1` + 静态门禁。

## 5. 边界与决策点（实施前需确认）

1. **默认行为**：Redis 默认 `no`（不做深度校验）。BoltDB 有两个选择——
   (a) 严格对齐 Redis 默认 `no`，深度校验仅在 `yes/clients` 下开启；
   (b) **默认开启深度校验**作为健壮性基线（安全增强偏差，文档声明）。
   倾向 (b)：深度校验防 OOM 的价值高于其与 Redis 默认行为的偏差成本，但需在
   `docs/dev/compatibility.md` 明确标注。
2. **性能开销**：大 payload 深度校验逐字段遍历有开销；`no` 模式保留零开销路径。
3. **BoltDB RDB 扩展类型**：深度校验按 BoltDB 自有 RDB 类型定义（含 stream 等扩展），
   不追求与 Redis RDB 字节级一致。
4. **与 redactArgs 的关系**：互不相干。`redactArgs`（MONITOR/SLOWLOG 按命令脱敏）已实现，
   本方案不动它。

## 6. 交付物（实施时）

- `internal/store/dump_restore.go`：深度校验层 + 计数器。
- `internal/server/key_commands.go`（`handleRESTORE`）：用户 flag 透传。
- `cmd/boltDB/config.go`、`internal/server/config_commands.go`、`config_rewrite.go`：全局配置。
- `internal/server/info.go`：统计输出。
- 测试：`internal/store/dump_restore_sanitize_test.go`、配置/ACL 矩阵、INFO 断言。
- 报告：`docs/audits/sanitize-payload-restore-integrity-2026-12-24.md`，更新 TODO 与 backlog。

## 7. 验收标准

- 恶意/损坏 DUMP payload（超大 length、截断、结构不符、非法类型）一律安全返回
  `errDumpPayload`，**不 panic、不 OOM、不越界**。
- `sanitize-dump-payload` 三值 × ACL flag 行为矩阵与 Redis 一致。
- `INFO dump_payload_sanitizations` 正确计数。
- 118 全量 + 静态门禁全绿。
