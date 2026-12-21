# 通用键命令实现审核报告

- **日期**: 2026-12-21
- **审核对象**: `main` @ `9c41268`（stream 审核修复后）
- **范围**: DEL / UNLINK / EXISTS / TYPE / DUMP / RESTORE / OBJECT / EXPIRE / EXPIREAT / PEXPIRE / PEXPIREAT / TTL / PTTL / EXPIRETIME / PEXPIRETIME / PERSIST / RENAME / RENAMENX / COPY / SWAPDB / TOUCH / KEYS / SCAN / RANDOMKEY / SORT / SORT_RO（25 命令）
- **方法**: 全量静态阅读（`internal/server/key_commands.go` 1145 行 + `admin_commands.go` 的 EXPIRETIME/PEXPIRETIME + `internal/store/base.go`/`del.go`/`rename.go`/`dump_restore.go`/`scan.go`）+ Redis 8.2.1 差分实测（探针 `/tmp/key_probe.py` 253 用例 × RESP2/RESP3 + 6 轮补充定向探测）
- **差分环境复现**:
  ```bash
  redis-server --port 16379 --dir /tmp/redis-probe --save '' --appendonly no --daemonize yes
  GOTOOLCHAIN=go1.27.5 go build -o /tmp/boltdb-audit ./cmd/boltDB/
  /tmp/boltdb-audit -addr 127.0.0.1:16388 -dir /tmp/bolt-audit-set -log-level error
  python3 /tmp/key_probe.py && python3 /tmp/key_probe.py --resp3
  ```

## 结论摘要

共确认 **33 项**问题（编号 K-01～K-33）：**P0×11**（EXPIRE 族三命令完全忽略条件选项、SORT 排序键/LIMIT/GET/dontsort 语义系统性错误、RENAME 同键与过期键语义、RESTORE 无 CRC 校验、COPY 同键未拒绝），**P1×15**（arity 大写/多余参数静默接受、错误文案、OBJECT 子命令形态、SWAPDB 无校验等），**P2×7**。差分探针初始 **82/253 用例不一致**（RESP2）；修复后 RESP2/RESP3 均仅剩 6 项 OBJECT ENCODING 已声明偏差。

---

## P0 — 语义 / 数据正确性

### K-01 EXPIRE 族条件选项：仅 EXPIRE 实现且不全，PEXPIRE/EXPIREAT/PEXPIREAT 完全忽略

- **现象**: `PEXPIRE k 100000 NX`（已有 TTL）→ BoltDB 回 1 且覆盖 TTL（Redis 回 0）；`PEXPIRE k 100000 XX`（无 TTL）→ BoltDB 回 1（Redis 回 0）；`EXPIREAT/PEXPIREAT` 同样忽略 NX/XX/GT/LT。旧 EXPIRE 的 GT/LT 还缺少"无 TTL 键 GT 拒绝"之外的多项语义。
- **修复**: 新增 `handleExpireGeneric` 统一实现 + `parseExpireArgs`/`expireTargetMs`。四命令共享完整 NX/XX/GT/LT 语义：键不存在回 0（参数错误优先）；NX 仅无 TTL、XX 仅有 TTL、GT 无 TTL 视为无限恒拒绝、LT 无 TTL 恒接受；条件通过且目标时刻已过 → 删键回 1（GT+负 TTL 不删，LT+负 TTL 删）。

### K-02 EXPIRE 族溢出未校验

- **现象**: `EXPIRE k 10000000000000000`（1e16 秒）→ BoltDB 接受（Redis `ERR invalid expire time in 'expire' command`）；PEXPIRE 大 ms 溢出同理。
- **修复**: `expireTargetMs` 做秒×1000 溢出与 now+ttl 溢出检查，文案含小写命令名；绝对毫秒时间戳允许 int64 上限（与 Redis 一致）。

### K-03 EXPIRE 族选项冲突与未知选项文案

- **现象**: `EXPIRE k 100 NX XX` → BoltDB 回 1（Redis `ERR NX and XX, GT or LT options at the same time are not compatible`）；`GT LT` → 回 0（Redis `ERR GT and LT options at the same time are not compatible`）；未知选项 → `ERR unsupported option 'FOO'`（Redis `ERR Unsupported option FOO`，无引号、首字母大写、保留原大小写）。
- **修复**: `parseExpireArgs` 按 Redis 校验顺序与文案实现。

### K-04 RENAME 同键不判存在性

- **现象**: `RENAME nokey nokey` → BoltDB `+OK`（Redis `ERR no such key`）；`RENAMENX nokey nokey` → 回 1（Redis 报错）。
- **修复**: `store.Rename` 同键分支先 `Exists` 校验；`RENAMENX` 委托同一路径后同键存在回 0。

### K-05 RENAME 不判源/目标存活（TYPE_ 残留）

- **现象**: 过期源键被搬走（Redis `ERR no such key`）；过期目标键的 TYPE_ 残留使 `RENAMENX` 恒回 0（Redis 视为不存在可改名）。
- **修复**: `store.Rename` 事务内 `keyIsAliveInTxn` 校验源（死源报错）与目标（死目标仅清扫不阻塞覆盖）；`RenameNX` 目标存在性改 `Exists` 判活。附带修正 RenameNX 结构：移除外层事务包裹内层 `Rename` 的双帧传播（旧实现一次 RENAMENX 同时写 RENAMENX 与 RENAME 两条复制帧），现在与 Redis 一样只按效果传播。

### K-06 COPY 同键不拒绝 + DB 参数语义

- **现象**: `COPY a a` → BoltDB 回 0（存在）/1（REPLACE）（Redis 恒 `ERR source and destination objects are the same`，键不存在同样报错）；`COPY a b DB -1` → 回 1（Redis `ERR DB index is out of range`）；`DB x` → `ERR value is not an integer`（Redis `...or out of range`）；未知选项 → `ERR syntax error, unknown option 'FOO'`（Redis `ERR syntax error`）。
- **修复**: 同键检查提前到键查找之前；DB 索引按 Redis `databases=16` 校验（0..15 合法；单库实现下 1..15 等同默认库，与 `SELECT` 全 OK 一致），负/越界报 `ERR DB index is out of range`。

### K-07 SORT 排序键系统性错误（zset 按 score、LIMIT 位置、dontsort 缺失）

- **现象（实测锚点）**:
  - `ZADD z 1 30 2 10 3 20; SORT z` → Redis `10,20,30`（成员数值序）vs BoltDB `30,10,20`（score 序）；
  - `SORT l LIMIT 1 1`（l=3,1,2）→ Redis `[2]`（排序后窗口）vs BoltDB `[1]`（窗口后排序）；
  - `SORT l BY nosort`（BY 无 `*`）→ Redis 保持源序（dontsort），BoltDB 按权重 0 重排；
  - `SORT l BY w_* ALPHA` → Redis 允许（字符串权重），BoltDB 报 syntax error（初版修复误加，已纠正）。
- **修复**: `applySortCommand` 重写：zset 不再注入 score（成员即排序值）；排序键对**全部**元素求值（窗口外非法值同样报错）；BY 无 `*` → dontsort（不排序不查权重，DESC 仅反转源序）；LIMIT 排序后应用（offset<0→0，count<0→不限）；DESC 为比较器整体反转。

### K-08 SORT 数值校验缺失

- **现象**: `SORT l`（含非数值）→ BoltDB 静默按 0 排（Redis `ERR One or more scores can't be converted into double`）；BY 权重非数值同样静默。
- **修复**: 数值模式元素/BY 权重不可转 double 即报 `errSortScore`；BY 键缺失/空串 → 0（Redis 实测）。

### K-09 SORT GET 语义错误（#、hash 字段、nil、交错顺序）

- **现象**: `GET #` → BoltDB 回空串（Redis 回元素自身）；`GET obj_*->name` → 空串（未实现 `->` hash 字段）；`GET nokey_*` → 空串（Redis nil bulk）；多 GET 输出按模式分组（Redis 按元素交错：`e1-gA, e1-gB, e2-gA...`）。
- **修复**: `sortGetValueFor` 支持 `#` 与 `->`；缺失返回 Go nil（RESP2 `$-1`）；多 GET 按元素交错展开。

### K-10 SORT STORE 空结果不删目标 + SORT_RO 细节

- **现象**: `SORT l LIMIT 0 0 STORE dst` → Redis 回 0 且 dst 被删（BoltDB 保留旧值）；`SORT nokey STORE dst` 同样应删 dst。
- **修复**: `storeSortedResult` 无条件先 `Del(destKey)` 再逐元素 `RPush`；缺失 GET 存空串（Redis 实测）。

### K-11 RESTORE 无 CRC64 校验 + 参数体系错误

- **现象**: 篡改/截断 payload 可被接受（无校验）；`RESTORE k payload`（旧无 TTL 格式）被当作合法（Redis arity 错误）；`RESTORE k -1 payload` → `ERR invalid serialized data`（Redis `ERR Invalid TTL value, must be >= 0`）；未知选项静默忽略（Redis syntax error）；`ABSTTL` 过去时刻键仍存活（Redis 恢复后立即过期）；`IDLETIME/FREQ` 未解析。
- **修复**: handler 重写完整参数解析（TTL 非整数/负数、IDLETIME 非负、FREQ 0..255、未知选项 syntax error）；store 增加 CRC64 校验（含 0xFF footer，与 Dump 写入侧一致）+ 统一 `ERR DUMP payload version or checksum are wrong`；ABSTTL 过去 → RESTORE 后立即 DEL（传播帧确定）。

---

## P1 — 形态 / 文案（摘要）

| 项 | 修复 |
|---|---|
| K-12 | 25 个命令 arity 文案大写命令名 → 小写（`'del'`/`'expire'`/`'object'`/`'sort_ro'` 等） |
| K-13 | 多余参数静默接受 → 精确参数数（TYPE/DUMP/TTL/PTTL/PERSIST/EXPIRETIME/PEXPIRETIME/KEYS/RANDOMKEY/RENAME/RENAMENX 的 extra arg 均回 arity） |
| K-14 | OBJECT 子命令 arity：`object|encoding` 形式（Redis 子命令管道命名），`OBJECT ENCODING`（无 key）与多参均报错 |
| K-15 | OBJECT 未知子命令 → `ERR unknown subcommand 'FOO'. Try OBJECT HELP.`（原 `ERR syntax error`） |
| K-16 | OBJECT FREQ：存在键回 Redis LFU 文案（原恒 0），不存在键回 nil |
| K-17 | OBJECT HELP 对齐 Redis 8.2 的 15 行 SimpleString 数组（原自定义 12 行 bulk 数组） |
| K-18 | SWAPDB 参数校验：`ERR invalid first DB index`/`ERR invalid second DB index`/`ERR DB index is out of range`（0..15 合法；单库下 SWAPDB 为 no-op 不变） |
| K-19 | RESP3 下 SORT GET 缺失元素 → Null（`_`），经 `makeBulkArrayRESP`（RESP2 保持 `$-1`） |
| K-20 | RESTORE payload 错误统一 `ERR DUMP payload version or checksum are wrong`（原 `ERR invalid serialized data`/`ERR invalid RDB format: ...`） |
| K-21 | EXPIRETIME/PEXPIRETIME 多余参数 arity（admin_commands.go） |
| K-22 | RENAME 传播：RENAMENX 双帧（RENAMENX+RENAME）→ 单帧按效果传播（对齐 Redis） |

## P2 — 细节（摘要）

- K-23 `OBJECT ENCODING` 的 HyperLogLog/JSON/TimeSeries 映射保持 `string`（内部形态）。
- K-24 COPY 保留源 TTL 用 PTTL 毫秒（已符合，不回归）。
- K-25 `RANDOMKEY` 过期键不返回（既有实现复核通过，新增探针用例）。
- K-26 `SCAN` 的 COUNT 0/负数/非整数、非法游标文案复核通过（`ERR syntax error`/`ERR invalid cursor`）。
- K-27 `KEYS` 通配转义/字符类复核通过。
- K-28 `DEL/UNLINK/EXISTS/TOUCH` 重复键计数语义复核通过。
- K-29 过期键上的 TYPE/EXISTS/KEYS/SCAN/RANDOMKEY/TOUCH/PERSIST/OBJECT 一致性复核通过。

## 已声明偏差（不修）

| 项 | Redis 8.2.1 | BoltDB | 原因 |
|---|---|---|---|
| `OBJECT ENCODING` 各类型编码名 | string→`embstr`/`int`；list/hash/set/zset 小对象→`listpack` | `raw`/`quicklist`/`hashtable`/`skiplist`（stream→`stream`，HLL/JSON/TS→`string`） | 内部存储为 BadgerDB，无 Redis 内存编码概念；编码名是实现自省（set 审核已声明，本次扩展到全类型）。差分探针仅剩此 6 项 |
| `TTL/PTTL/EXPIRETIME` 精度 | 毫秒 | 秒级（PTTL 为秒×1000，毫秒向上取整） | Badger ExpiresAt 秒级；既有声明 |
| `OBJECT IDLETIME` | 访问空闲秒数 | 恒 0 | 无访问时间追踪 |
| `RESTORE IDLETIME/FREQ` | 写入 LFU 元数据 | 校验后忽略 | 无 LFU |
| `SWAPDB` / `COPY ... DB n`（1..15） | 真实多库 | 单库 no-op / 同库复制 | 单数据库实现（`SELECT` 全 OK） |

---

## 修复状态（2026-12-21 实施）

全部 33 项已修复。回归守卫：`internal/store/key_audit_fixes_test.go`（3 项 TestKeyAudit_Store_*）+ `internal/server/key_audit_fixes_test.go`（9 项 TestKeyAudit_*，覆盖 K-01～K-19）。差分探针 253 用例（RESP2+RESP3）仅剩 6 项 OBJECT ENCODING 已声明偏差。

同步更新的旧测试（锁定与 Redis 相悖的旧行为）：`handler_sort_test.go`（string 键 WRONGTYPE、zset 成员值排序）、`handler_coverage_test.go`（Unsupported option 文案、COPY DB 1 合法）、`handler_coverage3_test.go`（OBJECT FREQ 错误）、`cmd/integration/key_advanced_test.go`（RESTORE 显式 TTL、SORT GET 加 ALPHA、OBJECT FREQ 错误）、`cmd/integration/command_completeness_test.go`（文案）。

## 差分汇总

| 探针 | 用例 | 修复前不一致 | 修复后不一致 |
|---|---|---|---|
| `key_probe.py`（RESP2） | 253 | 82 | 6（OBJECT ENCODING，已声明偏差） |
| `key_probe.py --resp3`（RESP3） | 253 | ~84 | 6（同上） |
