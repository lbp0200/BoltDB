# String 类型实现审核报告

- **日期**: 2026-12-20
- **审核对象**: `main` @ `4d99102`
- **方法**: 全量静态阅读（`internal/store/string.go` 1500 行、`compression.go` 246 行、`lcs.go` 239 行、`internal/server/string_commands.go` 655 行、`bitmap_commands.go` 452 行、`queued_commands.go` 的 `parseSetOptions`/`setKeyWithOpts`、以及 `dump_restore.go`/`rename.go`/`del.go`/`cleanup.go`/`memory.go`/`define.go`/`write_command.go`/`replication/rdb.go` 中的 string 路径）+ Redis 8.2.1 差分实测（本机 16379 vs BoltDB 16388，探针 `/tmp/string_probe{,2,3,4,5,6}.py` 共 182 个探针，100 处不一致，归并 20 项）+ redis-cli 定点复核。
- **差分环境复现**:
  ```bash
  redis-server --port 16379 --dir /tmp/redis-probe --save '' --appendonly no --daemonize yes
  GOTOOLCHAIN=go1.27.5 go build -o /tmp/boltdb-audit ./cmd/boltDB/
  rm -rf /tmp/bolt-audit-str && /tmp/boltdb-audit -addr 127.0.0.1:16388 -dir /tmp/bolt-audit-str -log-level error
  for f in string_probe{,2,3,4,5,6}.py; do python3 /tmp/$f; done
  ```
  探针覆盖：基础 GET/SET/DEL 语义、MGET/MSET/MSETNX、SET 选项（NX/XX/GET/EX/PX/EXAT/PXAT/KEEPTTL 及冲突组合）、GETEX/GETDEL、INCR/DECR/INCRBY/DECRBY/INCRBYFLOAT、APPEND/STRLEN/GETRANGE/SETRANGE、类型/过期交互（对 hash/list/set/zset 与过期哈希/列表）、BIT 家族（SETBIT/GETBIT/BITCOUNT/BITPOS/BITOP/BITFIELD/BITFIELD_RO）、LCS、压缩魔法数碰撞、TTL 保留、DUMP/RESTORE、RENAME/COPY、arity/错误文案。

## 结论摘要

共确认 **20 项**：**P0×4**（压缩魔数碰撞使写入的值读不出且 SAVE 失败；string 写命令静默把异类型键改成 string 并丢失容器数据；`SET` NX/XX/GET 类型与条件语义错；原地修改丢 TTL 使键永不过期），**P1×10**（过期容器键上 string 命令误报 WRONGTYPE；MGET 语义；BITFIELD 位序/回复形态/越界写入；BITPOS/BITCOUNT；SETBIT/GETBIT/BITOP；LCS 形态与缺失键；INCR 家族解析/溢出/精度；SETRANGE 边界；GETEX/RESTORE 选项与 TTL；arity 过松），**P2×6**（读命令吞错、存储层卫生、INCRBYFLOAT nan 文案、SET/复制细节、LCS 算法限制、文档声明）。

根因集中在四类：
1. **压缩格式靠魔数前缀自识别，且写路径允许把未压缩原文（可能以 `SNAP`/`LZ4\x01`/`ZSTD` 开头）写入同一键空间**（与 list LS-05 同族，但 string 的写路径也参与）；
2. **string 写命令的类型检查/判活分散且大部分缺失**（`SETRANGE`/`SETBIT`/`BITOP`/`BITFIELD`/`INCRBYFLOAT` 直接以不存在值创建；`SETNX`/`GETSET`/`MSETNX`/`MGET` 只看 `STRING:<key>` 值键不看 `TYPE_`；`SET` 选项把 `Get` 的 `ErrWrongType` 当不存在）；
3. **原地修改用 `txn.Set` 覆盖整条 Badger entry，静默清掉键级 TTL**（Redis 在 APPEND/SETRANGE/SETBIT/INCR/INCRBYFLOAT/BITFIELD 上保留 TTL）；
4. **BIT/LCS 子系统的语义与 RESP 形态未对齐 Redis 8.2.1**（BITFIELD 用 LSB-first 且回复为标量/字符串；BITPOS 默认终点与空串；LCS IDX 形态与缺失键）。

---

## P0 — 数据正确性 / 持久化

### ST-01 压缩魔数碰撞：`SET` 成功但读不出，SAVE/FULLRESYNC 失败

- **位置**: `compression.go:51 decompressData`（按 4 字节魔数 `SNAP`/`LZ4\x01`/`ZSTD` 猜解压）、`compression.go:171 shouldCompress`/`:180 setValueWithCompression`/`:196 setEntryWithCompression`（`len>=64` 且压缩后不变小时**存原始值**）；读侧全部走 `getValueWithDecompression`/`getStringBytes`/`decompressData`；`replication/rdb.go:690 readStringInTxn` 也调 `DecompressData`。
- **现象**（T160/T161/T177/T178/T176）:
  | 操作 | Redis 8.2.1 | BoltDB |
  |---|---|---|
  | `SET k "SNAP"+120 随机字符`（不可压缩）→ `GET k` | 原值 | `ERR snappy decompress error: snappy: corrupt input` |
  | 同上 → `STRLEN k` | 124 | `0` |
  | 同上 → `MGET k` / `APPEND k !` | 原值 / 125 | 同 snappy 错 |
  | `LZ4\x01` 前缀 | 正常 | `ERR lz4 decompress error: lz4: bad magic number` |
  | `ZSTD` 前缀 | 正常 | `ERR zstd decompress error: invalid input: magic number mismatch` |
  | 同上后 `SAVE` | `OK` | `ERR generate RDB failed: 生成RDB失败: 获取字符串值失败 key=k: snappy decompress error: snappy: corrupt input` |
  | 同上后 `DUMP`→`RESTORE`→`GET` | 正常 | `GET` 触发同样 snappy 错（值在库里仍是坏形态） |
  - 触发条件：值长度 ≥64（`shouldCompress`）且压缩后不小于原长（随机/高熵内容）且前 4 字节恰为三个魔数之一（或人为构造）。UB 值如加密串/base64 随机串 4 字节碰撞概率可构造。
- **影响**: 单条用户数据即可让读/写/统计/持久化全链路失败（SAVE 失败 → 后续快照/复制劫持）。
- **修复方向**:
  - 写入侧加**显式压缩标记**（例如统一容器前缀，或把压缩结果包一层不可与明文冲突的 header/独立元键），禁止 `decompressData` 对未标记原文按魔数猜测；或
  - 彻底**引用计数/独立压缩 flag**（像 hash HA-06 / list LS-05 的统一处理）：存储层加 `compressed` 标志位（键后缀/值首字节 escape：原文若以魔数开头先转义）。
  - 至少不能把「原文=魔数开头」写入不带逃逸的同一键空间；RDB `readStringInTxn` 同步修。

### ST-02 string 写命令在异类型键上静默覆盖 TYPE_、丢失容器数据

- **位置**:
  - `SetRange`（`string.go:602`）——无任何类型检查；
  - `BitField`（`string.go:1069`）→ `saveBitFieldData`（`:1477`）——无类型检查，`getStringBytes` 把异类型当空串，**只读 GET 越界也会扩长并写回 TYPE_=string**；
  - `SetBit`/`BitOp`（`string.go:690`/`:814`）——无类型检查；
  - `INCRBYFLOAT`（`string.go:428`）——无任何 TYPE_ 检查；
  - `GetSet`（`string.go:148`）——只查 `STRING:<key>` 值键，异类型返回 `""` 并覆盖 TYPE_；
  - `SetNX`/`MSetNX`（`string.go:119`/`:250`）——只查值键，异类型视为不存在并覆盖；
  - `GetBit`/`BitCountWithUnit`/`BitPosWithUnit`（`:666`/`:746`/`:920`）——无类型检查（只读，但返回 0/-1 而非 WRONGTYPE）。
- **现象**（T38/T40/T42/T44/T104/T116/T124/T185/T188/T213/T212/T66/T67）:
  | 场景 | Redis 8.2.1 | BoltDB |
  |---|---|---|
  | `HSET h f v; SETRANGE h 0 x` | `WRONGTYPE`，h 仍 hash | 返回 1，**h 变 string**（hash 数据变孤儿） |
  | `HSET h f v; SETBIT h 0 1` | `WRONGTYPE` | 返回 0，**h 变 string** |
  | `HSET h f v; BITFIELD h GET u8 0` | `WRONGTYPE` | 返回 0，**h 变 string**（只读命令写坏类型） |
  | `HSET h f v; BITOP AND d a h` | `WRONGTYPE` | 成功（h 当空串） |
  | `HSET h f v; INCRBYFLOAT h 1` | `WRONGTYPE` | 返回 1.0，**h 变 string** |
  | `HSET h f v; GETSET h x` / `SETNX h x` / `MSETNX h x y z` | WRONGTYPE / 0 / 0 | `""`+变 string / 1+变 string / 1+变 string |
  | `HSET h f v; GETBIT h 0` / `BITCOUNT h` / `BITPOS h 1` | `WRONGTYPE` | `0` / `0` / `-1` |
  | `RPUSH l x; GETSET l v` / `SETNX l v` | `WRONGTYPE` / 0 | `""` 覆盖 / 1 覆盖 |
- **影响**: 任意 string 命令可把 hash/list/set/zset 键改成 string 且旧容器存储键全部泄漏（孤键永久残留，MEMORY/DBSIZE 之外不可见）；`BITFIELD GET` 这类只读命令也会破坏键类型。
- **修复方向**: 统一 `stringWriteCheckInTxn(txn, key)`（照 hash HA-01/LS-07b）：`keyIsAliveInTxn` 判活 → 活非 string 返回 `ErrWrongType`（事务内，修 TOCTOU）→ 死键清扫任意旧类型残留后按新键处理；读路径 `stringReadCheckInTxn`（Get/StrLen/GetRange/GetBit/BitCount/BitPos/BitField GET/BitField_RO/GetSet 的读旧值/MGet 单键除外）。`GetSet`/`SetNX`/`MSetNX` 覆盖同类型外的异类型时先清扫旧容器。

### ST-03 `SET` 的 NX/XX/GET 类型与条件语义错误

- **位置**: `queued_commands.go:765 setKeyWithOpts`（先 `h.Db.Get(key)`，把 `ErrWrongType` 当不存在 → `exists=false`）；`queued_commands.go:670 parseSetOptions`（不拒绝互斥选项）。
- **现象**（T170/T172/T201/T204/T209/T210/T211 + redis-cli）:
  | 场景 | Redis 8.2.1 | BoltDB |
  |---|---|---|
  | `HSET h f v; SET h x GET` | `WRONGTYPE`，h 仍 hash | 回 nil，**h 变 string** |
  | `HSET h f v; SET h x NX` | nil（不改） | `OK`，**h 变 string** |
  | `HSET h f v; SET h x XX` | `OK`（h 变 string） | nil（不改） |
  | `SET k old; SET k new NX GET` | 返回旧值 `old`（不改） | nil |
  | `SET k v EX 1 PX 1000` | `ERR syntax error` | `OK`（PX 生效） |
  | `SET k v EX 1 KEEPTTL` / `KEEPTTL EX 1` | `ERR syntax error` | `OK` |
  | `SET k v EXAT 0` / `PXAT 0` | `ERR invalid expire time in 'set' command` | `OK`（立即删/伪 TTL） |
  | `SET k v PX 500` / `PXAT now+500ms` | 存在（TTL≈500ms） | **EXISTS=0**（`ttl < time.Second` 分支走 `ExpireAt(key,1)` 立即删） |
- **影响**: NX 语义反转（覆盖已有异类型键）、XX 对异类型失效、GET 不报 WRONGTYPE 反而破坏数据；任意 `PX<1000` / 近未来 `PXAT` 的键直接消失。
- **修复方向**: `setKeyWithOpts` 先做事务内判活（`keyIsAliveInTxn` + 当前类型）：
  - 存在异类型 + GET → WRONGTYPE（不改写）；
  - 异类型 + NX → nil（不改写）；异类型 + XX → 覆盖（清扫旧容器）；
  - `NX GET` 存在 string → 返回旧值；
  - `parseSetOptions` 记录已出现的选项族：EX/PX/EXAT/PXAT 互斥（第二次出现报 syntax error，含与 KEEPTTL 互斥）、NX 与 XX 互斥、EXAT/PXAT ≤0 报 invalid expire time；
  - 去掉 `ttl < time.Second → ExpireAt(1)` 的特殊分支，改用毫秒级 PExpire（与现有 `PExpire` 秒粒度结合做最小 1s 向上取整即可；`PX<1000` 至少保留到下一个秒边界而不是立即删）。

### ST-04 原地字符串修改丢失 TTL（键永不过期）

- **位置**: 所有用 `txn.Set`/`setValueWithCompression`/`setEntryWithCompression(ttl=0)` 直接覆盖值键的写路径：`APPEND`（`string.go:479`）、`SetRange`（`:602`）、`SetBit`（`:690`）、`INCRBY`→`setIntValue`（`:354`）、`INCRBYFLOAT`（`:428`）、`BitField`→`saveBitFieldData`（`:1477`，仅当 `len(data)>originalLen` 时计算 remainingTTL，未增长时 `remainingTTL=0` → `txn.Set`）。
- **现象**（T166–T169/T174/T205/T206/T218/T219）:
  | 操作（先 `SET k v EX 100`，再…） | Redis TTL | BoltDB TTL |
  |---|---|---|
  | `APPEND k x` | 100 | **-1** |
  | `SETRANGE k 0 z` | 100 | **-1** |
  | `SETBIT k 0 1` | 100 | **-1** |
  | `INCR k` / `DECR` / `INCRBY` | 100 | **-1** |
  | `INCRBYFLOAT k 1` | 100 | **-1** |
  | `BITFIELD k SET u8 0 65` / `BITFIELD k GET u8 0` | 100 | **-1** |
  - 对照 `GETSET`/`SETNX`（Redis 也清 TTL）两边一致。
- **影响**: 写入一次 APPEND/INCR 就永久取消键过期时间——过期策略/内存回收/安全失效大面积失效。
- **修复方向**: 统一改走已有 `setEntryPreserveTTL(txn, key, value)`（`key_liveness.go:74`）或 `setEntryWithCompressionPreserveTTL`；`BitField` 删掉手工 remainingTTL 计算，统一保留原 TTL（增长/不增长一致）。

---

## P1 — 语义 / 功能 / 形态

### ST-05 过期容器键残留：string 命令报 WRONGTYPE 拒读/拒写（LS-07b 同族）

- **位置**: `Get`/`StrLen`/`GetRange` 用 `checkKeyType`（`del.go:212`）只看 `TYPE_` 不看键存活；`APPEND`/`INCRBY`/`INCRBYFLOAT`/`SetNX`/`Set` 选项同族；`Get`（`string.go:295`）对 `TYPE_` 残留无 `keyIsAliveInTxn`。
- **现象**（T50/T83/T84）:
  | 场景（`HSET h f v; EXPIRE h 1; sleep 1.2` 后） | Redis 8.2.1 | BoltDB |
  |---|---|---|
  | `GET h` | nil | `WRONGTYPE` |
  | `STRLEN h` / `GETRANGE h 0 1` | 0 / `""` | `WRONGTYPE` |
  | `APPEND h x` | 1（新建 string） | `WRONGTYPE` |
  | `SETRANGE h 0 x` | 1 | `WRONGTYPE` |
  | `INCR h` | `ERR value is not an integer or out of range`（新建值 1 尝试） | `WRONGTYPE` |
  | 过期 list 上 `SETRANGE`/`SETBIT`/`BITOP`/`BITFIELD` | 正常新建 string | 正常（但这些本来就无类型检查 → 见 ST-02，原因不同） |
  - `SetNX`/`MSetNX` 在过期 hash 上返回 1 成功但**不清扫旧 hash 字段**（残留泄漏）。
- **修复方向**: 全部读/写路径用 `keyIsAliveInTxn`（同 hash `hashWriteCheckInTxn` / list `listWriteCheckInTxn` 模式）替换 `checkKeyType`；死键清扫旧容器（`purgeContainerDataInTxn`）+ 删 TYPE_ 后按新键处理。

### ST-06 `MGET` 语义错误

- **位置**: `MGet`（`string.go:178`，任一键异类型直接 `return ErrWrongType`）；server `handleMGET`（`string_commands.go:488`，`if v == ""` 当缺失 → nil，并据此记 hit/miss）。
- **现象**（T37/T61/T62/T184/T200）:
  | 场景 | Redis 8.2.1 | BoltDB |
  |---|---|---|
  | `HSET h f v; MGET h missing` | `[nil, nil]` | `WRONGTYPE` 整条失败 |
  | `RPUSH l x; SADD s m; ZADD z 1 m; MGET l s z` | `[nil,nil,nil]` | `WRONGTYPE` |
  | `SET e ""; MGET e` | `[""]` | `[nil]` |
  | `MGET e missing` | `["", nil]` | `[nil, nil]` |
- **修复方向**: `MGet` 返回逐键三态（值/缺失/错类型）；读路径判活（过期/异类型 → nil 元素）；空串用存在性布尔区分，不再用 `v == ""`。

### ST-07 `BITFIELD` / `BITFIELD_RO`：位序、越界改写、回复形态、溢出行为

- **位置**: `string.go:1069 BitField`（位序 `data[byteIdx] & (1<<bitIndex)` 为 **LSB-first**，且 `if byteIndex >= len(data) { grow }` 后统一 `saveBitFieldData`）；`applyBitFieldIncrBy`；`parseBitFieldOperations`（`:1268`）；server `handleBITFIELD`/`handleBITFIELD_RO`（`bitmap_commands.go:164/220`）。
- **现象**（T134/T135/T136/T137/T138/T139/T140/T141/T142/T143/T217）:
  | 场景 | Redis 8.2.1 | BoltDB |
  |---|---|---|
  | `SET k foobar; BITFIELD k GET u8 1` | `[204]` | `179`（LSB-first 错） |
  | `BITFIELD k GET u16 0` / `GET i64 0` | `[26223]` / `[7381240782615871488]` | `28518` / `125762588864358` |
  | `BITFIELD k GET u4 0`（foobar） | `[6]` | `6`（偶合）/ `u8@5` 205 vs 123 |
  | `SETBIT x 0 1` 后 `BITFIELD x GET u8 0` | `[128]`（一致） | `128`（u8@0 巧合一致；非零 offset 不一致） |
  | `SET k foobar; BITFIELD k GET u8 100` | `[0]`，k 仍 6 字节 | `0` 但 **k 变 14 字节**（GET 扩长写回） |
  | `BITFIELD missing GET u8 0` | `[0]`，missing 不存在 | `0` 且 **创建键 EXISTS=1** |
  | 单操作 `BITFIELD k GET u8 0` 回复 | `*1 :102`（数组） | `:102`（标量整数） |
  | 多操作回复 | 整数数组 `[1,2]` | bulk string 数组 `['1','2']` |
  | `OVERFLOW FAIL INCRBY u8 0 1` 溢出 | `[nil]`（数组中的空元素） | 整条 `ERR BITFIELD: overflow detected` 中止 |
  | `BITFIELD k GET u8 -1`（负偏移） | `ERR bit offset is not an integer or out of range` | 接受并计算（T140） |
  | `BITFIELD k BADOP u8 0` | `ERR syntax error` | 返回 `[]`（静默吞） |
  | `BITFIELD k`（0 操作） | `[]`（空数组） | `ERR wrong number of arguments` |
  | 类型错误文案（`GET x8 0`/`u65`/`OVERFLOW BOGUS`） | `Invalid bitfield type...` / `Invalid OVERFLOW type specified` | `invalid type: x8` / `BITFIELD: invalid over...`（见 T143） |
- **修复方向**: 重写 BitField 位序为 MSB-first（`bitOffset 0 = 字节 0 的 0x80`，与 `SetBit`/`GetBit` 同一约定）；GET 不扩写（只读路径不落盘、缺失键不建 TYPE_）；回复统一 `NestedArray of Integer`（OVERFLOW FAIL 元素用 `Null`）；`OVERFLOW FAIL` 不回顶层错误、继续后续操作；负 offset 与非法子命令校验；错误文案逐字对齐；写路径 TTL 保留（ST-04）。

### ST-08 `BITPOS` / `BITCOUNT` 边界与参数校验

- **位置**: `string.go:746 BitCountWithUnit`、`:920 BitPosWithUnit`；server `handleBITCOUNT`/`handleBITPOS`（`bitmap_commands.go:67/282`）。
- **现象**（T107/T111/T132/T182/T220）:
  | 场景 | Redis 8.2.1 | BoltDB |
  |---|---|---|
  | `SET k "\xff\xff"; BITPOS k 0`（无端，全 1） | `16`（len*8） | `-1` |
  | `SET e ""; BITPOS e 0`（存在空串） | `-1` | `0`（与缺失键混淆） |
  | `BITPOS k 2`（bit 非 0/1） | `ERR The bit argument must be 1 or 0.` | `-1`（不校验） |
  | `BITCOUNT k 0`（缺 end） | `ERR syntax error` | `26`（把 0 当 start、end 默认 -1） |
  | `BITCOUNT k 0 1 BYTE extra` | `ERR syntax error` | `26`（忽略尾参） |
  | `BITPOS k 1 0 1 BYTE extra` | `ERR syntax error` | `1`（忽略尾参） |
- **修复方向**: BITPOS 区分「缺失键」与「存在空串」；无 end 的 bit=0 全 1 串返回 len*8；bit 参数校验文案；BITCOUNT 要求成对 start/end（或 1 个参数）；尾参一律 syntax error；类型/判活（ST-02/ST-05）。

### ST-09 `SETBIT`/`GETBIT`/`BITOP` 校验与空结果语义

- **位置**: `string.go:666 GetBit`/`:690 SetBit`/`:814 BitOp`；server `handleSETBIT`/`handleGETBIT`/`handleBITOP`（`bitmap_commands.go:13/38/128`）。
- **现象**（T103/T104/T114/T115/T116/T220）:
  | 场景 | Redis 8.2.1 | BoltDB |
  |---|---|---|
  | `SETBIT k 4294967296 1`（超 2^32-1 位上限） | `ERR bit offset is not an integer or out of range` | 接受并**分配 512MB 值**（返回 0） |
  | `SETBIT k -1 1` / `GETBIT k -1` | `bit offset is not an integer or out of range` | `value is not an integer or out of range`（文案） |
  | `SETBIT k 1 1 extra` / `GETBIT k 1 extra` | `wrong number of arguments` | 接受（忽略尾参） |
  | `BITOP AND d missing1 missing2`（全空源） | 删除 d，返回 0（EXISTS d=0） | 创建空 string（EXISTS d=1） |
  | `BITOP NOT d a b` | `ERR BITOP NOT must be called with a single source key.` | `...exactly one source key`（文案） |
- **修复方向**: 偏移上限/整数值校验（≤ 2^32-1，且结果长度遵守 proto-max-bulk-len）；全空结果删 dest；NOT 文案对齐；arity 收紧；类型检查（ST-02）。

### ST-10 `LCS`：缺失键、IDX 回复形态、选项组合、错误文案

- **位置**: `server/string_commands.go:15 handleLCS`（缺失键报 `ERR no such key`、IDX 自行构造嵌套数组、bulk string 数字）；`store/lcs.go:202 GetLCS` 等；`ComputeLCSMatches`（`:93`，按 StartA 排序）。
- **现象**（T150–T155）:
  | 场景 | Redis 8.2.1 | BoltDB |
  |---|---|---|
  | `SET k1 abc; LCS k1 nokey` / `LCS nokey1 nokey2` / `LCS k1 nokey LEN` | `""` / `""` / `0` | `ERR no such key` |
  | `LCS k1 k2 IDX` | `["matches", [[[4,7],[5,8]], [[2,3],[0,1]]], "len", 6]`（整数、按 B 尾→头/扫描序） | `[["2","3","0","1"], ["4","7","5","8"], ["8","9"]]`（无 `matches`/`len` 键、数字是 bulk string、match 顺序反、`len` 项形态错） |
  | `IDX MINMATCHLEN 4` / `IDX WITHMATCHLEN` | 带 `matches`/`len` 包裹、带 matchlen 第 5 元素 | 形态同上一行错 |
  | `LCS k1 k2 LEN IDX` | `ERR If you want both the length and indexes, please just use IDX.` | 返回 IDX 结果（忽略 LEN） |
  | `MINMATCHLEN -1` | 接受（返回 LCS） | `ERR MINMATCHLEN must be a non-negative integer` |
  | `LCS h k`（hash 参与） | `ERR The specified keys must contain string values` | `WRONGTYPE Operation ...` |
  | `LCS k1 k2 BOGUS` | `ERR syntax error` | `ERR syntax error, unknown option 'BOGUS'` |
- **影响**: `IDX` 是 Redis 7 LCS 的核心输出形态（客户端按 RESP2/3 map 解析），当前实现与所有客户端不兼容。
- **修复方向**: 缺失键当空串；IDX 改 `NestedArray` 顶层 4 元素 `[bulk "matches", array of [ [int startA,int endA], [int startB,int endB], (int matchlen) ], bulk "len", [int lenA, int lenB]]`；match 顺序与 Redis 一致；LEN+IDX 报指定错误；MINMATCHLEN 校验与文案；wrongtype 报 `ERR The specified keys must contain string values`（字符串命令专用文案）。

### ST-11 `INCR`/`DECR` 家族解析、溢出、精度

- **位置**: `string.go:336 getIntValue`（`strconv.ParseInt`）、`:377 INCRBY`（溢出检查）、`server/string_commands.go:587 handleINCRBYFLOAT`（`%.10g`）、`string.go:428 INCRBYFLOAT`（float64）。
- **现象**（T16–T22/T24/T25/T27/manual）:
  | 场景 | Redis 8.2.1 | BoltDB |
  |---|---|---|
  | `SET k 007; INCR k` / `-0` / `+1` | 全部 `ERR value is not an integer or out of range` | 接受：`8` / `1` / `2` |
  | `SET k abc; INCR k` / `" 10"` | `ERR value is not an integer or out of range` | `ERR value is not an integer`（缺 `or out of range`） |
  | `INCR` 到 MaxInt64 / `DECR` 到 MinInt64 | `ERR increment or decrement would overflow` | `ERR increment overflow` |
  | `DECRBY k -9223372036854775808` | `ERR decrement would overflow` | 返回 `-9223372036854775808`（`-decrement` 回绕） |
  | `SET k 12345678901234; INCRBYFLOAT k 1` | `12345678901235` | `12345678900000`（float64 丢精度 + `%.10g`） |
  | `SET k 1e100; INCRBYFLOAT k 1e100` | `199999…10976`（长定点，99 位） | `2e+100` |
  | `INCRBYFLOAT k nan` | `ERR value is not a valid float` | `ERR increment would produce NaN or Infinity` |
- **修复方向**: 整数解析复刻 Redis `string2ll`（禁 `+`/前导零/`-0`、拒绝空格）；错误文案统一 `value is not an integer or out of range` / `increment or decrement would overflow`；`DECRBY` 负数参数溢出检查（`decrement == MinInt64` 直接报 overflow）；INCRBYFLOAT 按 hash HA-14 方案改 `big.Float(prec=64)` + `FormatRedisDouble`（含存储串与回复）；nan 文案。

### ST-12 `SETRANGE` 边界

- **位置**: `string.go:602 SetRange`；server `string_commands.go:634`。
- **现象**（T7/T8/T9/T183）:
  | 场景 | Redis 8.2.1 | BoltDB |
  |---|---|---|
  | `SET k abc; SETRANGE k 10 ""` | `3`，值仍 `abc` | `10`，值变成 `abc` + 7 个 `\x00` |
  | `SETRANGE newk 3 ""`（键不存在） | `0`，不创建键 | `3`，创建 `\x00\x00\x00` |
  | `SETRANGE k -1 x` | `ERR offset is out of range` | 返回 4 并写入（`offset` 为负被当 0 前缀） |
  | `SETRANGE k <超 512MB>` | `ERR string exceeds maximum allowed size (proto-max-bulk-len)` | 尝试分配（OOM 风险） |
- **修复方向**: `len(value)==0` 直接返回原长/0（不扩长不建键）；`offset < 0` 报 `ERR offset is out of range`；限制 `offset + len(value) <= 512MB`；并配合 ST-02/ST-04。

### ST-13 `GETEX` / `GETDEL` / `RESTORE` 选项与 TTL

- **位置**: `server/string_commands.go:341 handleGETEX`（`PX` 用 `s/1000` 截断、无 EXAT/PXAT、不校验多余参数、PERSIST 先于 Get）；`store/dump_restore.go:212 Restore`（`ttl<=0 && expireAt>0` 仍用 DUMP 内嵌过期时间）。
- **现象**（T78/T79/T81/T173/T207/T215/T216）:
  | 场景 | Redis 8.2.1 | BoltDB |
  |---|---|---|
  | `SET k v; GETEX k PX 400; PTTL k` | `400`（>0） | `-1`（400/1000=0 → 不设 TTL） |
  | `GETEX k PX 1500` | PTTL≈1500 | 1000（截断） |
  | `GETEX k EXAT <future>` / `PXAT <future>` | 设置绝对过期 | `ERR syntax error` |
  | `GETEX k PERSIST extra` / `EX 5 extra` | `ERR syntax error` | 正常返回旧值（忽略尾参） |
  | `HSET h f v; EXPIRE h 100; GETEX h PERSIST` | `WRONGTYPE`，h TTL 保留 | `WRONGTYPE` 但 **h TTL 已被清（-1）** |
  | `SET k v EX 100; d=DUMP k; DEL k; RESTORE k 0 d` | TTL=-1 | TTL=100（DUMP 内嵌 TTL 被恢复） |
  | `GETDEL k extra` | `wrong number of arguments` | 正常执行（忽略尾参） |
- **修复方向**: GETEX 改走 `PExpire`/`PExpireAt`/`Persist` 原子路径 + 事务内类型/判活；校验多余参数；PERSIST 与读取合并（或将校验前移）；RESTORE `ttl==0` 时忽略 payload 过期时间（或 DUMP 不写 0xFC，与 Redis 一致：DUMP 不携带 TTL）；GETDEL 合并为单事务 `GetDel` 原子实现。

### ST-14 参数 arity 过松与错误文案大小写

- **位置**: `server/string_commands.go` 各 handler（`len(args) < N` 只查下界不查上界）、`bitmap_commands.go`、`handleLCS`。
- **现象**（T82/T103/T111/T220）:
  - `SETEX/PSETEX key ttl v extra`、`SETNX k v extra`、`GETSET`、`STRLEN`、`GETRANGE`、`SETRANGE`、`INCR`、`INCRBY`、`INCRBYFLOAT`、`APPEND`、`GETDEL`、`BITCOUNT`、`BITPOS`、`SETBIT`、`GETBIT` 全部忽略尾随参数执行；Redis 报 `wrong number of arguments for '<cmd>' command`。
  - 部分参数错误文案用大写命令名（`'SETEX'`/`'MSET'`/`'PEXPIRE'` 等 vs Redis 小写 `'setex'`）；`BITFIELD` 无操作被 arity 拒绝（Redis 接受返回空数组）。
- **修复方向**: 严格 arity（精确/区间校验），统一小写命令名文案。

---

## P2 — 错误处理 / 代码卫生 / 文档

### ST-15 读命令吞错与脆弱错误判定

- `handleSTRLEN`（`string_commands.go:148`）非 `ErrWrongType` 错误一律回 `0`；`handleGETRANGE`（`:609`）非 WrongType 错误回 `""`（应 `wrapLogError`，同 LS-16）。`handleLCS` 用 `strings.Contains(err.Error(), "not found")` 判断缺失键（应 `errors.Is`/三态）。

### ST-16 存储层卫生：直写绕过压缩/清扫/统计

- `MSet`（`string.go:223`）/`MSetNX`（`:250`）/`SetNX`/`GetSet` 直接 `txn.Set([]byte(strKey), []byte(value))`：
  - 不压缩（大值不享受压缩收益；且若值以魔数开头，读时同样触发 ST-01）；
  - `MSet` 覆盖异类型时不 `purgeContainerDataInTxn`、不 `markZSetDirty`（旧 zset rank cache 可能脏）、不校验 zset/容器 TTL；
  - `MSet`/`APPEND`/`SetRange`/`SetNX`/`GetSet`/`INCR` 家族缺 `checkErrorInjector`（LPush 曾补，对称性缺口）；
  - `SetWithTTL` 无 `checkErrorInjector`。

### ST-17 `INCRBYFLOAT` 错误文案

- `nan` 增量 Redis 报 `value is not a valid float`，BoltDB 报 `increment would produce NaN or Infinity`（`inf` 两边一致）。

### ST-18 复制/传播与 TTL 细节

- `SetWithTTL` 传播帧 `PXAT` 用 `time.Now().Add(ttl)` 在提交回调时刻计算（retry 漂移）；`Set` 的 `KEEPTTL` 走 `Set` + `Expire`（两帧、非原子；副本当 TTL<=0 时 TTL 丢失语义略有差异）；`SetWithTTL` 的 `WithTTL(duration)` 对 <1s 被 Badger 截断（`PSETEX 500` 实测 1s 左右）。
- `DUMP` 载荷对压缩字符串写的是压缩原文（`dumpSimpleKeyValue` 未解压），与 Redis 明文 DUMP 不同（自回环可读，但 decode 到其他实现不可）；需在 `compatibility.md` 声明（hash 已有 HA-18 明文处理）。

### ST-19 `LCS` 算法限制与非原子

- `MaxLCSInputSize=10000` 超限静默返回空串/0（无错误），Redis 无此限制（仅内存受限）。
- `ComputeLCSMatches` 注释声称在相等 DP 分支分叉，代码只走单一分支且按 `StartA` 排序结果，与 Redis 的 match 集合/顺序不同；`GetLCS*` 两次 `Get` 读两键非同一事务快照。

### ST-20 键空间与文档

- `STRING:<key>` 扁平前缀无长度定界；当前无前缀删除路径（DEL/COPY/RENAME 均精确删单键），但 `cleanupOrphanedData` 按 `STRING:` 前缀遍历、且 `extractRawKey` 直接 `TrimPrefix("STRING:")`——若未来增加前缀操作需与 HASH/LIST 同样改长度定界；在 `compatibility.md` 记录。
- 声明与实现偏差：`PSETEX`/`PX`/`PXAT` 小于 1 秒的 TTL 受 Badger 秒级精度影响（向上取整/截断），`DUMP` 载荷包含压缩原文与内嵌 TTL（ST-13 修后应去除后者）。

---

## 差分通过项（防回归基线）

基础 GET/SET/TYPE/STRLEN；APPEND 常规；GETRANGE 全边界（负索引/越界/空窗）；SETRANGE 中位/零填充；MSET/MGET 常规；SET NX/XX 对 string 键（`T30/T35/T72` 语义除 NX GET）；SET KEEPTTL string/hash；SET EXAT/PXAT past；GETDEL 常规与 missing；GETEX EX/PERSIST 基础；INCR/DECR/INCRBY/DECRBY 基本与 MinInt64 单键；INCRBYFLOAT 基本（0.1+0.2=0.3、10.50+0.1=10.6、3e3）；APPEND 缺失键；GETRANGE 缺失键；MGET 常规；MSETNX 常规 string；`SETBIT 7/0/padding`；`BITCOUNT` 常规与 BIT 单位；`BITPOS` 常规/负索引/BIT 单位；`BITOP` 基础/不等长/NOT/dest=source；`BITFIELD` u8@0 与 SET/INCRBY（偶合一致）；`LCS` 常规/LEN/IDX 无（除上述形态）；`DUMP/RESTORE` 常规明文；`RENAME/COPY` 保留 TTL/压缩值；`SETBIT`/`APPEND` 后 TTL（通过项中不含，见 ST-04）；`TYPE`/`EXISTS`/`KEYS`/`SCAN` 判活（list 修复已覆盖）；过期 string 的 GET/STRLEN/EXISTS 正常。

## 修复优先级建议

1. **第一批（P0 数据安全）**: ST-01 压缩标记/逃逸（含 RDB/DUMP 读路径）→ ST-04 统一 `setEntryPreserveTTL` → ST-02 统一 `stringWriteCheckInTxn`/读判活 → ST-03 `setKeyWithOpts` 类型/选项/短 TTL 重写。
2. **第二批（P1 块）**: ST-05 过期判活（与 ST-02 共用）→ ST-06 MGET 三态 → ST-07 BITFIELD 重写（MSB/回复/只读不扩写/OVERFLOW FAIL）→ ST-08/S 09 BIT 家族校验与文案 → ST-10 LCS 形态/缺失键 → ST-11 INCR 解析/精度（big.Float 复用 hash HA-14）→ ST-12 SETRANGE 边界 → ST-13 GETEX/RESTORE → ST-14 arity。
3. **第三批（P2）**: ST-15～ST-20 顺手清尾 + 文档同步 + 回归套件 `TestStringAudit_*`（store + server）与差分探针固化。

---

## 修复状态（2026-12-20 实施）

全部 20 项已修复。回归守卫：`internal/store/string_audit_fixes_test.go`（15 项）+
`internal/server/string_audit_fixes_test.go`（11 项）；差分探针
`/tmp/string_probe{,2,3,4,5,6}.py` 182 项复跑仅剩已声明偏差/计时项（DUMP 载荷长度、秒级 TTL 粒度、
非 Redis 扩展命令 `BITLEN`、未知命令错误文案）。

| 项 | 状态 | 修复要点 / 位置 |
|---|---|---|
| ST-01 | ✅ | 压缩魔数碰撞：新增原始值逃逸（以 `SNAP`/`LZ4\x01`/`ZSTD` 开头的未压缩值落盘加 `0x00` 前缀，`decompressData` 先识别逃逸）；`compression.go encodeStoredValue/escapeStoredRaw/isEscapedRaw`；所有写路径走统一编码（Set/SetWithTTL/MSet/MSetNX/SetNX/GetSet/SetStringBatch/DUMP restore） |
| ST-02 | ✅ | 统一 `stringReadCheckInTxn`/`stringWriteCheckInTxn`/`stringOverwritePrepareInTxn`（`string_support.go`）：事务内判活 + 异类型 WRONGTYPE + 死残留清扫；接入 SetRange/SetBit/BitOp/BitField/GetBit/BitCount/BitPos/INCRBYFLOAT/GetSet/SetNX/MSetNX/APPEND/INCR 家族；容器数据覆盖前 `purgeContainerDataInTxn` + `markZSetDirty` |
| ST-03 | ✅ | 新增 `ParseSetOptionsArgs`（选项族互斥/正整数/`invalid expire time` 校验）+ `SetWithOptions`（原子条件/GET/KeepTTL/异类型语义）；`queued_commands.go setKeyWithOpts` 改走该路径；`PX<1s`/`PXAT` 秒级落点不再立即删除 |
| ST-04 | ✅ | `setValueWithCompressionPreserveTTL`（`compression.go`）→ APPEND/SETRANGE/SETBIT/INCRBY/INCRBYFLOAT/BITFIELD 保留既有键级 TTL；`setIntValue` 用 `setEntryPreserveTTL` |
| ST-05 | ✅ | 过期容器键：`Get`/`StrLen`/`GetRange`/`Bit*`/`INCR*`/`APPEND`/`SetRange`/`GetDel`/`GetEx` 全部 `stringRead/WriteCheckInTxn` 判活（死键当作不存在、写路径清扫重建）；`SetNX`/`MSetNX` 死残留清扫 |
| ST-06 | ✅ | `MGet` 改 `([]string, []bool, error)`（逐键存在位）：异类型/缺失/过期 → nil 元素；空串 `found=true`；server/RESP3/keyspace 统计按 found 判定 |
| ST-07 | ✅ | `BitField` 重写：MSB-first 位序（`bitFieldExtract/bitFieldWrite` 与 GetBit/SetBit 一致）；GET-only 只读不扩写不建键；`OVERFLOW FAIL` 回 nil 元素且不改字段；WRAP/SAT 用 big.Int 精确溢出；负 offset/非法类型（u64 拒绝）/非法 OVERFLOW/非法操作/空操作按 Redis 文案与形态；`BitField` 回复统一 `NestedArray` of `Integer`/nil（`bitFieldReply`） |
| ST-08 | ✅ | `BITPOS`：缺失 bit0=0 vs 存在空串=-1；bit=0 无 end 未命中回 `len*8`（BYTE/BIT 两单位）；bit 参数 0/1 校验文案；多余参数 syntax error；`BITCOUNT` 严格成对 start/end + 单位校验 |
| ST-09 | ✅ | `SETBIT`/`GETBIT` 偏移 0..4294967295 与 bit 0/1 校验、严格整数解析；`BITOP` 全空源删除 dest 返回 0、异类型源 WRONGTYPE、NOT 多源文案（单数 key + 句点） |
| ST-10 | ✅ | `handleLCS` 重写：缺失键当空串；IDX 回复 `["matches", [[[sA,eA],[sB,eB](,len)],...], "len", LCS长度]`（整数）；匹配从串尾回溯顺序（`ComputeLCSMatches` 重写）；`LEN+IDX` 指定错误；`MINMATCHLEN` 负数合法、非整数报整数错误；wrongtype 文案 `The specified keys must contain string values`；未知选项 `syntax error` |
| ST-11 | ✅ | `ParseRedisInt64` 复刻 string2ll（拒 `+`/`007`/`-0`/空格）；`INCR*` 错误文案 `value is not an integer or out of range` / `increment or decrement would overflow`；`DECRBY MinInt64` → `decrement would overflow`；`INCRBYFLOAT` 改 `big.Float(prec=64)` + `formatHashLongDouble`（0.1+0.2=0.3、1e100 长定点逐位对齐）；server 返回格式化串 |
| ST-12 | ✅ | `SETRANGE` 空 value 不扩长不建键（返回当前长度）；负偏移 `offset is out of range`；`offset+len > 512MB` 上限校验；TTL 保留 |
| ST-13 | ✅ | `GetDel`/`GetEx` 原子事务实现（含值返回后过期/删除）+ 传播日志（`GETDEL`/`PEXPIREAT`/`PERSIST`/`DEL`/`NOOP`）；`GETEX` 支持 EX/PX/EXAT/PXAT/PERSIST、多余参数 syntax error、PX 毫秒经秒级向上取整（不再 `/1000` 截断为 0）、过期溢出校验；`RESTORE` ttl=0 不再使用 DUMP 内嵌过期（Redis 语义）；`SET` 传播帧条件未命中/过去过期分别落 `NOOP`/`DEL`（不产生非法 `PXAT 0`） |
| ST-14 | ✅ | `handle*` arity 严格化（SETEX/PSETEX/SETNX/GETSET/STRLEN/GETRANGE/SETRANGE/INCR*/APPEND/GETDEL/GETEX/BITCOUNT/BITPOS/SETBIT/GETBIT/GET 等尾参拒绝）与错误文案小写命令名；`BITFIELD` 允许 0 操作 |
| ST-15 | ✅ | `handleSTRLEN`/`handleGETRANGE` 非 WRONGTYPE 错误上抛 `wrapLogError`；LCS 错误改用哨兵 `ErrLCSWrongType`/`ErrLCSInputTooLarge` |
| ST-16 | ✅ | `MSet`/`MSetNX`/`SetNX`/`GetSet` 走压缩编码 + 死键/异类型清扫 + `checkErrorInjector`；`SetWithOptions` 走 `checkErrorInjector("Set")`；`MSet` 覆盖 zset 时 `markZSetDirty` |
| ST-17 | ✅ | `INCRBYFLOAT nan` → `value is not a valid float`；`inf` → `increment would produce NaN or Infinity`（长双精度解析器 `parseIncrFloat` 支持 `+1`/`0x10`/`1e2`，拒空格/下划线） |
| ST-18 | ✅ | `SetWithTTL` 传播帧绝对 `PXAT` 在 retry 外一次计算；`Set KEEPTTL` 单事务原子；DUMP 字符串载荷改逻辑明文（先解压/去逃逸），RESTORE 重新编码；亚秒 TTL 下限下一秒（见兼容性说明） |
| ST-19 | ✅ | LCS 超限显式返回 `ErrLCSInputTooLarge`（不再静默空串/0）；`GetLCS*` 同一事务快照读取两键；`ComputeLCSMatches` 与 Redis 顺序/分段一致 |
| ST-20 | ✅ | compatibility.md 增补 string 语义/偏差（见下）；键空间 `STRING:<key>` 无前缀操作，保持现状并在文档声明 |

已声明偏差（保留）：
- TTL 秒级粒度：`SET EX/PX/EXAT/PXAT`、`SETEX/PSETEX`、`GETEX` 的秒级过期点统一向上取整到整秒边界（不早于请求：1s TTL 实际存活 1~2s、`PX 1500` 存活 1.5~2.5s；`PTTL` 以秒粒度返回）；`EX/PX/EXAT` 秒→毫秒溢出判 `invalid expire time`；RESTORE/DUMP 载荷长度与 Redis LZF 压缩不同（DUMP 为明文载荷+内嵌过期时间）；
- 项目扩展命令 `BITLEN` 非 Redis 命令；未知命令错误文案不带参数列表。
