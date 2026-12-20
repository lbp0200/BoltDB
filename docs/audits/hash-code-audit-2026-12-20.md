# Hash 代码审核报告

- **日期**: 2026-12-20
- **修复完成**: 2026-12-20（全部 25 项已修，含报告后发现项 HA-25 与附带发现的 `readRDBLength` 14 位长度解码错误；差分 81+50 用例全对齐）
- **审核对象**: `main` @ `cf0eb6b`
- **范围**: `internal/store/hash.go`（全量）、`internal/server/hash_commands.go`（全量）、`internal/server/set_commands.go` 的 `handleHSCAN`、`internal/store/{del,cleanup,rename,dump_restore,base,key_liveness,compression,random}.go` 的 hash 分支、`internal/replication/rdb.go` 的 `readHashInTxn`/`readTTLFromValueTxn`、副本重放 `internal/store/write_command.go` 的 `writeCmdHash`
- **对照基线**: 本机 `redis-server 8.2.1`（端口 16379）vs 当前 HEAD 构建的 `boltDB`（端口 16388，`-dir /tmp/bolt-audit-hash`，其余默认配置）
- **方法**:
  1. 静态阅读全部 hash store/server 实现与 Del/Expire/Rename/DUMP/RDB/重放路径
  2. 差分脚本 `/tmp/hash_probe.py`（54 用例）+ `/tmp/hash_probe2.py`（27 用例）+ bookmark 跳过定向探针，对同一命令序列比对 RESP；含过期复活（EXPIRE 1s + sleep）、压缩触发（200B 值 ≥64B 阈值）、冒号字段/嵌套键、SAVE 落盘检查（`backup/dump_*.rdb` 二进制含 key 检查）
  3. 只做行为差分取证，未改业务代码；本报告的每项都给出实测证据
- **差分汇总**: 81 用例中 48 不一致（33 对齐项：HGET/HMGET/HLEN/HGETALL 排序内容/HEXISTS/HSTRLEN 短值/HSCAN MATCH 字符类与完整迭代(无删除时)/RENAME 常规/COPY/TTL 跨 HSET 保留/HDEL WRONGTYPE/HSETNX 已存在字段/HMSET 语义等）

## 结论摘要

共确认 **24 项**问题：**6 项 P0（数据正确性/持久化失真）**、**6 项 P1（Redis 语义/迭代保证）**、**12 项 P2（兼容性缺口/错误处理/代码卫生）**；修复时另发现 **HA-25**（`__count__` 字段名与计数键物理冲突）与一个**报告外历史 bug**（`readRDBLength` 把 14 位长度前缀误判进 6 位分支——RESTORE 解码 64..16383 字节长度全部读错）。全部已修。

按根因聚类，最严重的三类：

1. **写路径只看 `TYPE_`（永不过期），从不检查 count key 存活，也从不清扫幽灵字段**：EXPIRE 只把 TTL 挂在 `HASH:key:__count__` 上，字段键永不过期；`HSet/HSetNX/HMSet/HDel/HIncrBy/HIncrByFloat` 的类型检查读的是 `TYPE_`，过期后照样"存活"。结果：任何写操作把已过期 hash 的字段全部复活（HLEN=1、HGETALL=3 的自相矛盾），`Del` 过期 hash 只删 `TYPE_` 留下永久幽灵，`DUMP`/`SAVE`（= RDB/备份/FULLRESYNC 快照）把已过期 hash 原样序列化进文件。这与 zset 修复前的 ZS 系列同构，但 hash 侧完全没有 `purgeExpiredZSet` 等价物。
2. **扁平键空间 `HASH:key:field` 无分隔符转义**：字段名含冒号时 `splitHashKey`（`CutLast ":"`）把字段名截断（`a:b` → `b`），两个字段可映射到同一个 map 键互相覆盖；前缀扫描路径（HGETALL/HVALS/HKEYS/HSCAN）把嵌套键（`user:1`）的字段和 count 键泄漏进父键（`user`）的响应；`Del`/`RENAME` 按前缀删除会连带摧毁嵌套兄弟键，`RENAME h h:sub` 甚至因 copy 后 delete 前缀重叠而自毁。
3. **多路读取绕过解压缩**：默认 `CompressionSnappy`（`NewBotreonStore` 硬编码）下 ≥64B 值落盘为 snappy+magic 前缀；`parseHashIteratorKey`（HRANDFIELD 蓄水池）、`hGetAllFields`、`hGetAllFieldNames`、`HStrLen`、DUMP 的值读取都用 `ValueCopy` 裸读 → HRANDFIELD WITHVALUES 直接把 snappy 字节回给客户端、HSTRLEN 返回压缩后长度（200→19）、DUMP 载荷与 Redis 不兼容。

---

## P0 — 数据正确性 / 持久化失真

### HA-01 过期 hash 幽灵复活：写路径不做存活检查、不清扫残留字段（P0）

**位置**: `internal/store/hash.go` — `HSet`(:50-60)、`HSetNX`、`HMSet`、`HDel`(:112-126)、`HIncrBy`、`HIncrByFloat` 的类型检查均只读 `TypeOfKeyGet(key)`；`Expire` 只给 `__count__` 挂 TTL（`base.go:128`），字段键无 TTL。

**机理**: `TYPE_` 键从不携带 TTL，过期只作用于 count 键（`keyIsAliveInTxn` 靠 count 键消失判定死亡）。写路径读 `TYPE_` → 过期 hash 的类型永远是 "hash" → 写操作照常进行；而物理字段键（`HASH:key:field`）没有任何过期机制，永久残留。

**实测（Redis 8.2.1 vs boltDB）**:

```
HSET h a 1; HSET h b 2; EXPIRE h 1; (sleep 1.6s); HSET h c 3; HGETALL h
redis:  ['3','c']                # 只有新写的 c
bolt :  ['1','2','3','a','b','c'] # 幽灵 a、b 复活；HLEN=1 与 HGETALL=3 自相矛盾

HSETNX 复活:  redis ['3','c']          bolt ['1','2','3','a','b','c']
HINCRBYFLOAT 复活: redis ['1','b']      bolt ['1','1','a','b']
HINCRBY 幽灵基数:  redis 1              bolt 11  （以旧值 10 为基数）
HDEL 幽灵计数:     redis 0              bolt 1
```

**建议**: 仿照 zset 的 `purgeExpiredZSet`/`checkLiveKeyType` 模式，为 hash 增加 `hashAliveInTxn` + 写路径统一入口：`TYPE_` 存在但 count 键不存在（过期）时，先 `deleteByPrefix(HASH:key:)` + 删 `TYPE_`，再当新键处理；`HDel`/`HIncrBy*` 同样先判活。注意前缀删除本身的嵌套键问题（HA-05）。

---

### HA-02 `HSetNX` 不检查键类型：静默把 string 键改成 hash（P0）

**位置**: `internal/store/hash.go:508-540`（字段不存在分支直接 `txn.Set(typeKey, []byte(KeyTypeHash))`）

**实测**:

```
SET s v; HSETNX s f x; TYPE s
redis:  WRONGTYPE + string    # 键未被触碰
bolt :  1 + hash              # 返回成功，键类型被改写；原 string 值键 STRING:s 成永久孤儿
```

对比：`HSet/HDel/HIncrBy/HIncrByFloat` 都有 `ErrWrongType` 检查，唯独 `HSetNX`（以及 Go API `HMSet`，见 HA-22）没有。

**建议**: 补与 `HSet` 相同的类型检查；补 WRONGTYPE 用例（server 侧 `TestHSetWrongType` 只覆盖了 HSET）。

---

### HA-03 RDB/SAVE（=FULLRESYNC/备份快照）把已过期 hash 序列化进文件（P0）

**位置**: `internal/replication/rdb.go` — TYPE_ 迭代循环（:490 附近）对 `KeyTypeHash` 只调 `readHashInTxn`，无存活检查；`readTTLFromValueTxn` 对缺失的 count 键返回 0（无 TTL）而非跳过。

**实测**:

```
HSET rg a 1; HSET rg b 2; EXPIRE rg 1; (sleep 1.6s); EXISTS rg → 0; SAVE → OK
backup/dump_*.rdb 二进制包含 "rg" 与字段 a   ← 81 字节 vs 空 dump 68 字节
```

**影响**: 备份恢复、`FULLRESYNC` 重建后，已过期的 hash 连同 TTL=0 全量复活（且 TTL 丢失——`readTTLFromValueTxn` 对 count 键缺失返回 0）。zset 侧同类问题在 ZS 系列修过（meta 存活检查），hash 缺等价检查；string 的 `readStringInTxn` 对缺失值键甚至会直接报错中断快照（另查）。

**建议**: RDB 循环统一先 `keyIsAliveInTxn`（或对每类型检查主值键存在），死亡键跳过；补"过期键不进 RDB"的回归测试（SAVE → 解析 dump 不含 key）。

---

### HA-04 `DUMP` 对已过期 hash 返回幽灵数据（P0，与 HA-03 同根因）

**位置**: `internal/store/dump_restore.go:357` — `DUMP` 分支基于 `TYPE_`（stale）进入 hash 序列化。

**实测**:

```
HSET h a 1; EXPIRE h 1; (sleep 1.6s)
redis:  TYPE=none, EXISTS=0, DUMP=nil
bolt :  TYPE=none, EXISTS=0, DUMP=<有载荷>   ← 已死键仍可 DUMP
```

**建议**: `DUMP` 入口改用 `keyIsAliveInTxn`；与 HA-03 一并修。

---

### HA-05 扁平命名空间 `HASH:key:field` 无转义：字段名截断/覆盖、跨键污染、DEL/RENAME 连带摧毁（P0）

**位置**: `internal/store/hash.go` — `hashKey`(:263-265) 拼接、`splitHashKey`(:289-310, `CutLast ":"`)；`del.go:69`/`rename.go:215,462`/`cleanup.go:227` 的 `deleteByPrefix(HASH:key:)`。

**四个用户可见的破坏形态（全部实测）**:

| 形态 | 实测 |
|---|---|
| 字段名截断 | `HSET h "a:b" 1` 后 `HGETALL h`/`HKEYS h` 返回字段 `b`（值对得上，字段名错）；`HRANDMEMBER` 同 |
| 字段互相覆盖 | `HSET h "x:a" 1; HSET h a 2` → `HLEN=2` 但 `HGETALL` 只回 1 项（两个物理字段映射到同一 map 键 `a`） |
| 嵌套键泄漏 | `HSET user f1 v1; HSET user:1 f2 v2` → `HGETALL user` 返回 f1+f2；`HVALS user` 同；`HSCAN user` 甚至把 `HASH:user:1:__count__` 当字段 `1:__count__` 返回（HScan 的 `__count__` skip 用 `k[len(prefix):]=="__count__"` 判定，嵌套 count 不命中） |
| 前缀删除连带摧毁 | `DEL user` 后 `HGET user:1 f2` → redis `v2` / bolt `nil`（user:1 数据被 `deleteByPrefix("HASH:user:")` 连带删除）；`RENAME h h:sub`（h:sub 已有数据）结果为空——先 copy 到 `HASH:h:sub:` 再 `deleteByPrefix("HASH:h:")`，删除前缀覆盖了刚拷贝的数据，自毁 |

**说明**: 键名/字段名含冒号是 Redis 的常规用法（`user:1000`）。该缺陷是 `TYPE:key:member` 扁平拼接的全类型通用问题（list/set/stream 同病，本报告仅以 hash 取证），但 hash 是最严重变体：字段名被回读路径重新切分（`splitHashKey`），直接改写响应内容。

**建议（结构性，单独规划）**: 与 zset `zset:<key>:meta|data|index` 分层思路一致，将 hash 改为 `hash:<key>:meta`（card+TTL）+ 长度前缀或哈希转义的字段键；或最低成本方案——回读一律用 `k[len(prefix):]`（已正确的 HScan/HRandField 路径模式）替换 `splitHashKey`，并禁止前缀删除越过字段边界（DEL/RENAME 按 `__count__` 枚举成员删除）。若采取最低成本方案，"DEL 连带摧毁嵌套键"仍无法根治，需要明确文档化键名约束（不推荐，兼容性损失）。

---

### HA-06 HRANDFIELD/HSTRLEN/DUMP 裸读压缩字节：客户端拿到 snappy 原文（P0）

**位置**: `internal/store/hash.go` — `parseHashIteratorKey`(:952-963, `ValueCopy` 无解压，供 `hRandFieldReservoir`)、`hGetAllFields`(:1005-1032, `item.Value(...)`)、`hGetAllFieldNames`(:1040-1069)、`HStrLen`(:713-716, `ValueCopy`)；`dump_restore.go:419-429`（DUMP 值读取）。写入侧 `setValueWithCompression` 阈值 ≥64B，默认 `CompressionSnappy`（`define.go:341-343`）。

**实测（200B 值）**:

```
HSTRLEN h f:            redis 200   bolt 19            ← 压缩后长度
HRANDFIELD h 1 WITHVALUES: redis 'LLL…'(200B)  bolt 'SNAP<binary>'  ← snappy 原文回给客户端
HRANDFIELD h 2 WITHVALUES: 两台机器值长度 (200,200) vs (19,19)
DUMP h:                 redis 26 字节   bolt 44 字节    ← 载荷内嵌压缩（跨实例 RESTORE 坏）
```

**对照已正确路径**: `HGet/HMGet/HGetAll/HVals/HRandMember/readHashInTxn` 都走 `getValueWithDecompression`。

**建议**: 五处统一改 `getValueWithDecompression`；补"≥64B 值的 HRANDFIELD WITHVALUES / HSTRLEN / DUMP round-trip"回归。

---

## P1 — Redis 语义 / 迭代保证

### HA-07 `HSET` 返回值错误：返回处理的 pair 数而非新增字段数（P1）

**位置**: `internal/server/hash_commands.go:33-44` — 循环里 `count++` 对每个成功 pair 都加，不看字段是否新建；store `HSet` 只回 error 不回 added。

**实测**: `HSET h a 1; HSET h a 2` → redis `0` / bolt `1`；`HSET h a 1 b 2` 后 `HSET h a 9 c 3` → redis `1` / bolt `2`。

**建议**: `HSet` 增加 `(added bool, err)` 或改为 `HSetMulti(pairs) (int, error)`（顺带解决 HA-23 原子性）；handler 返回新增字段数。

### HA-08 `HDEL` 删完最后一个字段不删键（P1）

**位置**: `internal/store/hash.go:157-168` — 注释明言"即使计数器为0也要保留"；count 键与 `TYPE_` 保留。

**实测**: `HSET h f v; HDEL h f` → `EXISTS h`：redis `0` / bolt `1`；`TYPE h`：`none` / `hash`；`OBJECT ENCODING h`：redis nil / bolt `hashtable`。

**影响**: 后续对该键名执行 `LPUSH` 等会 WRONGTYPE（Redis 语义应成功）；RDB 会写出空 hash。

**建议**: `currentCount==0` 时删 count 键 + `TYPE_`（注意与 HA-01 判活逻辑合并：以"count 键存在"为存活信号）。

### HA-09 `HSCAN` bookmark 指向的字段被删后，后继字段被跳过（P1）

**位置**: `internal/store/hash.go` `HScan`(:1127-1133) — `iter.Seek(seekKey); if iter.ValidForPrefix(prefix) { iter.Next() }`。

**机理**: bookmark 键被删除后，`Seek` 落到**下一个存活键**（badger Seek 返回 ≥ seekKey 的最小键），随后的 `Next()` 把这个无辜的后继键跳过，它从此不再出现在完整迭代里。Redis 保证"整个迭代期间存在的元素至少返回一次"。

**实测**: 8 个字段 `HSCAN COUNT 1` 首页返回 `g0`，删除 `g0` 后续扫 → 缺 `g1`（redis 全量返回）。注：删除"首页最后一个字段之外"的字段时不受影响（H1 用例通过），所以日常小 hash 难暴露。

**建议**: Seek 后校验 `iter.Item().Key()` 与 seekKey 全等才 `Next()`；或 bookmark 存"最后返回键 + 前缀长度"并在 Seek 落点不相等时不推进。同一模式用于 KEYS/SCAN（scan.go）需一并检查（超出本报告范围，建议立项）。

### HA-10 `HINCRBYFLOAT` 响应格式 `%.10g` 截断，与存储值不一致（P1）

**位置**: `internal/server/hash_commands.go:388` — `fmt.Sprintf("%.10g", value)`；store 侧存储用 `strconv.FormatFloat(result,'f',-1,64)`（全精度）。

**实测**: `HINCRBYFLOAT h f 0.3333333333333333` ×2 → redis `0.6666666666666666` / bolt `0.6666666667`（且 `HGET h f` 返回的是全精度另一个值——响应与存储不一致）。

**建议**: 用 `proto.FormatRedisDouble`（zset 修复已引入，与 Redis `d2string` 对齐）。

### HA-11 `HDEL`/`HINCRBY`/`HINCRBYFLOAT` 对已过期键"成功"（P1，HA-01 的读侧独立症状）

**实测**: 见 HA-01 表（HDEL 返回 1 / HINCRBY 返回 11）。Redis 中过期键等价不存在：HDEL→0、HINCRBY 从 0 起算。

### HA-12 `Del` 过期 hash 只删 `TYPE_`，字段幽灵永久残留（P1）

**位置**: `internal/store/del.go:40-49` — `!alive` 分支只对 zset 做 `deleteByPrefix` 清扫，hash 直接 `txn.Delete(typeKey)` 返回。

**实测**: 过期删除后再次 `HSET h "" v` → `HGETALL h` 返回 `['','1','a','v']`（旧字段 `a` 复活混入）。

**建议**: `!alive` 分支按 `keyType` 统一清扫各类型数据前缀（hash: `HASH:key:`；注意 HA-05 嵌套问题）；或与 HA-01 的判活清扫共用一个 `purgeDeadKeyData`。

---

## P2 — 兼容性缺口 / 错误处理 / 代码卫生

### HA-13 `HRANDFIELD` count 语义三连错（P2）

**位置**: `internal/store/hash.go:841-857`（`count==0` 分支返回**全部字段**）+ `internal/server/hash_commands.go:425-446`（无 `countSpecified` 追踪，无 `count==0` 短路）。

**实测**: `HRANDFIELD h 0` → redis `[]` / bolt `[全部字段]`；`HRANDFIELD h 0 WITHVALUES` 同；`HRANDFIELD h`（无 count）→ redis bulk `f` / bolt 数组 `[f]`。另 `HRANDFIELD h WITHVALUES`（无 count）Redis 报 arity 错，bolt 接受（P3 级）。

**注**: `hRandFieldReservoir` 里有 `count==0 → 单字段` 的注释与死代码，说明原意是 count 缺省=1，被 `count != 0` 分支条件挡住永远到不了。

**建议**: handler 仿 `handleHRANDMEMBER` 维护 `countSpecified`；store 删除"count==0 返回全部"分支。

### HA-14 `HINCRBY` 溢出不检查；`HINCRBYFLOAT` 接受 inf/nan 与溢出（P2）

**实测**: `HSET h f 9223372036854775807; HINCRBY h f 1` → redis `ERR increment or decrement would overflow` / bolt `-9223372036854775808`（回绕）。`HINCRBYFLOAT h f inf|nan` → redis 报错 / bolt 返回 `+Inf`/`NaN`；`1e308+1e308` → redis 报错 / bolt `+Inf`（Go `ParseFloat` 接受 inf/nan 文本）。

**建议**: `HIncrBy` 溢出用 `big`/符号检查；`HIncrByFloat` 解析后拒 `IsInf/IsNaN`，结果 `IsInf/IsNaN` 报 `ERR increment would produce NaN or Infinity`。

### HA-15 字段级 TTL 命令族与 HSCAN NOVALUES 缺失（P2，功能缺口）

**实测**（Redis 8.2.1 全部支持，bolt 全部 unknown command）：`HEXPIRE/HPEXPIRE/HEXPIREAT/HPEXPIREAT/HTTL/HPTTL/HPERSIST/HGETDEL/HSETEX/HGETEX`；`HSCAN key 0 NOVALUES`（7.4+，返回字段不返回值）→ bolt 忽略 NOVALUES 照常返回值。

**建议**: 立项排期（字段级 TTL 需要给字段键挂过期元数据，与 HA-05 的存储结构改造可一并考虑）；NOVALUES 是纯协议层小改。

### HA-16 `HSET` 奇数个参数静默忽略尾参（P2）

**实测**: `HSET h f1 v1 f2` → redis `ERR wrong number of arguments` / bolt 返回 `1`。**位置**: `hash_commands.go:33-40` 的 `i+1 >= len(args) break`。HMSET 侧已有 `%2==0` 校验（AG2 通过）。

### HA-17 读命令 handler 吞掉非 WRONGTYPE 的 store 错误（P2）

**位置**: `hash_commands.go` — `handleHLEN/handleHGETALL/handleHKEYS/handleHVALS` 的 `if err != nil { ... return 空 }`；`HScan` 尾部只回传 `ErrWrongType`，其余错误吞掉返回部分结果。磁盘/解压错误被伪装成"键不存在"。

**建议**: 至少 `wrapLogError` 上抛；HScan 的 `errors.Is` 过滤去掉。

### HA-18 `DUMP` 载荷含压缩字节，与 Redis 不互操作（P2，HA-06 的 DUMP 面）

**实测**: 200B 值 DUMP redis 26B / bolt 44B。bolt→bolt RESTORE 可回环（字节原样搬运），但 `DUMP` 给真实 Redis `RESTORE` 会得到损坏值。建议 DUMP 序列化前解压（与 RDB 的 `readHashInTxn` 已解压保持一致）。

### HA-19 `HRANDMEMBER` 是不存在的 Redis 命令（P2）

**实测**: `HRANDMEMBER h` → redis `unknown command` / bolt 返回 `f`。dispatch（`handler_dispatch.go:692`）、`command_info.go:172`、`replication_helper.go:41` 三处都注册了。属于自造命令，污染 `COMMAND DOCS`/兼容面。建议移除或文档化为扩展命令。

### HA-20 `HSCAN` 参数校验差异（P2/P3）

**实测**: 游标非数字 → redis `ERR invalid cursor` / bolt `ERR value is not an integer`；COUNT 非数字错误文案同差异。低危，但客户端按文案匹配时会漏判。

### HA-21 `cleanupOrphanedHashData` 的 `SplitN(keyStr, ":", 3)[1]` 只取键名第一段（P2，危险死代码）

**位置**: `internal/store/cleanup.go:218-232` — `hash:user:1:name` 被解析成键 `user`；若 `TYPE_user` 不存在，`deleteByPrefix("hash:user:")` 会摧毁 `user` 与 `user:1` 两个真实 hash（若 `TYPE_user` 存在则该 hash 永远不被清扫）。当前 `Cleanup()` 仅测试框架调用（`cmd/integration/regressions/framework.go:295`），生产不可达——**一旦有人把 Cleanup 接上定时任务就是数据删除事故**。

**建议**: 按真实 `TYPE_` 全量对账（反查每个 hash 数据键归属），或直接删除该函数族并在文档注明。

### HA-22 store 级 `HMSet` 无类型检查（P2，Go API 面）

**位置**: `internal/store/hash.go:398-403` — 无条件 `txn.Set(typeKey, KeyTypeHash)`。wire（`handleHMSET` 逐对调 `HSet`）与副本重放（`writeCmdHash` 的 `HMSET` 同样逐对 `HSet`）都已绕开它，仅 Go API/测试可达。与 HA-02 同型。建议补检查或直接废弃该方法。

### HA-23 `HSET` 多字段非原子：每对独立事务/锁/传播（P2）

**位置**: `hash_commands.go:18-44` 逐对调 `HSet`（每对各自 `retryUpdate` + key 锁 + 各自一条 HSET 重放日志）。Redis 单命令原子；这里并发 `HDEL` 可穿插出部分写入状态，副本重放日志也膨胀为 N 条。建议 `HSetMulti` 单事务实现（配合 HA-07 返回新增数）。

### HA-24 `HGETALL`/`HKEYS` 等返回顺序为字段名字典序（P2，可接受偏差，建议文档化）

`handleHGETALL` 显式 `slices.Sort`（有注释：客户端需要确定性）。Redis 顺序未定义（listpack 插入序/hashtable 桶序），客户端不应依赖。**保留现状即可**，但 `compatibility.md` 未声明此差异——建议补一行（连同 HRANDMEMBER、字段 TTL 缺失、HGETALL 排序三项）。

---

## 对齐确认（差分通过项，防回归基线）

HGET / HMGET（含缺字段 nil）/ HLEN / HGETALL 内容集合（无冒号字段时）/ HEXISTS / HSTRLEN（短值）/ HGETALL+HKEYS+HSCAN 排序内容 / HSCAN MATCH 字符类（`*[ab]*`，ZS-26 修复的 `matchPattern` 对 HSCAN 生效）/ HSCAN 完整迭代（无删除时 20 字段全覆盖）/ HDEL WRONGTYPE / HGETALL on string WRONGTYPE / HSCAN on string WRONGTYPE / HSETNX 已存在字段不动 / HMSET 语义与 arity / HSET 三字段返回 3 / HDEL 重复字段去重计数 / EXPIRE 100s 窗口内可读 / TTL 跨 HSET 保留 / RENAME 常规（字段+TTL 迁移）/ COPY hash / HSTRLEN on string / HINCRBYFLOAT 普通值与 10.5 存储 / HINCRBY 非整数与 HINCRBYFLOAT 非浮点报错（文案有差但归类一致）。

## 修复状态（2026-12-20 全部完成）

| 项 | 状态 | 修复方式 | 回归守卫 |
|---|---|---|---|
| HA-01 过期幽灵复活 | ✅ | `hashWriteCheckInTxn` 统一判活+清扫（TYPE_ 存在但计数键消失 → 清扫重建） | `TestHashAudit_ExpiredNoResurrection` |
| HA-02 HSetNX 无类型检查 | ✅ | 统一入口补 `ErrWrongType` | `TestHashAudit_WritePathWrongType` / `_Server_HSETNXWrongType` |
| HA-03 RDB 序列化死键 | ✅ | RDB 主循环按主值键判活跳过（全类型受益） | 远程 RDB 套件 + `TestHashAudit_DumpExpiredHash` |
| HA-04 DUMP 幽灵载荷 | ✅ | DUMP 入口主值键缺失 → no such key | `TestHashAudit_DumpExpiredHash` |
| HA-05 扁平键空间 | ✅ | 长度定界键空间 `HASH|<len>\|<key>\|f\|<field>` / `\|c`（不做历史迁移，compatibility.md 声明） | `TestHashAudit_KeyFormatIsolation` / `_Server_ColonFieldAndNestedKeys` |
| HA-06 解压绕行 | ✅ | parseHashIteratorKey/hGetAllFields/hGetAllFieldNames/HStrLen/HScan/HIncrBy/HIncrByFloat/DUMP 统一解压 | `TestHashAudit_DecompressedReads` |
| HA-07 HSET 返回值 | ✅ | `HSetMulti` 返回新增字段数 | `TestHashAudit_HSetMultiAtomicAndAdded` / `_Server_HSETArityAndReturn` |
| HA-08 空键残留 | ✅ | HDEL/HGETDEL/hExpire 删除路径归零删键 | `TestHashAudit_HDelLastFieldRemovesKey` ×2 |
| HA-09 HSCAN bookmark 跳过 | ✅ | Seek 全等校验才 Next（hash + 通用 SCAN 同模式） | `TestHashAudit_HScanBookmarkNoSkip` |
| HA-10 HINCRBYFLOAT 格式 | ✅ | `big.Float(prec=64)` 复刻 x87 long double + `%.17Lf`+去尾零 | `TestHashAudit_HIncrByFloatLongDouble` / `_Server_HINCRBYFLOATPrecision` |
| HA-11 过期键写操作"成功" | ✅ | 与 HA-01 同根 | `TestHashAudit_ExpiredNoResurrection` |
| HA-12 Del 不清扫 | ✅ | `!alive` 分支按类型清扫（hash 长度定界前缀） | `TestHashAudit_DelExpiredHashPurgesGhosts` |
| HA-13 HRANDFIELD count | ✅ | countSpecified + 0→空数组 + 无 count→bulk | `TestHashAudit_Server_HRANDFIELDShapes` |
| HA-14 溢出/inf/nan | ✅ | 溢出检查 + long double 范围 + 文案逐字对齐 | `TestHashAudit_HIncrByOverflow` / `_Server_HINCRBYFLOATErrors` |
| HA-15 字段 TTL 家族 | ✅ | `hash_field_ttl.go`：HEXPIRE/HPEXPIRE/HEXPIREAT/HPEXPIREAT/HTTL/HPTTL/HEXPIRETIME/HPEXPIRETIME/HPERSIST/HGETDEL/HSETEX/HGETEX + HSCAN NOVALUES（秒级粒度，文档声明） | `TestHashAudit_FieldTTL*` / `_Server_FieldTTL*` / 差分探针 T1–T50 |
| HA-16 HSET 奇数参数 | ✅ | `(len-1)%2` arity 校验 | `TestHashAudit_Server_HSETArityAndReturn` |
| HA-17 错误吞掉 | ✅ | HLEN/HGETALL/HKEYS/HVALS/HEXISTS/HSTRLEN/HScan 上抛 | handler 差分 |
| HA-18 DUMP 压缩载荷 | ✅ | DUMP 序列化解压（明文载荷） | `TestHashAudit_DumpRestoreRoundtrip` |
| HA-19 HRANDMEMBER | ✅ | dispatch/command_info/replication_helper/handler/store 全部移除 | `TestHashAudit_Server_HRANDMEMBERRemoved` |
| HA-20 HSCAN 错误文案 | ✅ | invalid cursor / not an integer or out of range | `TestHashAudit_Server_HSCANCursorError` |
| HA-21 cleanupOrphanedHashData | ✅ | 函数与调用点删除 | lint |
| HA-22 HMSet 无类型检查 | ✅ | 经 `HSetMulti` 统一入口 | `TestHashAudit_WritePathWrongType` |
| HA-23 HSET 非原子 | ✅ | `HSetMulti` 单事务/单锁/单传播 | `TestHashAudit_HSetMultiAtomicAndAdded` |
| HA-24 HGETALL 排序 | ✅ 保留 | compatibility.md 声明 | 差分基线 |
| HA-25 `__count__` 字段冲突（报告后新发现） | ✅ | 新键格式计数键为 `\|c`，字段键 `\|f\|`——物理隔离 | `TestHashAudit_KeyFormatIsolation` |
| （附带）`readRDBLength` 14 位长度误判（报告外历史 bug） | ✅ | `b&0xC0` 前缀判别；DUMP→RESTORE 回环修复（64..16383 字节长度） | `TestHashAudit_DumpRestoreRoundtrip` |

附带实现细节：`Exists`/`Type` 对 hash 以"至少一个存活字段"判活（字段全过期 → 键不存在，惰性清除 `maybePurgeEmptyHash`）；`RENAME` 拷贝保留字段 TTL；副本重放扩展 `HEXPIREAT/HPEXPIREAT/HPERSIST/HGETDEL/HSETEX`（`writeCmdHash`），HSET/HMSET 重放改 `HSetMulti` 原子路径。

## 修复优先级建议（历史记录，已全部执行）

1. **第一批（P0，互相耦合）**: HA-01+HA-11+HA-12（判活+清扫统一入口）→ HA-03/HA-04（RDB/DUMP 存活过滤，复用判活）→ HA-02/HA-22（类型检查补齐）→ HA-06/HA-18（解压统一，纯机械）。
2. **第二批（P1 独立项）**: HA-07/HA-23（HSetMulti 一次解决）、HA-08、HA-09（连同 scan.go 的 KEYS/SCAN 同模式检查）、HA-10。
3. **HA-05 单独立项**：涉及存储结构改造（`hash:<key>:meta` + 转义字段键），影响 DEL/RENAME/RDB/DUMP/cleanup 全路径，建议先出设计（对照 zset `meta|data|index` 分层与 KVrocks `storage::AppendNamespace` 的做法），再一次性迁移；迁移前在 `compatibility.md` 声明"键名/字段名含冒号时的行为差异"。
4. **第三批（P2）**: HA-13/HA-14/HA-16/HA-17/HA-20 为小改；HA-15（字段 TTL 家族）与 HA-19（移除 HRANDMEMBER）按排期；HA-21 建议直接删函数。

## 附录：复现方式

```bash
# 服务端
GOTOOLCHAIN=go1.27.5 go build -o /tmp/boltdb-audit ./cmd/boltDB/
/tmp/boltdb-audit -addr :16388 -dir /tmp/bolt-audit-hash -log-level error &
redis-server --port 16379 --dir /tmp/redis-probe --save '' --appendonly no --daemonize yes
python3 /tmp/hash_probe.py    # 54 用例
python3 /tmp/hash_probe2.py   # 27 用例（过期/字段TTL族/DUMP/RENAME嵌套/bookmark）
```

差分脚本随报告归档：`/tmp/hash_probe.py`、`/tmp/hash_probe2.py`（含 bookmark 跳过定向探针，见 HA-09 段内代码）。
