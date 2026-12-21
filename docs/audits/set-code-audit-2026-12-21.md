# Set 类型实现审核报告

- **日期**: 2026-12-21
- **审核对象**: `main` @ `ee73ba1`
- **方法**: 全量静态阅读（`internal/store/set.go` 1172 行、`internal/server/set_commands.go` 638 行，以及 del/rename/cleanup/memory/dump_restore/rdb/write_command/define/scan/queued_commands 中的 set 路径）+ Redis 8.2.1 差分实测（本机 16379 vs BoltDB 16388，探针 `/tmp/set_probe{,2,3}.py` 共 204 用例，RESP2 + RESP3）
- **差分环境复现**:
  ```bash
  redis-server --port 16379 --dir /tmp/redis-probe --save '' --appendonly no --daemonize yes
  /tmp/boltdb-audit -addr 127.0.0.1:16388 -dir /tmp/bolt-audit-set -log-level error   # go build -o /tmp/boltdb-audit ./cmd/boltDB/
  python3 /tmp/set_probe.py && python3 /tmp/set_probe2.py && python3 /tmp/set_probe3.py
  python3 /tmp/set_probe.py --resp3 && python3 /tmp/set_probe2.py --resp3
  ```

## 结论摘要

共确认 **27 项**问题：**P0×8**（嵌套键碰撞、过期死键幽灵读、异类型静默/覆盖数据、弹空不删键、STORE 覆盖异类型不清扫、`SRANDMEMBER` 无 arity panic、`SRANDMEMBER` 巨大负 count 卡死/OOM、`SMOVE` 同键删成员），**P1×8**（STORE 空结果不删 dest、STORE 不清 dest TTL、`SRANDMEMBER` 正 count 重复、`SMOVE` 目标死键清扫、`SCAN TYPE` 过滤未实现、RESP3 Set 形态、`cleanupOrphanedSetData`/`Check` 键空间、读命令吞错），**P2×11**（错误文案/arity/多余参数/小写命令名/SINTERCARD+SSCAN 参数校验/RESTORE 原子与 BUSYKEY/`RANDOMKEY` 判活/DUMP txn 外读/错误注入器）。

根因集中在四个结构性缺陷（与 hash/list 审核同构）：
1. **扁平键空间 `SET:<key>:member:<m>` / `SET:<key>:count`** —— 嵌套键碰撞、DEL/RENAME 误删、成员名 `count` 冲突；
2. **判活/类型检查缺失** —— 仅 `SCARD`/`SISMEMBER`/`SMEMBERS`/`SADD`/`SREM`/`SSCAN` 做了检查，`SPOP`/`SRANDMEMBER`/`SMOVE`/`SINTER*`/`SUNION*`/`SDIFF*`/`SMISMEMBER`/`SINTERCARD` 全部绕过（死键残留可见、异类型不报 WRONGTYPE、`SMOVE` 甚至覆盖目标异类型数据）；
3. **空集合键语义缺失** —— 弹空/STORE 空结果不删键（`EXISTS=1`/`TYPE=set` 残留）；STORE 用 `setEntryPreserveTTL` 错误保留 dest TTL；
4. **空串成员与「无成员」哨兵混用** —— `SPop`/`SRandMember` 返回 `string`，`member == ""` 被当作不存在返回 nil（与 list LS-03 同构）。

---

## 存储结构背景（修复前）

| 存储键 | 内容 | TTL |
|---|---|---|
| `TYPE_<key>` | `SET` | 无（永不过期） |
| `SET:<key>:count` | uint64 基数 | **键级 TTL 唯一锚点** |
| `SET:<key>:member:<member>` | 空值 | 无 |

修复后（SET-01，长度定界）：

| 存储键 | 内容 | TTL |
|---|---|---|
| `TYPE_<key>` | `SET` | 无 |
| `SET|<len(key)>|<key>|c` | uint64 基数 | 键级 TTL 唯一锚点 |
| `SET|<len(key)>|<key>|m|<member>` | 空值 | 无 |

---

## P0 — 数据正确性 / 崩溃 / 数据隔离

### SET-01 扁平键空间导致嵌套键碰撞、DEL/RENAME 误删

- **位置**: `internal/store/set.go:185`（`setKey`）、`del.go:90,179`、`rename.go:231,490`、`memory.go:87`、`cleanup.go:245`、`define.go:892`、`rdb.go:657,816`
- **现象**（探针 `collision-*`）:
  | 命令序列 | Redis 8.2.1 | BoltDB（修复前） |
  |---|---|---|
  | `SADD a b; SADD a:member count; SMEMBERS a` | `[b]` | `[b, count, member:count]` |
  | `SADD a x; SADD a:member y; SMEMBERS a` | `[x]` | `[count, member:y, x]` |
  | `SADD a x; SADD a:sub y; DEL a; EXISTS a:sub` | `1` | `0`（`DEL a` 删掉 `a:sub` 数据） |
  | `SADD a x; SADD a:sub y; RENAME a b; SMEMBERS a:sub` | `[y]` | `[]` |
- **根因**: `SET:` + key + `:member:` + member 扁平拼接——`a` 的成员 `member:count` 与 `a:member` 的 count 键相同；`SET:a:` 前缀同时匹配 `SET:a:sub:...`。
- **修复**: 长度定界键空间 `SET|<len(key)>|<key>|m|<member>` / `|c`（`setRoot`/`setDataPrefixBytes`/`setMemberPrefix`/`setCountKeyBytes` + `parseSetStorageKey`），同步 `getKeyValueKey`/`del`/`rename`/`copy`/`memory`/`cleanup`/`extractRawKey`/`dump_restore`/`rdb`。不做旧格式迁移（与 hash/list 一致）。

### SET-02 过期死键幽灵读（锚键过期、TYPE_ 残留）

- **位置**: `SPop`/`SPopN`/`SRandMember`/`SRandMemberN`/`SMove`/`SInter*`/`SUnion*`/`SDiff*`/`SMIsMember`/`SInterCard*`（全部直接读成员键）
- **现象**（探针 `expire-natural*`，`SADD e a b; EXPIRE e 1; sleep 2.2` 后）:
  | 命令 | Redis 8.2.1 | BoltDB（修复前） |
  |---|---|---|
  | `SPOP e` / `SPOP e 1` | nil / `[]` | `b` / `[b]`（弹出过期成员） |
  | `SRANDMEMBER e` / `e 1` | nil / `[]` | `b` / `[a]` |
  | `SMISMEMBER e a` | `[0]` | `[1]` |
  | `SINTERCARD 1 e` | `0` | `2` |
  | `SINTER e` / `SDIFF e b` | `[]` / `[]` | `[a]` / `[x]` |
  | `SINTERSTORE d e b` | `0`，d 不存在 | `1`，d=`{x}` |
  | `SMOVE e dst a` | `0` | `1`（移动过期成员） |
- **修复**: 统一 `setWriteCheckInTxn`（写路径：异类型 WRONGTYPE；死键清扫任意旧类型容器数据 + 本类型残留 + TYPE_，返回 alive=false）与 `setReadCheckInTxn`（读路径：异类型 WRONGTYPE；死键/缺失 → 空）；`setLiveMembersInTxn` 供集合运算统一判活。

### SET-03 异类型缺 WRONGTYPE；`SMOVE` 覆盖目标异类型数据

- **位置**: 同 SET-02 的命令族 + `SMove` 目标写入直接 `txn.Set(TYPE_, SET)`
- **现象**（探针 `wrongtype-*`、`smove-dst-*`）:
  | 命令（str 为 string 键） | Redis 8.2.1 | BoltDB（修复前） |
  |---|---|---|
  | `SPOP str` / `SPOP str 1` | WRONGTYPE | nil / `[]` |
  | `SRANDMEMBER str` / `str 1` | WRONGTYPE | nil / `[]` |
  | `SMOVE str dst m` | WRONGTYPE | `0` |
  | `SMOVE s str missing` | WRONGTYPE | `0` |
  | `SADD s a; SMOVE s str a` | WRONGTYPE，str 仍为 string | **`1`，str 被覆盖为 set，原值丢失** |
  | `SINTER s str` / `SUNION` / `SDIFF` | WRONGTYPE | `[a]` / `[]` |
  | `SINTERSTORE d str` 等 | WRONGTYPE | `0`（并创建 d） |
  | `SMISMEMBER str m` | WRONGTYPE | `[0]` |
  | `SINTERCARD 1 str` | WRONGTYPE | `0` |
  | `SMOVE str str a` / `SINTERSTORE str str` | WRONGTYPE | `0` |
- **修复**: 全部走 `setReadCheckInTxn`/`setWriteCheckInTxn`/`setLiveMembersInTxn`；`SMove` 语义对齐 Redis：源不存在 → 0（不查目标类型）；源活 → 检查目标类型（即使成员不在源）；同键 `SMOVE s s m` 只判成员存在（在 → 1 不变；不在 → 0，SET-05）。

### SET-04 弹空不删键

- **位置**: `SRem`（`removed>0` 写 count=0 保留 TYPE_）、`SPop`/`SPopN`（count 减到 0 仍写 count 键）、`SMove`（源 count 到 0 不删）
- **现象**: `SADD s a; SREM s a` → Redis `EXISTS=0/TYPE=none`；BoltDB `EXISTS=1/TYPE=set`。`SPOP s`/`SPOP s 5`/`SMOVE s d a` 同。
- **修复**: `deleteSetKeyInTxn`（前缀删全部数据 + 删 TYPE_），SREM/SPOP/SPOPN/SMOVE 归零即调用。

### SET-05 `SMOVE s s m` 删除成员并损坏 count

- **位置**: `SMove`（先删源成员，`alreadyInDest` 在删除前判断为 true → 不再添加）
- **现象**: `SADD s a b; SMOVE s s a` → Redis `1` 且 `SCARD=2`；BoltDB `1` 但 `SCARD=1`、成员 `a` 丢失（count 与实际成员不一致）。
- **修复**: 同键短路：`txn.Get(member)` 存在 → true 不变；否则 false。

### SET-06 `SRANDMEMBER` 无 arity 检查 → panic（连接断开）

- **位置**: `handleSRANDMEMBER` 直接 `args[0]`（无 `len(args) < 1` 检查）
- **现象**: `SRANDMEMBER` 无参数 → 服务端 recovered panic（`runtime error: index out of range`），连接被关闭（探针 `arity-srandmember` 收到 EOF）。
- **修复**: 全部 set handler 严格 arity（`len(args)` 精确校验），文案小写（SET-15）。

### SET-07 STORE 覆盖异类型 dest 不清扫（孤儿数据 + zset rank cache 脏）

- **位置**: `SInterStore`/`SUnionStore`/`SDiffStore`（只删 `SET:<dest>:` 前缀，然后 `txn.Set(TYPE_, SET)` 覆盖类型）
- **现象**: `SET d v; SINTERSTORE d a` → `TYPE d` 变 set 但 string 值键残留（`Check()` 报 orphan data keys）；`ZADD z 1 m; SINTERSTORE z a` → zset meta/data/index 残留且 rank cache 未失效。
- **修复**: `setStoreResultInTxn`：dest 为异类型（活/死）先 `purgeContainerDataInTxn` + zset `markZSetDirty`，再删 set 数据与 TYPE_，按结果重写。

### SET-08 STORE 空结果不删 dest

- **位置**: 同上（结果空仍写 count=0 + 保留 TYPE_）
- **现象**: `SADD a 1; SADD b 2; SADD d old; SINTERSTORE d a b` → Redis `EXISTS d=0/TYPE none/TTL -2`；BoltDB `EXISTS=1/TYPE=set`。
- **修复**: `len(result)==0` → 删 dest 数据与 TYPE_ 后返回 0。

### SET-09 STORE 不清 dest TTL

- **位置**: STORE 写 count 用 `setEntryPreserveTTL`
- **现象**: `SADD d old; EXPIRE d 200; SINTERSTORE d a` → Redis `TTL d=-1`；BoltDB `200`（保留旧 TTL）。
- **修复**: 覆盖 dest 用普通 `txn.Set`（新键无 TTL）；空结果删键。

### SET-10 `SRANDMEMBER` 正 count 重复 + 巨大负 count 卡死/OOM

- **位置**: `SRandMemberN`（`for range n { randomIntn(len) }` 对正负 count 都重复抽样；`n = -n` 对 MinInt64 溢出；`for range n` 对 9e18 循环）
- **现象**:
  | 命令 | Redis 8.2.1 | BoltDB（修复前） |
  |---|---|---|
  | `SADD s a b; SRANDMEMBER s 2` | `[a,b]`（不重复） | `[b,b]` |
  | `SRANDMEMBER s 5`（基数 2） | `[a,b]` | 5 个重复成员 |
  | `SRANDMEMBER s 9223372036854775807` | `[a,b]` | **超时/卡死**（循环 9e18 次 + 追加切片） |
  | `SRANDMEMBER s -9223372036854775808` | `ERR value is out of range, value must between -9223372036854775807 and 9223372036854775807` | `[]` |
- **修复**: 正 count → partial Fisher-Yates 不重复取 `min(count, len)`；负 count → 可重复抽样但绝对值上限 `maxSRandMemberNegative=1_000_000`（超出 `ERR value is out of range`，已声明偏差）；MinInt64 在 handler 报 Redis 专用文案；store 签名改 `int64`。

---

## P1 — 语义 / 形态 / 持久化

### SET-11 `SPOP` count 参数错误文案

- `SPOP s -1` → Redis `ERR value is out of range, must be positive`；BoltDB 返回空数组。
- `SPOP s abc` / 溢出数 → Redis 同文案；BoltDB `ERR value is not an integer or out of range`。
- 修复：`parseSPopCount`（`ParseInt` 失败或 <0 或溢出 → `ERR value is out of range, must be positive`）。

### SET-12 `SPOP`/`SRANDMEMBER` 多余参数

- `SPOP s 1 extra` / `SRANDMEMBER s 1 extra` → Redis `ERR syntax error`；BoltDB 忽略多余参数（arity 只查最少参数，多余报 syntax error）。

### SET-13 `SMOVE` 目标过期死键残留旧成员

- `SADD d old; EXPIRE d 1; sleep; SADD s a; SMOVE s d a; SMEMBERS d` → Redis `[a]`；BoltDB `[a, old]`。
- 修复：`setWriteCheckInTxn(destination)` 清扫死键残留后重建。

### SET-14 `SCARD`/`SMEMBERS`/`SISMEMBER`/`SMOVE` 多余参数未校验

- `SCARD s extra` / `SMEMBERS s extra` / `SISMEMBER s m extra` / `SMOVE s d m extra` → Redis `ERR wrong number of arguments for '<cmd>' command`；BoltDB 忽略多余参数。修复：精确 arity。

### SET-15 命令名小写

- 所有 set 命令 arity 文案为 `'SADD'` 等大写；Redis 8.2.1 为小写 `'sadd'`。修复：统一小写。

### SET-16 `SINTERCARD` 参数校验文案

| 输入 | Redis 8.2.1 | BoltDB（修复前） |
|---|---|---|
| `SINTERCARD 0 a` / `-1 a` / `x a` | `ERR numkeys should be greater than 0` | `ERR wrong number of arguments for 'SINTERCARD' command` |
| `SINTERCARD 3 a` | `ERR Number of keys can't be greater than number of args` | 同上 |
| `SINTERCARD 1 a LIMIT -1` / `LIMIT x` | `ERR LIMIT can't be negative` | `ERR value is not an integer or out of range` |
| `SINTERCARD 1 a LIMIT`（缺值） | `ERR syntax error` | 忽略（返回结果） |
| `SINTERCARD 1 a extra` | `ERR syntax error` | 忽略（返回结果） |

修复：handler 重写参数解析（`numkeys` `ParseInt`；`LIMIT` 必须恰好两参且 `ParseInt` 且 >=0）。

### SET-17 `SSCAN` 参数校验

| 输入 | Redis 8.2.1 | BoltDB（修复前） |
|---|---|---|
| `SSCAN s abc` / `-1` / 溢出 | `ERR invalid cursor` | `ERR value is not an integer` |
| `SSCAN s 0 COUNT x` | `ERR value is not an integer or out of range` | `ERR value is not an integer` |
| `SSCAN s 0 COUNT 0` / `COUNT -1` | `ERR syntax error` | 忽略（返回结果） |
| `SSCAN s 0 FOO bar` | `ERR syntax error` | 忽略 |
| `SSCAN s 0 MATCH` / `COUNT`（缺值） | `ERR syntax error` | 忽略 |

修复：handler 选项循环解析，严格校验。

### SET-18 `SCAN TYPE` 过滤未实现（跨族）

- `SCAN 0 TYPE set` → Redis 只返回 set 键；BoltDB 返回全部键（`handleSCAN` 只解析固定位置的 MATCH/COUNT，TYPE 被忽略）。
- 修复：`ScanWithType(cursor, pattern, typeFilter, count)` + `keyScanTypeMatchesInTxn`/`redisTypeNameOf`（类型名大小写不敏感；未知类型匹配不到任何键）；`handleSCAN` 重写为选项循环并支持 `MATCH`/`COUNT`/`TYPE`（含 `COUNT<=0` → syntax error、未知选项 → syntax error、无参数 → arity、非法游标 → `ERR invalid cursor`）。

### SET-19 RESP3 形态

| 命令 | Redis 8.2.1 RESP3 | BoltDB（修复前） |
|---|---|---|
| `SMEMBERS`/`SINTER`/`SUNION`/`SDIFF` | `~` Set（空集也 `~0`） | `*` Array |
| `SPOP key count`（含 0/空） | `~` Set | `*` Array |
| `SRANDMEMBER key count` | `*` Array | `*` Array ✓ |
| `SMISMEMBER` | `*` 整数数组 | ✓ |
| `SSCAN` | `* [bulk cursor, * members]` | ✓ |

修复：`setMembersRESP`（RESP3 → `proto.Set`，RESP2 → `proto.Array`）用于 SMEMBERS/SINTER/SUNION/SDIFF/SPOP-count；`setArrayRESP` 用于 SRANDMEMBER-count。

### SET-20 读命令吞错误

- `handleSCARD`/`handleSISMEMBER`/`handleSMEMBERS` 在 store 错误时返回 0/空数组；`handleSINTER`/`SUNION`/`SDIFF` 吞错误返回空数组（异类型时尤其掩盖 WRONGTYPE）。修复：统一 `wrapStoreError` 上抛。

### SET-21 `RESTORE` 已存在键错误文案（跨族）

- Redis `BUSYKEY Target key name already exists.`；BoltDB `ERR target key already exists`。修复：改文案（`Restore` 入口）。

### SET-22 `RESTORE` set 分支非原子

- 逐成员 `s.SAdd`（每成员一个事务，部分可见/中途失败留半成品）。修复：`restoreSetKey` 单事务（`deleteSetKeyInTxn` + 成员 + count + TYPE_；传播一个 `SADD key m...` 帧；空集合不建键）。

### SET-23 `cleanupOrphanedSetData`/`checkDataExists`/`extractRawKey` 键空间

- 旧实现按 `SET:` 扁平前缀解析（`parts[1]`），长度定界后失效。修复：`parseSetStorageKey` + `setDataPrefixBytes`；`Check()` 通过 `extractRawKey` 新分支还原逻辑键。

### SET-24 `RANDOMKEY` 不判活（跨族）

- 过期 set（TYPE_ 残留）后 `RANDOMKEY` 返回该死键；Redis 返回 nil。修复：`RandomKey` 蓄水池采样前 `keyScanAliveInTxn`。

### SET-25 `DUMP` set 分支在事务外读取

- `dumpSimpleKeyValue` 接收 `txn` 却调用 `s.SMembers(key)`（另开 View，一致性/嵌套事务分叉）。修复：改用 `getAllMembers(txn, key)`（同一事务快照）。

### SET-26 `SPOP`/`SRANDMEMBER` 空成员名返回 nil

- `SADD s ""; SPOP s` → Redis 空 bulk `""`；BoltDB `member == ""` 当作空返回 nil bulk。`SRANDMEMBER` 同。
- 修复：三态 API `SPop(key) (string, bool, error)`、`SRandMember(key) (string, bool, error)`（found 判空）；queued_commands 同步。

### SET-27 写路径错误注入器缺失

- `SAdd` 有 `checkErrorInjector`，`SRem`/`SPopN`/`SMove`/`SInterStore`/`SUnionStore`/`SDiffStore` 没有。修复：补齐。

---

## P2 / 已声明偏差（不修）

| 项 | Redis 8.2.1 | BoltDB | 处理 |
|---|---|---|---|
| `OBJECT ENCODING` | `listpack`（小集合）/`hashtable` | 统一 `hashtable` | 已声明偏差（与 hash/zset/list 一致） |
| `DUMP` 载荷 | 内部格式（带版本+CRC 的 Redis 序列化） | `REDIS0009` 明文 RDB 子集 | 已声明偏差（自回环可用，不与真实 Redis 互操作） |
| TTL 秒级粒度 | 毫秒级 | 秒级向上取整（`RESTORE ttl=100` → TTL 1 而非 0） | 已声明偏差（`compatibility.md`） |
| `SRANDMEMBER` 负 count 上限 | 无显式上限（受 output-buffer-limit 限制） | 绝对值上限 1,000,000 | 已声明偏差（防 OOM） |
| 成员返回顺序 | 未定义 | Badger 字典序 | 客户端不应依赖 |

---

## 修复状态（2026-12-21 实施）

全部 27 项已修复。回归守卫：`internal/store/set_audit_fixes_test.go`（9 项）+
`internal/server/set_audit_fixes_test.go`（5 项）；差分探针 204 用例（RESP2+RESP3）仅剩已声明偏差与随机项。

| 项 | 状态 | 修复要点 |
|---|---|---|
| SET-01 | ✅ | 长度定界键空间 `SET|<len>|<key>|m|<member>` / `|c`；`setRoot`/`setDataPrefixBytes`/`setMemberPrefix`/`setCountKeyBytes`/`parseSetStorageKey`；同步 del/rename/copy/memory/cleanup/define/dump_restore/rdb |
| SET-02 | ✅ | `setWriteCheckInTxn`/`setReadCheckInTxn`/`setLiveMembersInTxn`；全部读写路径判活（死键清扫 + 空） |
| SET-03 | ✅ | 全部命令异类型 WRONGTYPE；`SMove` 源不存在先返回 0、源活检查目标类型；`SInter*` 全源先类型检查 |
| SET-04 | ✅ | `deleteSetKeyInTxn`；SREM/SPOP/SPOPN/SMOVE 弹空删键 |
| SET-05 | ✅ | `SMove` 同键短路（在 → true 不变；不在 → false） |
| SET-06 | ✅ | 所有 handler 精确 arity（`SRANDMEMBER` 无参不再 panic） |
| SET-07 | ✅ | `setStoreResultInTxn` 覆盖异类型清扫 + zset `markZSetDirty` |
| SET-08 | ✅ | STORE 空结果删 dest（数据 + TYPE_） |
| SET-09 | ✅ | STORE 覆盖 dest 用普通 Set（清 TTL） |
| SET-10 | ✅ | 正 count partial Fisher-Yates 不重复；负 count 可重复 + 上限 1,000,000；MinInt64 文案；store 用 int64 |
| SET-11 | ✅ | `parseSPopCount` → `ERR value is out of range, must be positive` |
| SET-12 | ✅ | SPOP/SRANDMEMBER >2 参数 → `ERR syntax error` |
| SET-13 | ✅ | `SMove` 目标走 `setWriteCheckInTxn`（死键清扫重建） |
| SET-14 | ✅ | SCARD/SMEMBERS/SISMEMBER/SMOVE 精确 arity |
| SET-15 | ✅ | 命令名小写 |
| SET-16 | ✅ | SINTERCARD numkeys/LIMIT/多余参数校验 |
| SET-17 | ✅ | SSCAN 游标/COUNT/选项/缺值校验 |
| SET-18 | ✅ | `ScanWithType` + `keyScanTypeMatchesInTxn`；`handleSCAN` 选项循环（MATCH/COUNT/TYPE） |
| SET-19 | ✅ | `setMembersRESP`（RESP3 `proto.Set`）/`setArrayRESP`（SRANDMEMBER） |
| SET-20 | ✅ | 读命令错误上抛 `wrapStoreError` |
| SET-21 | ✅ | `BUSYKEY Target key name already exists.` |
| SET-22 | ✅ | `restoreSetKey` 单事务（+ 单 SADD 传播帧） |
| SET-23 | ✅ | `cleanupOrphanedSetData`/`checkDataExists`/`extractRawKey` 新键空间 |
| SET-24 | ✅ | `RandomKey` 判活 |
| SET-25 | ✅ | `dumpSimpleKeyValue` set 分支用 `getAllMembers(txn, key)` |
| SET-26 | ✅ | `SPop`/`SRandMember` 三态 `(string, bool, error)`；queued_commands 同步 |
| SET-27 | ✅ | 写命令补齐 `checkErrorInjector` |

## 差分汇总

| 探针 | 用例 | 修复前不一致 | 修复后不一致 |
|---|---|---|---|
| `set_probe.py`（RESP2） | 138 | 68 | 4（随机 SPOP/SRANDMEMBER 成员、DUMP 格式、OBJECT ENCODING） |
| `set_probe.py --resp3` | 138 | 未单独统计 | 4（同上） |
| `set_probe2.py`（RESP2，过期/覆盖/扫描/恢复） | 39 | 22 | 1（RESTORE ttl=100 秒级取整，已声明偏差） |
| `set_probe2.py --resp3` | 39 | 未单独统计 | 1（同上） |
| `set_probe3.py`（空成员/极大 count/死键/多参） | 27 | 17 | 0 |
| **合计** | **204** | **107（已统计部分）** | **6（全部为已声明偏差或随机项）** |
