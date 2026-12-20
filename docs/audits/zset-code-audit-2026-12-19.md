# Sorted Set 代码审核报告

- **日期**: 2026-12-19
- **审核对象**: `main` @ `8bfd4f3`（v8.62.0 后文档/配置修正已合并）
- **范围**: `internal/store/{zset_types,zadd_zrem,zrange,zlex,zscan_rand,zpop,zrank,zcard_score,zinter_store,zset_rank_cache}.go`、`internal/server/zset_commands.go`、ZSET/GEO 相关读路径、RDB/DUMP 持久化路径、副本重放 `write_command.go` 的 Z* 分支
- **对照基线**: 本机 `redis-server 8.2.1`（Redis 8 协议/语义）
- **方法**:
  1. 静态阅读全部 zset store/server 实现与相关 `Del`/`Expire`/`Dump`/`WriteCommand` 路径
  2. 构建当前 HEAD 的 `boltDB`（`-race` 无关的普通构建）与本机 Redis 8.2.1 同时启动，编写差分脚本对同一命令序列比对 RESP 响应（96 条基线用例 + 约 80 条针对边界/过期/回复形状的定向探测）
  3. 只在本地做行为差分，未改任何业务代码；远程 `-race` 套件未触发（本次无代码变更）

## 结论摘要

共确认 **27 项**问题，其中 **6 项 P0（数据正确性/持久化失真）**、**16 项 P1（Redis 语义/协议偏差）**、**5 项 P2（兼容性与可维护性）**。

按根因聚类，最严重的几处是：

1. **`zSetDelInTxn` 删除前缀拼错**：只删掉 `meta`/`TYPE_`，`data`/`index` 键全部残留，导致 `ZUNIONSTORE/ZINTERSTORE/ZDIFFSTORE/ZSetDel` 目标键残留旧成员、自覆盖写 `ZCARD=0` 但索引仍是旧数据。
2. **`ZINCRBY` 不校验类型**：对 string 键执行会把键静默覆盖成 zset，原值丢失（`TYPE` 从 `string` 变 `zset`）。
3. **zset 写命令不保留 TTL**（`ZADD` 重写 meta 时清掉 Badger 条目过期时间），且过期只作用于 meta 键、data/index 仍存活 → 过期 zset 仍在 `ZSCORE/ZRANGEBYSCORE/ZSCAN/ZRANK/ZRANDMEMBER` 可见，`ZADD` 会“复活”旧成员。
4. **`ZADD` 单条命令重复 member**：同一事务内读取看不到前一个 pending op，产生两条索引、card 多加、`ZRANK` 错位。
5. **RDB/DUMP/全量同步分数用 `%.10g` 序列化**：`0.30000000000000004` 落盘成 `0.3`，FULLRESYNC 与 DUMP/RESTORE 丢精度。
6. **`ZRANGESTORE`**：`REV` 的 rank 语义反了、`BYLEX` 分支把 score 丢成 0、LIMIT 语义与 Redis 不一致。

---

## P0 — 数据正确性 / 持久化失真

### ZS-01 `zSetDelInTxn` 删除前缀缺失，整键删除不完整（P0）

**位置**: `internal/store/zadd_zrem.go:403-439`（`dataPrefix`/`indexPrefix`）

```go
dataPrefix := []byte(zSetName + sortedSetData)    // "d:data:" ❌
indexPrefix := []byte(zSetName + sortedSetIndex)  // "d:index:" ❌
```

实际键格式是 `zset:<name>:data:<member>` / `zset:<name>:index:...`，两个 prefix 都少了 `zset:` 前缀和分隔符，`ValidForPrefix` 永远不命中，只删除了 `meta` 与 `TYPE_`。

**实测影响**:
- `ZUNIONSTORE dst 1 src`（`dst` 已有旧成员 `old`/`old2`）：`ZCARD dst` 为新集合大小，但 `ZRANGE dst 0 -1 WITHSCORES`、`ZRANGEBYSCORE`、`ZSCAN` 仍返回旧成员+新成员混合；`ZSCORE dst old` 仍能返回旧分数；`ZRANK` 错位。
- `ZINTERSTORE dst 2 a c` 结果为空时：`EXISTS dst=0`、`TYPE dst=none`，但旧成员仍通过 `ZRANGEBYSCORE`/`ZSCAN` 可见。
- `ZUNIONSTORE zu 1 zu`（自覆盖）：`ZCARD zu=0`，但 `ZSCAN zu 0` 还返回 `['a','1','b','2']`（`zAddMembersInTxn` 读到残留 data 键误判“已存在”，`meta.Card` 不再增加）。
- `ZDIFFSTORE` 同源路径 `zStoreReplaceFromMembers` 同样受影响；导出方法 `ZSetDel` 直接调用 `zSetDelInTxn`，等于只删了 meta/type。

**对比 Redis**: 目标键被完全替换，旧成员不可见。

**建议**: 用 `keyBadgerGet(prefixKeySortedSetBytes, []byte(zSetName+sortedSetData/indexPrefix))` 或复用 `deleteByPrefix(txn, []byte("zset:"+name+":"))`；补测试：带旧成员的目标键执行三种 STORE、自覆盖、空结果、`ZSetDel`。

---

### ZS-02 `ZINCRBY` 不检查键类型，直接覆盖 string 键（P0）

**位置**: `internal/store/zcard_score.go:166-180`（`ZIncrBy`）

```go
if err := txn.Set(badgerTypeKey, []byte(KeyTypeSortedSet)); err != nil {
    return err
}
```

没有先读 `TYPE_` 校验。实测：

```
SET ws v          -> OK
ZINCRBY ws 1 m    -> Redis: WRONGTYPE | BoltDB: "1"
TYPE ws           -> Redis: string (原值保留) | BoltDB: zset (已破坏)
GET ws            -> BoltDB: WRONGTYPE (原值丢失)
```

**影响**: 用户对 string 键误用 `ZINCRBY` 会直接丢数据并把键改成 zset；副本重放同样会静默覆盖。

**建议**: 与 `zAddMembersInTxnOpts` 一致，先 `txn.Get(typeKey)` 检查 `keyType != KeyTypeSortedSet → ErrWrongType`，并在 handler 层用 `wrapStoreError`（当前 handler 已经是 `wrapStoreError`，store 层返回 WRONGTYPE 即可）。补 `TestZINCRBY_WrongType`。

---

### ZS-03 zset 写命令清除既有 TTL（P0，泛化到全部容器类型）

**位置**: `internal/store/zadd_zrem.go:260`、`internal/store/zcard_score.go:244`、`internal/store/zadd_zrem.go:554`（`ZRem`/`ZRemRange*` 复用 `zRemMemberInTxn`）等所有重写 `metaKey` 的 `txn.Set`；以及 `Expire/PExpire` 把 TTL 只挂在 `valueKey`（zset 即 `metaKey`）上（`internal/store/base.go:30-32`, `178-191`, `267-278`）。

Badger 的过期时间在 entry 级别；用 `txn.Set(metaKey, encodeMeta(meta))` 新建 entry 时未带 `ExpiresAt`，TTL 被清零。实测：

```
ZADD zt 1 a -> EXPIRE zt 100 -> TTL = 100
ZADD zt 2 b -> Redis TTL=100 | BoltDB TTL=-1   ❌
ZINCRBY zt 1 a / ZREM zt b / ZPOPMIN / ZREMRANGEBYSCORE 同样把 TTL 清零
```

同源现象（说明是通用问题，不是 zset 独有）：对带 TTL 的 Hash/Set/List 执行 `HSET/SADD/RPUSH` 后 `TTL` 也从 100 变 -1（实测）。

**影响**: 任何写了 TTL 的有序集合，后续一次普通写就变永久键；内存/磁盘回收失效。

**建议**: 写 `valueKey` 时保留原 entry 的 `ExpiresAt`（从 `valueItem.ExpiresAt()` 带入新 entry，或统一 `getKeyValueKey` 的写入封装保留 TTL）；补 `TestZAdd_PreservesTTL` 等回归。

---

### ZS-04 过期后 zset 僵尸成员仍可读；`ZADD` 复活旧成员（P0）

**位置**: `internal/store/zadd_zrem.go` / `zcard_score.go` / `zrange.go` / `zscan_rand.go` / `zrank.go`；根因同上：TTL 只加在 `metaKey`，`data`/`index`/`TYPE_` 条目没有过期时间，且多数读路径只按前缀扫描 index/data，不检查 meta/类型存活。

实测（`ZADD e 1 a 2 b; PEXPIRE e 1000; sleep 2.2`）：

| 命令 | Redis 8.2.1 | BoltDB |
|---|---|---|
| `EXISTS e` | 0 | 1 |
| `TYPE e` | none | zset |
| `ZCARD e` | 0 | 0（读 meta 缺失） |
| `ZRANGE e 0 -1` | [] | []（读 meta 缺失） |
| `ZRANGEBYSCORE e -inf +inf` | [] | **['a','b']** |
| `ZREVRANGEBYSCORE` | [] | **['b','a']** |
| `ZCOUNT e -inf +inf` | 0 | **2** |
| `ZSCORE e a` | nil | **'1'** |
| `ZRANK e a` | nil | **0** |
| `ZSCAN e 0` | ['0',[]] | **[0, ['a','1','b','2']]** |
| `ZRANDMEMBER e 1` | [] | **['a']** |
| `ZREM e a` | 0 | **1** |

失效后执行 `ZADD e2 5 c`：Redis 只剩 `c=5`；BoltDB 返回 `['a','1','b','5']`、`ZCARD=2`——旧成员复活。

同根因泛化：string 过期后 `EXISTS=1`、`TYPE=string`（`GET` 返回 nil）；hash 过期后 `HGET`/`HGETALL` 仍返回旧字段（`HLEN=0`、`EXISTS=1`）。建议把“过期判断”和容器子键清理做成统一路径。

**建议**: 读路径先确认 meta 未过期（或把过期标记/删除做成惰性回收），`ZADD` 前若 meta 过期先清掉整个 `zset:<key>:` 前缀；`EXISTS/TYPE` 统一按实际 value 状态判断。补过期后全读命令矩阵回归。

---

### ZS-05 `ZADD` 同一命令内重复 member 产生重复索引与错账（P0）

**位置**: `internal/store/zadd_zrem.go:181-257`（`zAddMembersInTxnOpts` 内循环）

循环里用 `txn.Get(dataKey)` 判断成员是否存在，但本事务前面 append 到 `ops` 的写还没落到 txn，第二个同名 pair 依然看到 `ErrKeyNotFound`，于是生成两条 `indexKey` 并 `addedCount++` 两次。

实测：

```
ZADD z 1 a 2 a                -> Redis 1 | BoltDB 2
ZCARD z                       -> Redis 1 | BoltDB 2
ZRANGE z 0 -1 WITHSCORES      -> Redis ['a','2'] | BoltDB ['a','1','a','2']
ZCOUNT z -inf +inf            -> Redis 1 | BoltDB 2
ZRANK z a                     -> Redis 0 | BoltDB 1 (索引里 a 出现两次)
ZSCAN z 0                     -> 重复 a
ZADD z 1 a 2 a 3 a            -> Redis 1 | BoltDB 3, ZCARD=3
```

已有成员场景：`ZADD z 1 a` 后 `ZADD z 2 a 3 a`，索引残留旧分数 `2`（`ZRANGE` 返回 `['a','2','a','3']`）。

**影响**: 同一批量 ZADD 传入重复 member（客户端拼装、重放帧）会永久污染索引：重复返回、`ZCARD` 虚增、`ZRANK` 错位；副本重放放大同样问题。

**建议**: 命令入口按 member 合并（后者覆盖前者），或在 store 内维护 pending 状态 map 处理“已在本事务中写入”的成员；全量操作（STORE/restore）也走同一去重逻辑。补测试覆盖 `ZADD` 同命令重复、NX/XX/GT/LT/INCR 与重复组合。

---

### ZS-06 RDB/DUMP/全量同步分数用 `%.10g` 截断精度（P0）

**位置**:
- `internal/store/dump_restore.go:456`：`scoreBytes := []byte(fmt.Sprintf("%.10g", m.Score))`
- `internal/replication/rdb.go:403`：同上
- `internal/store/geospatial.go` 已用 `FormatFloat('f', -1)`，不受影响

实测：

```
ZADD zd 0.30000000000000004 a 1e-7 b
DUMP zd  -> REDIS0009... $3 "0.3" （Redis 保留全精度文本）
RESTORE zd
ZSCORE zd a -> '0.3'（Redis '0.30000000000000004'）
```

**影响**: `DUMP`/`RESTORE`、RDB 快照、FULLRESYNC 传到从节点后 score 与主节点不一致（10 位有效数字后的差异全部丢失），副本从此与主节点数据分叉，而校验/水位不会发现（score 值级差异）。

**建议**: 统一用 `strconv.FormatFloat(m.Score, 'g', -1, 64)`（或 Redis 等价的 17 位最短表示）写入 RDB/DUMP；同时读取侧把 `ParseFloat` 错误上抛（当前 `dump_restore.go:718` 忽略错误）。补 DUMP/RESTORE、RDB roundtrip、FULLRESYNC 分数精度守卫。

---

## P1 — Redis 语义 / 协议偏差

### ZS-07 `ZADD ... CH` 分数未变化仍返回 1（P1）
**位置**: `internal/store/zadd_zrem.go:253`（`changed++` 无条件）。
实测 `ZADD z 5 a` 后 `ZADD z CH 5 a`：Redis 返回 `0`，BoltDB 返回 `1`。分数不变时不应计入 `changed`（`addedCount` 与“实际变更计数”要区分）。

### ZS-08 全跳过/无写入的 `ZADD` 仍创建 ghost 键（P1）
**位置**: `internal/store/zadd_zrem.go:153`（先写 type）、`175`（`meta.Version++`）、`260`（无 ops 也写 meta）。
实测 `ZADD g XX 1 a`（缺键）：Redis `EXISTS=0`、`DBSIZE` 不增加；BoltDB `EXISTS=1`、`TYPE=zset`、`TTL=-1`，`DBSIZE` 多一个空集合。`INCR XX` 缺键同样留下 ghost。应延迟 type/meta 写入到确有 op 时。

### ZS-09 `ZADD` 奇数参数静默截断而非报错（P1）
**位置**: `internal/server/zset_commands.go:295-298`（`if i+1 >= len(args) { break }`）。
实测 `ZADD zo 1 a 2`：Redis `ERR syntax error` 且不写入；BoltDB 写入 `a` 并返回 `1`。应在尾部为奇数时返回 `ERR syntax error`。

### ZS-10 缺失 `WRONGTYPE` 校验的命令组（P1）
逐项实测（先 `SET ws v`）：
| 命令 | Redis | BoltDB |
|---|---|---|
| `ZRANK ws m` / `ZREVRANK ws m` | WRONGTYPE | nil（`internal/store/zrank.go` 未检查类型，只查 data 键） |
| `ZSCAN ws 0` | WRONGTYPE | `[0, []]`（`internal/store/zscan_rand.go` 未检查类型） |
| `ZREMRANGEBYRANK ws 0 -1` | WRONGTYPE | `0`（走 `zRangeMembersByRankInTxn`，只读 meta 缺失即返回空，不检查类型） |
| `ZREMRANGEBYLEX ws - +` | WRONGTYPE | `0`（`zRangeAllMembersInTxn` 不检查类型） |
| `ZINTERSTORE dst 2 z1 ws` / `ZINTER 2 z1 ws` | WRONGTYPE | 0 / 空（`zInterScoresInTxn` 只对首 key 调用 `checkKeyType`，后续 key 用 `txn.Get` 误当空集；`zinter_store.go` 同） |
| `ZINTERCARD 2 z1 ws` | WRONGTYPE | 0（同上） |
| `ZDIFF 2 z1 ws` / `ZDIFFSTORE dst 2 z1 ws` | WRONGTYPE | 返回首集合结果（`zDiffMembersInTxn` 同样未检查后续 key 类型） |

**建议**: store 层每个命令入口（含多 key 的第二键起）统一做 `checkKeyType`；handler 对 `ErrWrongType` 已走 `wrapStoreError`，补齐即可。

### ZS-11 `ZRANGESTORE` 多处语义错误（P1）
**位置**: `internal/server/zset_commands.go:1899-1991`（`loadZRangeStoreMembers`）、`1969-1990`、`handleZRANGESTORE:1993-2018`。
- **`REV` + rank 范围错误**: Redis 中 `ZRANGESTORE d s 0 1 REV` 从高分端取 2 个（`c,d`）；BoltDB 返回 `0`、结果为空。`1 0 REV` Redis 空、BoltDB 却写入 `a,b`。当前代码只是把 `start/stop` 互换后调用正向 `ZRange`，没有按反向语义映射并保持结果顺序。
- **`BYLEX` 丢分数**: `loadZRangeStoreMembers` 对 lex 成员构造 `ZSetMember{Member: m, Score: 0}`，实测 `ZADD s 10 a 20 b 30 c` + `ZRANGESTORE d s [a [b BYLEX`：Redis `d` 的分数是 `10/20`；BoltDB 全为 `0,0`。
- **`BYLEX` 边界未校验**: Redis `ZRANGESTORE d s a b BYLEX` 报 `ERR min or max not valid string range item`；BoltDB 接受并写入。同类 `ZRANGEBYLEX`/`ZLEXCOUNT`/`ZREMRANGEBYLEX` 也未校验 plain bound（`ZRANGEBYLEX zl a c` Redis 报错，BoltDB 返回全部成员）。
- **`LIMIT` 语义**: `LIMIT 0 0` / `LIMIT -1 2` 在 Redis 返回空/0；BoltDB 当作无限制返回全部。
- **原子性**: handler 是 `Del(dst)` 然后 `ZAdd(dst, ...)` 两次提交，中间失败/崩溃会导致目标键丢失或半写；Redis 语义是单次原子替换。

### ZS-12 `LIMIT` offset/count 边界语义全族错误（P1）
**位置**: `internal/store/zrange.go:62-71`（`applyZSetScoreOffsetCount`）、`internal/store/zlex.go:125-204`。
实测脚本覆盖：
- `ZRANGEBYSCORE s -inf +inf LIMIT 0 0`：Redis `[]`；BoltDB 返回全部（`count <= 0` 被当作不限）。
- `LIMIT 2 0`：Redis `[]`；BoltDB 返回 `[c,d,e]`。
- `LIMIT -1 2`：Redis `[]`；BoltDB 返回 `[a,b]`（负 offset 被当作 0）。
- `LIMIT 1 -1`：两边都返回剩余（`-1` 是 Redis 的“到结尾”约定，需保留）。
- `ZRANGEBYLEX l - + LIMIT 0 0`、`LIMIT -1 2` 同上偏差；`ZRANGESTORE ... BYSCORE LIMIT 0 0` 同样落为全量。
**建议**: 统一实现 `offset < 0 → 空`、`count == 0 → 空`、`count < 0 → 不限制`，供 score/lex/rev/rangeStore 共用。

### ZS-13 `-0` 分数编码成 NaN，导致读回 `nan` 并污染后续 `ZINCRBY`（P1）
**位置**: `internal/store/zset_types.go:38-46`（`encodeScoreInto`）、`67-75`（`decodeScore`）。
`encodeScoreInto` 用 `if score >= 0`，Go 中 `-0.0 >= 0` 为 true，`math.Float64bits(-0.0)=0x8000...` 与 sign-bit 翻转后成 0，`decodeScore` 把 0 按负数路径取反，得到 `NaN`。实测：

```
ZADD zn -0 a     -> ZSCORE zn a  => Redis '0' | BoltDB 'nan'
ZRANGE zn 0 -1 WITHSCORES => Redis ['a','0'] | BoltDB ['a','nan']
ZINCRBY zn 1 a   -> Redis '1' | BoltDB ERR resulting score is not a number (NaN)
```

**建议**: 编码前规范化 `-0` 为 `0`（`if score == 0 { score = 0 }`）或按 `math.Signbit` 处理并把 -0 映射到正零；补 `-0/+0` 编码往返单测。

### ZS-14 `ZMSCORE` 缺键返回单 nil 而非等长 nil 数组；且实现有冗余读（P1）
**位置**: `internal/server/zset_commands.go:733-752`。
实测 `ZMSCORE nope a b`：Redis 返回 `[None, None]`（整键不存在仍返回成员个数长度的 nil 数组），BoltDB 返回 `None`（`*proto.Null`/bulk nil 单值）。
另外 `handleZMSCORE` 先做 `ZCard` 再对每个 0 分成员逐个 `ZScore`，对 N 个成员是 O(N log N) 额外读；且 0 分成员是否存在依赖 `s == 0.0` 分支，存在性判断应直接用 `ZMScore` 返回的 `exists` 标志。
**建议**: 修改 `ZMScore` 返回 `[]float64` + 存在标志，handler 直接按长度生成数组；缺键返回长度 len(members) 的 nil 数组。

### ZS-15 `ZPOPMIN/ZPOPMAX` 参数与负 count 校验错误（P1）
**位置**: `internal/server/zset_commands.go:436-443`, `468-475`；`internal/store/zpop.go:11-14`, `50-53`。
- `ZPOPMIN z -1`：Redis `ERR value is out of range, must be positive`；BoltDB 返回空数组（store 层 `count <= 0` 直接 nil）。
- `ZPOPMIN z abc`：Redis `ERR value is out of range, must be positive`；BoltDB `ERR value is not an integer`。
- `ZPOPMAX z 1 x`：Redis `ERR syntax error`；BoltDB 忽略多余参数并弹出。
- `ZPOPMAX z 0`：两边都返回空。（`ZPOPMIN`/`ZPOPMAX` 接受 `count=0` 合法）
**建议**: 参数解析统一走整数错误提示并拒绝 <0 与多余参数；store 层保留 `count==0` 合法、负数由 handler 拦截。

### ZS-16 回复形状错误：`ZMPOP`/`BZMPOP` 与 RESP3 `ZPOP*`（P1）
**位置**: `internal/server/zset_commands.go:1308-1318`（`handleZMPOP`）/`1380-1390`（`handleBZMPOP`）；`428-488` 的 `ZPOPMIN/MAX` RESP3 路径。
- `ZMPOP 1 z MIN` 实测：Redis（RESP2）返回 `*2 [bulk z, *1 [*2 [bulk a, bulk 1]]]`；BoltDB 返回扁平 `*3 [z, a, 1]`。
- RESP3 `HELLO 3` 后 `ZPOPMIN z 2`：Redis 返回 `*2 [*2 [a, ,1], *2 [b, ,2]]`（嵌套数组+Double）；BoltDB 返回扁平 `*4 [a, $1, b, $2]`（`zset_commands.go:454,486` 用 `fmt.Sprintf("%.10g")`）。
- 现有形状测试反而锁定了错误形状：`internal/server/handler_coverage_test.go:2571-2645` 断言 `arr.Args[1]=="one"`（扁平），`handler_resp_shape_test.go:160-175` 断言 ZSCAN 游标为 `proto.Integer`。修改实现时需同步改这些测试。
**建议**: 按 Redis 协议返回 `[key, [[member, score], ...]]`；RESP3 的 score 用 `proto.Double`；更新覆盖测试的断言。

### ZS-17 `ZRANK/ZREVRANK` 不支持 `WITHSCORE` 且忽略未知尾参（P1）
**位置**: `internal/server/zset_commands.go:616-671`。
实测：`ZRANK z a WITHSCORE` Redis 返回 `[0, '1']`；BoltDB 返回整数 `0`（未知尾参被直接忽略）。`ZRANK z a FOO` Redis `ERR syntax error`；BoltDB 返回 `0`。
**建议**: 解析可选的 `WITHSCORE`（仅允许一个，且顺序敏感），返回 `[rank, score]`；其余尾参数报 syntax error。同步 `COMMAND INFO` 的 arity 说明。

### ZS-18 `ZSCAN` 游标类型、分页重复与选项解析缺陷（P1）
**位置**: `internal/server/zset_commands.go:1804`（游标用 `proto.Integer`）；`internal/store/zscan_rand.go:24-66`（书签不跳过边界键）；`internal/server/zset_commands.go:1758-1774`（选项循环）。
- **游标类型**: Redis 返回 bulk string `"0"`（`*2 $1 0 ...`），BoltDB 返回 RESP Integer（`*2 :0 ...`）。现有测试 `handler_resp_shape_test.go:160-175` 断言 Integer，锁定了该偏差。
- **分页重复**: 书签存 `lastKey`，下一次 `iter.Seek(seekKey)` 命中同一 key 且不 `iter.Next()` 跳过，连续分页返回重复成员：实测 `COUNT 2` 得到 `['a','1','b','2'] -> ['b','2','c','3'] -> ['c','3','d','4']`（Redis 应无重复）。顶部 `SCAN` 有跳过逻辑（`internal/store/scan.go:88-91`），ZSCAN/HSCAN/SSCAN 都没有（实测 HSCAN/SSCAN 同样重复，属同源 bug）。
- **选项解析**: `ZSCAN zs 0 FOO` / `ZSCAN zs 0 COUNT -1`：Redis `ERR syntax error`；BoltDB 忽略未知选项并照常返回；`COUNT 0` 在 Redis 报 syntax error，BoltDB 按默认值返回全量。选项循环只识别 MATCH/COUNT 且缺参/未知选项静默跳过。
**建议**: 游标统一 BulkString；书签 seek 后跳过 bookmark key（或存 next key）；严格解析 MATCH/COUNT 参数；修 HSCAN/SSCAN 的同类分页重复。

### ZS-19 分数格式化双轨且 ZPOP/ZSCAN 丢精度（P1）
**位置**:
- `internal/server/zset_commands.go:454,486`（`ZPOPMIN/MAX` `%.10g`）、`1790`（`ZSCAN` `%.10g`）、`BZPOPMAX/MIN` 同
- `internal/server/handler_utils.go:229-244`（`formatScore` 用 `'f', -1`）
实测：
- `ZADD z 0.30000000000000004 a 1e-7 b 1e20 c`：`ZSCORE b` Redis `1e-7`，BoltDB `0.0000001`；`ZSCORE c` Redis `1e+20`，BoltDB `100000000000000000000`。
- `ZSCAN z 0`：BoltDB 输出 `b:1e-07`、`a:0.3`（**精度丢失**，Redis 为 `1e-7`、`0.30000000000000004`）；`ZPOPMIN` 同样用 `%.10g` 输出 `0.3`/`1e-07`。
**建议**: 协议输出统一用 Redis 兼容的 score 格式化（最短可往返 + `inf/-inf` 约定，如 `strconv.FormatFloat(f,'g',-1,64)` 并处理指数/尾零），并复用到 ZSCAN/ZPOP/ZMPOP/BZPOP 等所有 score 输出点。

### ZS-20 `ZINCRBY` 新增成员不唤醒阻塞的 BZPOPMIN/BZPOPMAX（P1）
**位置**: `internal/store/zcard_score.go:166-257`（`ZIncrBy` 末尾无 `notifyBlockingZPop`）。
实测（另一个连接 200ms 后 `ZINCRBY bk 5 m`，主连接 `BZPOPMIN bk 2`）：
- Redis：`elapsed=0.21s` 返回 `['bk','m','5']`；
- BoltDB：`elapsed=2.00s` 超时返回 nil。`ZADD bk 5 m` 能唤醒（0.20s），仅 `ZINCRBY` 漏通知。
其他创建成员的路径（`ZUNIONSTORE`/`ZINTERSTORE`/`ZDIFFSTORE`/`GEOSEARCHSTORE`）已调用 `notifyBlockingZPop`；补 `ZIncrBy` 在 err==nil 且新增成员时通知（需返回是否新增，可复用 `addedNewMember` 语义）。

### ZS-21 聚合权重 NaN 与参数错误文案（P1/P2 边界）
**位置**: `internal/store/zadd_zrem.go:798-822`（`applyAggregateScore`）、`zUnionScoresInTxn:824-858`、`parseZSetNumKeys` 相关错误文案。
- `ZUNIONSTORE d 1 a WEIGHTS 0`（`a` 有 `+inf` 成员）：Redis `ZSCORE d x = '0'`；BoltDB 得 `'nan'`。`score * weight` 产生 NaN 时应按 Redis 约定映射为 0（参考同函数对 `SUM` 的 NaN→0 处理）。
- `ZINTERCARD ... LIMIT -1`：Redis `ERR LIMIT can't be negative`；BoltDB `ERR value is not an integer or out of range`。
- `ZUNIONSTORE zuw 1 zu WEIGHTS 1 2` 等多余参数：错误文案不同（`ERR syntax error, unknown option '2'` vs Redis `ERR syntax error`），低优先级但兼容套件会比对。

### ZS-22 `ZRANGEBYLEX` 族未验证 lex 区间格式（P1）
**位置**: `internal/store/zlex.go:8-35`（`compareLex`/`memberInLexRange` 接受任意 plain 字符串）；`internal/server/zset_commands.go:1595-1745` 未做 `[`/`(`/`-`/`+` 校验。
实测 `ZRANGEBYLEX zl a c`、`ZLEXCOUNT zl a c`、`ZREMRANGEBYLEX zl a c`：Redis 均返回 `ERR min or max not valid string range item` 并拒绝执行；BoltDB 按普通字符串边界返回结果/删除成员。`ZRANGESTORE ... BYLEX` 同理。
**建议**: handler 统一校验 min/max 首字符必须是 `-`、`+`、`(`、`[`（且 `(`/`[` 后有值），store 层不承担协议校验；顺带修正 `ZLEXRANGE`/REV 的方向校验。

---

## P2 — 兼容性细节 / 可维护性

### ZS-23 GEO 键与 zset 命令的类型隔离偏差（P2）
`GEOADD g 13.361389 38.115556 Palermo` 后：`TYPE g` 两边均为 `zset`，但 BoltDB 的 `ZCARD g`、`ZRANGE g 0 -1`、`ZSCORE g Palermo`、`ZADD g 1 x`、`ZRANK g Palermo` 均返回 `WRONGTYPE`（因为内部 `TYPE_` 是 `KeyTypeGeo`），Redis 均正常按 zset 操作。`ZSCAN g` 却能返回 geo 的 zset 索引成员（分数格式还与 GEOHASH 存储不一致）。若按 Redis 兼容目标，GEO 应复用 zset 的 key type/读写路径（或 zset 命令对 `KeyTypeGeo` 放行并统一分值语义）；否则文档应明确列出该偏差。

### ZS-24 错误回复细节与大小写（P2）
- `ZUNION 0`：Redis `ERR wrong number of arguments for 'zunion' command`（小写命令名）；BoltDB 大写 `'ZUNION'`（其他命令也普遍使用大写）。多数字段级测试不敏感，但严格兼容套件可能命中。
- `ZADD z notfloat a` 两边同为 `ERR value is not a valid float`，正常；`ZINCRBY` 溢出到 inf、`ZUNIONSTORE` `+inf/-inf` 等已对齐。

### ZS-25 旧测试锁定错误协议/语义（P2，测试债）
- `internal/server/handler_coverage_test.go:2571-2645` 断言 ZMPOP 扁平结果（`arr.Args[1]=="one"`），与 Redis 嵌套形状相反。
- `internal/server/handler_resp_shape_test.go:160-175` 断言 ZSCAN 游标为 `proto.Integer`，与 Redis bulk string 不符。
- `internal/server/zset_mutation_kill_test.go`、`zset_compat_test.go` 大量用例只断言“返回非 nil/存在”，未跑 Redis 差分；例如 `ZADD` 重复成员、`ZRANGESTORE BYLEX` 分数、TTL 保留都没有守卫。
**建议**: 把本报告中的差分脚本固化为一组桌面回归（或至少补表驱动单元测试）并更新两处错误断言。

### ZS-26 `ZSCAN`/`ZRANDMEMBER` 与 redis-py/node-redis 边界（P2）
- `ZRANDMEMBER zs -3`：允许重复计数正确（响应随机性不可比），`WITHSCORES` 形状在 RESP3 下应复核是否与 Redis 一致（当前 count==0 分支走扁平数组）。
- `ZSCAN` `MATCH` 的 glob 与 Redis 差异未见专门用例；`ZSCAN z 0 COUNT 1 MATCH *` 返回 cursor 非 0 时后续分页需结合 ZS-18 修掉重复。

### ZS-27 写路径/缓存一致性观察（P2）
- `ZRank` 的 rank cache 用 `getZSetRank` 先读后建，`markZSetDirty` 在锁内外切换；并发写 + 首次 `ZRANK` 时存在缓存重建/淘汰竞态窗口（`zset_rank_cache.go:18-149`），race 未在本轮本地复现（需远程 `-race` 压力验证）。
- `ZREM`/`ZREMRANGEBY*`/`ZPOP*` 每次都重置 `meta.Version++` 并重写全部相关 index；批量删除（如 ZPOPMAX count=N）逐成员调用 `zRemMemberInTxn` 会对 `metaKey` 重复读改写 N 次（同一 txn 内可见），大 count 下 CPU/写放大偏高。
- `ZMSCORE` 对每个 0 分成员额外 `ZScore` 读（见 ZS-14）。

---

## 根因聚类与修复优先级建议

| 根因 | 关联缺陷 | 建议修复顺序 |
|---|---|---|
| **键前缀/删除不完整** | ZS-01、ZS-05（重复索引残留）、ZS-21（ZStore 自覆盖） | P0 第一批：修 `zSetDelInTxn` + 统一索引清理单测 |
| **类型/元数据生命周期** | ZS-02、ZS-04、ZS-08、ZS-10、ZS-12、ZS-14、ZS-15 | P0 第二批：入口统一 `checkKeyType`、过期回收、ghost 延迟写、参数校验 |
| **TTL 绑定 meta 键** | ZS-03、ZS-04（并波及 Hash/Set/List/String） | 与存储层 `Expire/PExpire` 设计一起修，避免只修 zset |
| **索引一致性** | ZS-05、ZS-07、ZS-09、ZS-13、ZS-18 | P1：重复 member 合并、CH 判等、-0 编码、书签跳过 |
| **序列化精度/格式** | ZS-06、ZS-19、ZS-16 | P0 先修 RDB/DUMP `%.10g`；其余统一 `formatScore` |
| **协议形状/RESP3** | ZS-16、ZS-17、ZS-18、ZS-14 | 与 RESP Shape Contract 一起修并更新既有测试断言 |
| **不可复用的 Limit 语义** | ZS-11、ZS-12、ZS-22 | P1：抽出统一 limit/lex-bound 校验，服务 ZRANGE＋ZRANGESTORE 全族 |

## 验证附录（可复现步骤）

1. 构建并启动当前 HEAD 与 Redis 8.2.1：

```bash
GOTOOLCHAIN=go1.27.5 go build -o /tmp/boltdb-audit ./cmd/boltDB/
/tmp/boltdb-audit -addr :16388 -dir /tmp/bolt-audit-data -log-level error &
redis-server --port 16379 --dir /tmp/redis-audit --save '' --appendonly no --daemonize yes
```

2. 关键最小复现（redis-cli 对照）：

```bash
# ZS-01
redis-cli -p 16388 ZADD d 1 old >/dev/null; redis-cli -p 16388 ZADD s 9 new >/dev/null
redis-cli -p 16388 ZUNIONSTORE d 1 s
redis-cli -p 16388 ZRANGE d 0 -1 WITHSCORES      # 仍含 old
# ZS-02
redis-cli -p 16388 SET ws v; redis-cli -p 16388 ZINCRBY ws 1 m; redis-cli -p 16388 TYPE ws  # zset
# ZS-05
redis-cli -p 16388 ZADD z 1 a 2 a; redis-cli -p 16388 ZCARD z                     # 2
# ZS-06
redis-cli -p 16388 ZADD zd 0.30000000000000004 a; redis-cli -p 16388 DUMP zd | head
# ZS-13
redis-cli -p 16388 ZADD zn -0 a; redis-cli -p 16388 ZSCORE zn a                    # nan
```

3. 差分脚本暂存在本机 `/tmp/zset_probe.py`、`/tmp/zset_probe3.py`、`/tmp/zset_probe4.py`、`/tmp/zset_clean.py`、`/tmp/zset_expiry.py`、`/tmp/zset_extra2.py`（一次性审计工具，未入库；如需可整理进 `scripts/` 或转成 Go 回归测试）。

## 局限

- 本次差分覆盖的是单进程/单连接语义，不包含集群重定向、多节点 slot、Sentinel 与副本重放的端到端差分（Z* 的 `write_command.go` 重放路径已单独静态审阅，见 ZS-06/ZS-21；网络级复制测试需远程 `-race` 环境）。
- 随机命令（`ZRANDMEMBER`）只校验返回个数/成员集合约束，不逐字节比对随机结果。
- 测试使用 Redis 8.2.1；若项目以 Redis 8.0/7.x 为最低基线，个别错误文案/新命令（`ZRANK ... WITHSCORE` 为 7.2+）需按目标基线取舍。

---

## 修复状态（2026-12-20 更新）

| 编号 | 状态 | 修复要点 / 回归守卫 |
|---|---|---|
| ZS-01 | ✅ 已修 | `zSetDelInTxn` 用完整 `zset:<name>:` 前缀删除；回归 `TestZSetDelPurgesIndexAndData` |
| ZS-02 | ✅ 已修 | `ZIncrBy` 加存活类型校验返回 WRONGTYPE；回归 `TestZIncrByWrongType` + `TestZSetRegression_ZIncrByWrongType` |
| ZS-03 | ✅ 已修 | `setEntryPreserveTTL` 保留 meta/count/length 的 TTL（zset/hash/set/list）；回归 `TestZSetWritesPreserveTTL` |
| ZS-04 | ✅ 已修 | `keyIsAliveInTxn`/`checkLiveKeyType` 统一判定存活（TYPE_+value key）；过期 zset 读写全不可见且写入前 purge；回归 `TestExpiredZSetInvisibleAndNoResurrection` + 与 Redis 8.2.1 逐命令差分 |
| ZS-05 | ✅ 已修 | ZADD 顺序应用重复成员，`CH` 按实际变更计数，全跳不建键；回归 `TestZAddDuplicateMembersAndCH` / `TestZAddAllSkippedCreatesNoKey` |
| ZS-06 | ✅ 已修 | RDB/DUMP 用 `FormatScoreStorage`（最短往返 `'g',-1`）并传播 ParseFloat 错误；回归 `TestDumpRestoreScorePrecision` + `TestRDBEncoder_WriteSortedSetKeyValueKeepsPrecision` |
| ZS-07 | ✅ 已修 | `CH` 同分不计变更（同上测试覆盖） |
| ZS-08 | ✅ 已修 | 全跳过 ZADD 不写 TYPE_/meta（同上测试覆盖） |
| ZS-09 | ✅ 已修 | ZADD 奇数参数报 `ERR syntax error`；回归 `TestZSetRegression_ZAddOddArgs` |
| ZS-10 | ✅ 已修 | ZRANK/ZREVRANK/ZMSCORE/ZSCAN/ZRANDMEMBER/ZCOUNT/ZREMRANGEBY*/ZUNION*/ZINTER*/ZDIFF* 全补类型校验；回归 `TestZSetReadCommandsWrongType` |
| ZS-11 | ✅ 已修 | `ZRangeStore` 单事务原子替换：rank REV/score/lex 语义对齐、BYLEX 保留分数、LIMIT 边界、lex 校验；回归 `TestZSetRegression_ZRangeStoreRevRank/ByLexPreservesScores/LimitZeroEmpty` |
| ZS-12 | ✅ 已修 | `applyZSetScoreOffsetCount`/`applyLexOffsetCount` 对齐负 offset/0 count/负 count 语义；回归 `TestZSetLimitSemantics` |
| ZS-13 | ✅ 已修 | `encodeScoreInto` 将 -0 规范为 +0；回归 `TestZSetNegativeZeroScore` |
| ZS-14 | ✅ 已修 | `ZMScoreEx` 返回逐成员存在标志；缺键返回等长 nil 数组；回归 `TestZSetRegression_ZMSCoreMissingKey` |
| ZS-15 | ✅ 已修 | ZPOPMIN/ZPOPMAX 负数/非整数/多余参数对齐 Redis 报错；回归 `TestZSetRegression_ZPopMinValidation` |
| ZS-16 | ✅ 已修 | ZMPOP/BZMPOP `[key,[[member,score],...]]` 嵌套形状，RESP3 Double；回归 `TestZSetRegression_ZMPopNestedReply`（并更新旧形状断言） |
| ZS-17 | ✅ 已修 | ZRANK/ZREVRANK 支持 WITHSCORE 并拒绝未知尾参；回归 `TestZSetRegression_ZRankWithScore` |
| ZS-18 | ✅ 已修 | ZSCAN 游标 bulk string、严格选项解析、书签跳过自身（同时修 HSCAN/SSCAN 翻页重复）；回归 `TestZSetRegression_ZScanCursorBulkString` |
| ZS-19 | ✅ 已修 | `proto.FormatRedisDouble` 复刻 Redis d2string 规则，全 Z 族统一；回归 `TestFormatRedisDouble` |
| ZS-20 | ✅ 已修 | ZINCRBY 新增成员唤醒 BZPOPMIN/MAX；回归 `TestZIncrByNotifiesBlockingZPop` |
| ZS-21 | ✅ 已修 | `+inf*0` 等 NaN 归一为 0；错误文案对齐 Redis（命令名小写、at least 1 input key 带命令名） |
| ZS-22 | ✅ 已修 | `ValidateLexBound` 统一校验 `-`/`+`/`[`/`(` 边界并接入 ZRANGEBYLEX/ZLEXCOUNT/ZREMRANGEBYLEX/ZRANGESTORE BYLEX |
| ZS-23 | ✅ 已修（方案 A：统一存储） | GEO 键改用 zset 存储（`TYPE_`=`zset`，`geo:*` 前缀退役）；GEOADD 复用 `zAddMembersInTxnOpts`；GEOPOS/GEODIST/GEOSEARCH/GEOHASH 从 zset 索引读取；DEL/RENAME/COPY/DUMP/RESTORE/RDB/TTL 统一 zset 路径；geohash 编码对齐 Redis（WGS84 ±85.05112878 + interleave64、GEOHASH 标准 ±90 重编码、WGS84 解码中心、地球半径 6372797.560856、单位换算 1609.34/0.3048）；GEOSEARCH/GEORADIUS WITHHASH 返回整数分数；回归 `TestGeoUnifiedZSetStorage`、`TestZCommandsOnGeoKey`、`TestGeoCommandsOnPlainZSetKey`、`TestGeoExpiredInvisible`、`TestGeoRenameAndDumpRestore`、`TestGeoZSetCrossCommands`、`TestGeoCopyCommand`、`TestGeoHashMatchesRedisKnownVectors` + Redis 8.2.1 差分全对齐 |
| ZS-24 | ✅ 已修 | Z 族错误文案对齐 Redis（小写命令名） |
| ZS-25 | ✅ 已修 | 更新锁定旧语义的测试断言并新增回归套件 |
| ZS-26 | ✅ 已修 | `matchPattern` 重写为 Redis `stringmatchlen` 语义（字节级、`[]`/`[^]`/range、反斜杠转义、skipLongerMatches 剪枝），SCAN/HSCAN/SSCAN/ZSCAN/KEYS 共用；回归 `TestMatchPatternRedisSemantics`、`TestMatchPatternScanFamilies`、`TestScanCharClassMatch`；ZRANDMEMBER 随机性仍按语义校验 |
| ZS-27 | ✅ 已修 | rank cache 增加 `epoch` + 保留缓存条目（写时置 dirty、释放 map、markZSetDirty 持 `c.mu` 与重建串行化）；`ZPOPMIN/ZPOPMAX/ZMPOP` 改 `zPopBatchInTxn` 单次 meta 读写（TTL 保留、空结果不建 meta）；回归 `TestZRankConcurrentWrites`、`TestZPopBatchSingleMetaUpdate`、`TestZPopBatchExpiredAndWrongType` |
