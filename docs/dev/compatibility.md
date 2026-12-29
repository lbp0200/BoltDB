# BoltDB Redis Compatibility

This document tracks known behavioral deviations between BoltDB and Redis.
**索引约定**：本文按主题 Note 记录语义与声明偏差；最早两条固定偏差保留为样例。
当前真实客户端回归数见底部 Test Coverage；C1–C3、R2 与剩余路线见
`docs/plans/remaining-roadmap.md`，报告索引见 `docs/audits/README.md`。

## Fixed Deviations (now Redis-compatible)

| Command | Issue | Fix | Since |
|---------|-------|-----|-------|
| `RENAME k k` | Destructive: deleted source then failed to copy | Added early return for `key == newKey` (no-op, returns +OK) | `TestBoundary_RENAME_SameKey`, `TestBoundary_RENAME_SameKey_PreservesValue` |
| `SETEX k 0 v` | Accepted TTL=0 and stored value | Added `seconds <= 0` validation → `ERR invalid expire time` | `TestBoundary_SetEX_ZeroTTL`, `TestBoundary_SETEX_TTLEdgeCases` |
| `PSETEX k 0 v` | Accepted TTL=0 and stored value | Added `milliseconds <= 0` validation → `ERR invalid expire time` | `TestBoundary_PSETEX_TTLEdgeCases` |

## Known Deviations (by design)

| Command | BoltDB Behavior | Redis Behavior | Reason |
|---------|----------------|----------------|--------|
| `MIGRATE` | Implemented for BoltDB targets: TTL, multi-key, COPY/REPLACE, AUTH/AUTH2 | Cross-instance key migration | DUMP payload is BoltDB-specific; multi-DB is accepted but data remains single-DB |
| `WAIT` | Bounded poll on replica ACK-ts watermark | Blocks until replicas acknowledge | BoltDB uses its ts-domain replication watermark |
| `LATENCY` | Returns empty | Hardware-level latency tracking | Not applicable |
| `OBJECT` | Partial | Full internal encoding info | Low priority |

> Note (RESP 终审, 2026-12-22): Redis 8.2.1 raw-RESP 双协议终审共 311 个线上场景，报告见 `docs/audits/resp-code-audit-2026-12-22.md`。`LCS IDX` 在 RESP3 为 Map；`HRANDFIELD ... WITHVALUES` 在 RESP3 为 [field,value] 对数组；`ZADD INCR` 在 RESP3 为 Double，未应用为 Null；`ACL GETUSER` 在 RESP3 为 Map 且 flags 为 Set；`COMMAND INFO` flags 为 SimpleString（RESP3 Set），未知命令为 nil bulk/Null；`LOLWUT` 在 RESP3 为 verbatim string。`MEMORY STATS` 补齐标准字段和 db.0 嵌套 Map/Array，计数为 Integer、浮点字段在 RESP3 为 Double（指标值仍以 0 占位）。`CLIENT TRACKINGINFO` 返回真实 tracking flags/redirect/prefixes，REDIRECT 校验目标客户端，CACHING YES/NO 分别限 OPTIN/OPTOUT。`XCLAIM`/`XAUTOCLAIM` 调用即创建消费者，成功认领才刷新 active-time。已声明差异：COMMAND 扩展 key-spec/参数文档仍简化；Redis 内置 vectorset 模块不做；SLOWLOG 条目数由耗时阈值决定（threshold=0 受控形态差分为 0）。

> Note (hash, 2026-12-20): hash 键使用长度定界键空间（`HASH|<len(key)>|<key>|f|<field>`，字段名/键名可含冒号等任意字节）；2026-12-20 起不做旧格式（`HASH:<key>:<field>`）历史数据迁移。`HINCRBYFLOAT` 以 64 位尾数（x87 long double 等价）算术与 `%.17Lf`+去尾零格式化，与 Redis 逐位一致（含 `0.1+0.2=0.3`、`1e308+1e308` 的长定点串）。字段级 TTL（`HEXPIRE` 家族）为秒级粒度：`HPEXPIRE`/`HPEXPIREAT` 毫秒值向上取整到秒，`HPTTL`/`HPEXPIRETIME` 返回按秒换算的毫秒。`HGETALL`/`HKEYS` 返回字段名字典序（Redis 顺序未定义）。`HRANDMEMBER`（非 Redis 命令）已移除。`DUMP` 载荷为自有简化 RDB 格式（值不压缩、`DUMP`→`RESTORE` 自回环），不与真实 Redis 互操作。

> Note (list, 2026-12-20): list 键使用长度定界键空间（`LIST|<len(key)>|<key>|length|start|end|<uuid>[|next|prev]`，键名可含冒号等任意字节）；不做旧扁平格式（`LIST:<key>:...`）历史数据迁移（启动时回收旧前缀）。列表不带压缩（节点值原样落盘），因此 `DUMP` 载荷比 Redis 的 LZF 压缩载荷长；`DUMP`/`RESTORE` 自回环可用，但不与真实 Redis 互操作。空列表不存在：弹空/`LTRIM`/`LREM`/`LMPOP` 清空即删键（`EXISTS`/`TYPE`/`KEYS`/`SCAN`/`RDB` 均不出现），`LPUSHX`/`RPUSHX` 不会复活它。以下语义对齐 Redis 8.2.1 实测：`LPOP`/`RPOP` 支持 `count`（存在的 list 且 `count=0` → 空数组，缺失键 → nil array/RESP3 Null，超量给全部，单元素仍回数组）；`LPOS` 负 `RANK` 从尾按匹配计数、`MAXLEN` 按扫描方向生效、指定 `COUNT` 回整数数组（`COUNT 0` 为全量）、未指定 `COUNT` 回单个整数；`LMPOP`/`BLMPOP` 阻塞唤醒按 `COUNT` 弹出；`LINSERT` 维护环形不变量（头前/尾后插入）；空串 `""` 是合法元素（`LPOP`/`LINDEX` 回空 bulk 而非 nil，阻塞弹出不丢弃）。过期/死键的容器写路径统一判活（过期的 string/hash/list/set 键上新建容器不再 `WRONGTYPE` 拒写，而是清扫残留后重建）；`SET`/`SETEX`/`PSETEX` 无条件覆盖任何类型键（旧数据清扫）。写路径对非 list 键的 `LINSERT`/`RPOPLPUSH`/`LMOVE` 回 `WRONGTYPE`；`LSET` 缺失键回 `ERR no such key`、越界回 `ERR index out of range`。

> Note (string, 2026-12-20): 压缩魔数逃逸——未压缩原始值若以 `SNAP`/`LZ4\x01`/`ZSTD` 开头，落盘前加 `0x00` 前缀，读路径先剥逃逸再按魔数解压（ST-01），因此任意字节串都安全。字符串原地修改（`APPEND`/`SETRANGE`/`SETBIT`/`INCR*`/`INCRBYFLOAT`/`BITFIELD`）保留键级 TTL；`SET NX/XX/GET/KEEPTTL`、`EX/PX/EXAT/PXAT`、`GETEX`/`GETDEL` 语义对齐 Redis 8.2.1（`SET` 类覆盖异类型键前清扫旧容器数据）。`INCR*` 解析复刻 `string2ll`（拒绝 `+1`/`007`/`-0`/空格），`INCRBYFLOAT` 使用 long double 等价（64 位尾数）算术与定点格式化。`BITFIELD` 采用 MSB-first 位序、恒返回整数数组（`OVERFLOW FAIL` 溢出元素为 nil）、拒绝负 offset；`BITPOS` 支持无 end 的 bit=0 → `len*8`；`BITOP` 全空源删除目标键。`LCS` 缺失键视为空串，`IDX` 在 RESP2 回复 `["matches", [...], "len", n]`、RESP3 为 Map（整数，尾→头顺序）。`MGET` 逐键返回（异类型/缺失为 nil，空串非 nil）。`DUMP` 字符串载荷为逻辑明文（不压缩），`RESTORE` 的 ttl=0 视为无过期（忽略 payload 内嵌过期）。TTL 存储为秒级粒度：`SET`（`EX/PX/EXAT/PXAT`）、`SETEX`/`PSETEX`、`GETEX` 的过期点统一向上取整到整秒边界（不早于请求：1s TTL 实际存活 1~2s、`PX 1500` 存活 1.5~2.5s；`PTTL` 按秒粒度返回）；`EX`/`PX`/`EXAT` 秒→毫秒溢出判 `invalid expire time in '<cmd>' command`。`setValueWithCompression`/`DUMP`/RDB 已统一按逃逸编码读写。

> Note (set, 2026-12-21): set 键使用长度定界键空间（`SET|<len(key)>|<key>|m|<member>` / `|c`，键名与成员名可含冒号等任意字节）；不做旧扁平格式（`SET:<key>:member:<m>`）历史数据迁移（启动清理回收无 `TYPE_` 的孤儿数据）。空集合不存在：`SREM`/`SPOP`/`SPOP key count`/`SMOVE` 弹空即删键（`EXISTS`/`TYPE`/`KEYS`/`SCAN`/`RDB` 均不出现）；`SINTERSTORE`/`SUNIONSTORE`/`SDIFFSTORE` 结果为空时删除 dest，覆盖任意类型 dest（清扫旧容器数据 + zset rank cache 失效）并**清除 dest 旧 TTL**（Redis STORE 语义）。以下语义对齐 Redis 8.2.1 实测：全部 set 命令对异类型键回 `WRONGTYPE`（`SPOP`/`SRANDMEMBER`/`SMOVE`/`SINTER*`/`SUNION*`/`SDIFF*`/`SMISMEMBER`/`SINTERCARD` 含过期死键判活）；`SMOVE` 同键只判成员是否存在（在 → 1 不变；不在 → 0）、源不存在先回 0（不检查目标类型）、目标 TTL 保留；`SPOP key count` 非整数/负数 → `ERR value is out of range, must be positive`，超基数删键；`SRANDMEMBER key count` 正 count 不重复（超基数回全部成员）、负 count 可重复（绝对值上限 1,000,000，超出回 `ERR value is out of range`，防 OOM 的已声明偏差）；空串 `""` 是合法成员（`SPOP`/`SRANDMEMBER` 回空 bulk 而非 nil）。RESP3 下 `SMEMBERS`/`SINTER`/`SUNION`/`SDIFF`/`SPOP key count` 返回 Set（`~`，空集 `~0`），`SRANDMEMBER key count` 仍为 Array；`SINTERCARD` 校验 `numkeys`/`LIMIT`（`numkeys should be greater than 0` / `Number of keys can't be greater than number of args` / `LIMIT can't be negative`）；`SSCAN` 非法游标 → `ERR invalid cursor`、`COUNT<=0`/未知选项/缺值 → `ERR syntax error`；`SCAN` 支持 `TYPE` 过滤（大小写不敏感）；`RANDOMKEY` 不返回过期键；`RESTORE` 已存在键（无 `REPLACE`）回 `BUSYKEY Target key name already exists.`，set 载荷单事务原子恢复。`OBJECT ENCODING` 对 set 统一返回 `hashtable`（Redis 小集合为 `listpack`，已声明偏差）；`DUMP` 载荷为 `REDIS0009` 明文格式（自回环可用，不与真实 Redis 互操作）。
> Note: `GEO*` keys are stored as ordinary sorted sets (`TYPE` = `zset`, score = 52-bit WGS84/Web-Mercator geohash, matching Redis), so `Z*` commands operate on GEO keys and vice versa. `GEOHASH`/`GEOPOS`/`GEODIST`/`GEOSEARCH` use the same coordinate ranges, earth radius (`6372797.560856 m`) and unit factors (`1609.34 m/mi`, `0.3048 m/ft`) as Redis.

> Note (stream, 2026-12-21): STREAM 家族 19 命令对齐 Redis 8.2.1 实测：条目数据键为 16 字节大端 (ts, seq) 二进制尾缀（字典序==数值序）；条目字段按插入序存储且**保留重复字段**（`XADD k * f 1 f 2` 存两条）。`XADD` 显式 ID 必须严格大于 last 且大于 0-0；部分 ID（`101` → `101-0`）与自动序列（`<ts>-*` 接续 last seq+1）规范化输出；`MINID` 是修剪选项（非新 ID 约束）；`MAXLEN 0` 全删（连新条目一并）；时钟回退时自动 ID 沿用 last+1 保单调。`XRANGE/XREVRANGE` 支持 exclusive 前缀 `(`，部分终点 ID 补全为 `<ts>-MaxSeq`，存在的流且 `COUNT 0` 回 nil array（RESP3 Null），缺失流回空数组，负 COUNT 报错；`XREVRANGE COUNT` 取区间最高端。`XREAD/XREADGROUP` 的 `STREAMS` 段为「先所有 key 后所有 ID」两块语法；仅包含有匹配条目的流；RESP2 空结果回空数组；`$` 在首次求值时固化（阻塞唤醒后不漂移）。`XREADGROUP` 支持具体 ID 的 PEL 读（返回该 consumer 名下 pending、不新建 PEL、不推进 last-delivered）。`XGROUP CREATE` 要求 key 存在（仅 `MKSTREAM` 自动建空流）、重复报 `BUSYGROUP`、`$` 解析为当前 last；`DESTROY` 返回真实删除与否；缺组的 `SETID/DELCONSUMER/CREATECONSUMER` 与 `XINFO CONSUMERS` 报 NOGROUP 变体文案。`XAUTOCLAIM` 回复三元素 `[next-id, entries, deleted-ids]`，PEL 有序扫描，start 包含（>=），游标为下一未处理候选（耗尽 `0-0`），XDEL 残留 PEL 条目清理并入 deleted 清单，无 FORCE 选项。`XPENDING` PEL 数值序输出、summary 的 [consumer,count] count 为 bulk、min/max 空为 nil、consumers 空为 nil array（RESP3 Null）、extended ID 数值比较、COUNT 0 回空。`XCLAIM` 的 min-idle-time 无效报专用文案、FORCE 只对流内存在条目生效、WRONGTYPE 优先于 NOGROUP。`XINFO STREAM` 数值字段 Integer、`entries-added` 为累计值、缺 key 报 `ERR no such key`；`XINFO GROUPS` 含 `entries-read`/`lag`（SETID 显式 ID 后 lag=nil）；`XINFO CONSUMERS` 含 `pending`/`idle`/`inactive`。`XACK` 部分 ID 规范化匹配。已声明偏差：`MAXLEN ~/MINID ~` 按精确删除（无 radix 节点近似）、`radix-tree-keys/nodes` 为近似常数。


> Note (hll, 2026-12-21): HyperLogLog 全量重写为 Redis 兼容实现——HLL 即 string（值为 `HYLL` 密集编码 blob，KeyTypeString），GET/STRLEN/SET/APPEND/SETRANGE/COPY/RENAME/DUMP/RESTORE 均经字符串路径正确工作。哈希用 MurmurHash64A（seed 0xadc83b19），估计用 Redis 的 Otmar Ertl 最大似然估计（hll-t，含 sigma/tau），**PFCOUNT 与 Redis 8.2.1 逐值一致**（实测 n=1..100000 及 PFMERGE/多键合并）。类型与合法性校验：非字符串类型（list/set/hash/zset）→ 通用 WRONGTYPE；普通字符串/空串/错误魔数 → `WRONGTYPE Key is not a valid HyperLogLog string value.`；HYLL 密集头但长度损坏（APPEND 等）→ `INVALIDOBJ Corrupted HLL object detected`。PFADD 空元素：新键创建空 HLL 回 1、已存在回 0；PFADD/PFMERGE 保留既有 TTL（Redis 原地合并语义）。PFMERGE 仅 dest 合法、缺源仍建 dest、覆盖普通字符串 dest 报错、自合并正确。修复了旧实现 PFMERGE 的 index-out-of-range panic（独立 hyperloglog 类型 + 空寄存器切片越界）。已声明偏差：恒用密集编码（Redis 小基数用稀疏，GET/STRLEN 字节长度不同，估计值不受影响）、PFINFO 为项目自有扩展（Redis 无此命令）、稀疏编码读取不支持。

> Note (json, 2026-12-22): JSON 12 命令以 RedisJSON 2.8.9（Redis Stack 7.4.0-v8）为基线，204 场景/446 命令双协议 0 非声明差异。路径引擎区分 legacy path 与 `$` JSONPath，支持根/字段/数组下标/负下标/直接子级通配符；SET NX/XX 空转返回 Null，多路径 GET 返回 JSON 对象，TYPE/ARRAPPEND/ARRLEN/OBJKEYS/NUM* 在 JSONPath 下返回匹配数组，RESP3 TYPE 使用外层数组、NUM 使用 Int/Double。数组 DEL 真正压缩下标；数值以 `json.Number` 保存，大整数按 64 位尾数、浮点按 double 算术。已声明边界：不宣称递归下降/过滤表达式/slice/union/任意引号字段名；`JSON.DEBUG MEMORY` 为自有序列化长度估算；对象键顺序不作为契约；DUMP/RDB 为项目自有格式。审核报告：`docs/audits/json-code-audit-2026-12-22.md`。

> Note (timeseries, 2026-12-22): TimeSeries 16 命令以 RedisTimeSeries 1.12.6 为基线，174 场景/454 命令双协议 0 非声明差异。默认重复策略 BLOCK，支持 FIRST/LAST/MIN/MAX/SUM；`ON_DUPLICATE` 仅当前调用生效，`DUPLICATE_POLICY` 才持久化。LABELS 保留声明顺序，QUERYINDEX 真实过滤（RESP3 Set）；GET/RANGE 返回嵌套样本点，支持 COUNT/FILTER_BY_TS/FILTER_BY_VALUE/AGGREGATION；MGET/MRANGE 支持标签选择，RESP3 使用 Map 与 aggregators 元数据。INCRBY 以最新值为基数、省略时间戳取当前时间；compaction 仅输出已闭合桶，INFO 包含 labels/rules/sourceKey。扩展 RDB 类型 16 同时保存样本与 labels/retention/policy/rules，旧类型 8 可读。已声明边界：`TS.LEN` 为项目扩展；memoryUsage/chunk 为估算；标签过滤不宣称完整 `!=`/key glob；不伪造 LATEST/GROUPBY/ALIGN 等未实现选项。审核报告：`docs/audits/timeseries-code-audit-2026-12-22.md`。

> Note (cluster, 2026-12-22): Cluster 命令面（约 28 子命令）对齐单节点 Redis Cluster 8.2.1（差分探针 53 用例，47→4）。**响应类型修正**：状态子命令（SETSLOT/ADDSLOTS/MEET/FORGET/REPLICATE/SAVECONFIG/RESET 等）由 BulkString 改为 SimpleString（+OK/+BUMPED）；`GETKEYSINSLOT`/`SLAVES` 由拼接文本改为数组；`LINKS` 改嵌套数组；NODES/INFO/MYID 文本保持 BulkString。**KEYSLOT 空 hashtag 修复**：`foo{}{bar}` 哈希全键（旧误哈希空串=0），与 Redis CRC16 一致。arity 统一为小写 `cluster|sub` 形式与精确参数个数（FLUSHSLOTS/SAVECONFIG/MYID/LINKS/BUMPEPOCH 等不再忽略多余参数——此前 `FLUSHSLOTS x` 会误清空全部槽），RESET 仅接受 HARD/SOFT，未知子命令带 `Try CLUSTER HELP.`。slot 解析/越界、MEET 端口、FORGET/REPLICATE/SLAVES/COUNT-FAILURE-REPORTS 未知节点等错误文案对齐（FORGET/COUNT-FAILURE-REPORTS 新增节点存在性校验）。已声明偏差：ADDSLOTS/ADDSLOTSRANGE 对已分配槽幂等返回 OK（Redis 报 already busy，源于单节点引导模型）；`CLUSTER EPOCH` 为项目自有扩展；SLOTS/SHARDS 输出随拓扑。

> Note (replication, 2026-12-22): 复制协议命令面对齐 Redis 8.2.1（raw-RESP 差分 80 用例，归一化动态 replid/offset 后仅剩探针有意跳过的 REPLICAOF port 0，该项由独立 wire 测试覆盖）。`ROLE` master 改完整三元素（Integer offset + 副本数组），slave 五元素使用真实 link-state 与 Integer offset；`REPLICAOF/SLAVEOF` 精确 arity、独立小写文案、严格端口校验且非法输入不再污染拓扑；`WAIT` 负超时报错；`REPLCONF` 对齐无参 OK、严格语法、CAPA 重复对与 ACK/GETACK 无响应语义（独立 NoReplySignal，不吞 pipeline 下一条）；`FAILOVER` 补 TIMEOUT、ABORT 独占语法及副本前置条件；`SYNC` 支持旧式全量同步并直接发送 RDB bulk（不写 +FULLRESYNC）。本族整数入口统一 string2ll 严格解析（拒 +1/01/-0）。已声明偏差：PSYNC FULLRESYNC 第四 token 为 BoltDB ts 扩展，真实主从连接保留 ACK <offset> <ts> 双轨；ROLE 副本端口取 TCP 对端端口；FAILOVER TO 简化为 REPLICAOF，FORCE/TIMEOUT 仅解析；不支持级联副本 PSYNC/SYNC。

> Note (admin, 2026-12-21): 管理/可观测族（约 40 命令）对齐 Redis 8.2.1（差分探针 314 用例 × RESP2/RESP3，各收敛到 9 处声明偏差）。统一 arity 文案为小写命令名与 `container|sub` 形式、未知子命令统一为 `ERR unknown subcommand 'x'. Try <CMD> HELP.`。`CLIENT`：`NO-EVICT`（原误为 NOEVICT）、`SETNAME` 去 128 上限但拒空格/换行/控制字符、`PAUSE` 区分负数/非法整数并支持 WRITE|ALL、`CACHING` 仅 OPTIN/OPTOUT 可用、`UNBLOCK` 无匹配回 0、`KILL` 无匹配报 No such client（新增 `KILL ID`）、`GETREDIR` 未开启 TRACKING 回 -1。`CONFIG GET` 用 glob（stringmatchlen）支持多 pattern 与空结果；`CONFIG SET` 校验内存值/整数/未知参数文案；新增 `RESETSTAT`/`HELP`，`REWRITE` 报无配置文件。`COMMAND INFO` 无参回全部命令、`DOCS` RESP3 为 Map、`COUNT`/`GETKEYS` arity 统一。`ACL` 新增 `GENPASS`/`LOG`/`GETUSER`/`CAT`/`DRYRUN`（SETUSER/DELUSER 为 no-op，SAVE/LOAD 报无 aclfile）。`DBSIZE`/`TIME`/`SELECT`/`MOVE`/`WAIT`/`WAITAOF`/`ECHO`/`LOLWUT`/`MODULE`/`MONITOR` arity 与参数校验补齐；`SLOWLOG GET` 负值文案、`MEMORY`/`LATENCY` DOCTOR 改文本报告。**文本报告类（INFO/CLIENT INFO/CLIENT LIST/MEMORY DOCTOR/LATENCY DOCTOR/MALLOC-STATS）RESP2 为 bulk string、RESP3 为 verbatim string（=txt）**。`BGREWRITEAOF` 与实测 Redis 一致返回 `Background append only file rewriting started`（原误报 disabled）。已声明偏差：DEBUG 参考默认禁用而 BoltDB 运维需要保持启用；FAILOVER 属复制族另行审核；ACL 审计时的单隐式 default 用户模型已于 2026-12-22 升级，见下方 ACL Note。

> Note (ACL, 2026-12-22): 完整 ACL 首期实现：多用户/口令 SHA-256/`nopass`/`on/off`、
> `+/- cmd|sub`/类别/首参、selectors、key `~`/`%R~`/`%W~`/`%RW~`、channel `&`、
> `ACL SETUSER/DELUSER/GETUSER/LIST/USERS/WHOAMI/CAT/GENPASS/DRYRUN/LOG/SAVE/LOAD/HELP`、
> `AUTH`/`HELLO AUTH/SETNAME`/`RESET`、`[acl] users/file`、`CONFIG REWRITE`（inline
> `[acl].users` 回写、保留注释；aclfile 模式不写用户）、统一鉴权（含 RESP2 受限 PubSub、
> 事务队列/EXEC 规则变化、PSYNC/SYNC 门禁）、`MONITOR`/`SLOWLOG` 敏感参数脱敏、
> `CLIENT INFO/LIST user=` 与 `CLIENT KILL USER`、启动配置 `masteruser/masterauth` 握手 AUTH。
> 已声明差异/暂缓：`ACL LOG` 无 Lua/module context；channel 规则变更逐订阅复核——仅
> 断开存在不再被允许订阅的连接（Redis 8.2.1 实测即断开整连接、不做部分退订）。运行时
> `CONFIG SET/GET masteruser/masterauth` 已支持（ReplicationManager 权威源，握手 AUTH
> 即时生效，MONITOR/SLOWLOG 对 CONFIG SET 口令脱敏）。**全量 CONFIG REWRITE（2026-12-23）**：
> 回写当前生效配置——`slowlog-log-slower-than`/`slowlog-max-len`/`maxmemory`/`maxmemory-policy`/
> `save`/`appendonly` 写 `[server]`，`masteruser`/`masterauth` 与运行态 `REPLICAOF` 写 `[replication]`，
> 启动加载并应用（重启恢复生效值）；保留注释/其它配置；`backlog-size` 为退役 no-op 无 TOML
> 字段不回写（已声明）。**COMMAND GETKEYS 元数据差分收口（2026-12-23）**：改用 ACL 唯一命令
> 目录 key 提取（修复 ZINTERSTORE/ZUNIONSTORE 源键、GEORADIUS STORE/STOREDIST、SORT STORE、
> XREAD/XREADGROUP STREAMS、LMPOP/ZMPOP、OBJECT/MEMORY 子命令 key）；SORT BY/GET 派生键不
> ACL 检查与 Redis 一致（Redis 自身限制）；JSON/TS 内置、ACL CAT 多 json/timeseries 类为声明
> 差异（Redis 需模块）；详见 `docs/audits/acl-metadata-differential-2026-12-23.md`。**复制 ACL 全矩阵**：
> 专用 replica 用户（+ping+replconf+psync+sync）/错误口令/off/缺权限/运行时 CONFIG SET/口令轮换
> 7 场景集成守卫（`cmd/integration/acl_replication_test.go`）。**资源上限（DoS 硬化，2026-12-23）**：
> 用户总数 ≤1024、用户名 ≤256 字节、单次 SETUSER 规则 ≤16384、单用户 selector ≤256、
> 单规则集 key/channel 模式各 ≤4096、单模式 ≤512 字节、口令哈希 ≤64、命令规则展示条目 ≤8192、
> aclfile ≤10 MiB；超限返回明确错误（`Too many ...`/`Pattern too long`/`Username too long`/
> `maximum number of ACL users (1024) reached`/`acl file too large`），跨调用累计同样受限。
> **序列化往返**：`ACL LIST/SAVE/CONFIG REWRITE` 对含空格/制表/换行/引号/反斜杠/括号的
> key/channel/命令 token 用双引号包裹并转义 `\` 与 `"`，selector 内部按引号感知拆分，
> 保证 canonical `user ...` 行可被 ACL parser 无损重解析（fuzz 守卫）。ACL 门禁快路径按
> (principal, ACL generation) 缓存，默认用户 14ns/0 alloc（见 acl-design §10）。

> Note (pubsub, 2026-12-21): Pub/Sub 9 命令对齐 Redis 8.2.1。**订阅计数用两个独立计数器**：普通订阅（SUBSCRIBE/PSUBSCRIBE/UNSUBSCRIBE/PUNSUBSCRIBE）确认帧第三字段 = 频道数+模式数，分片订阅（SSUBSCRIBE/SUNSUBSCRIBE）= 分片频道数；每个显式参数（含重复/不存在的频道）都回一帧确认。无参数退订且该族无订阅时 channel 为 nil bulk（RESP2 `$-1`/RESP3 `_`）。**协议差异**：RESP3 订阅后不受命令限制（普通命令照常执行 + push 投递），仅 RESP2 进入受限模式（仅 (P|S)SUBSCRIBE/(P|S)UNSUBSCRIBE/PING/QUIT/RESET，PING 回数组 [pong,arg]）。退订到 0 后 RESP2 恢复普通命令处理；subscriber 保留在连接上（单 reader），RESET 清空订阅但不关连接。PUBSUB NUMSUB/SHARDNUMSUB 计数为 Integer，NUMSUB 无参数回空数组，CHANNELS 空 pattern 不匹配任何频道；PUBSUB 各子命令 arity/未知子命令文案对齐（`Try PUBSUB HELP.`）。普通 PING：`PING`→`+PONG`、`PING msg`→`$msg`、多参数报错。CLIENT LIST flags=P 与 pubsub 客户端计数按活跃订阅总数判定。已声明偏差：多模式命中同一频道的 pmessage 投递顺序（Go map 序，协议未约定）。

> Note (transaction, 2026-12-21): 事务 5 命令对齐 Redis 8.2.1 实测。**EXEC 不再使用手写 mini-dispatcher**，队列内每条命令经正常 `dispatchCommand*` 全量路径执行——事务内支持所有命令（XADD/ZRANGE/GETDEL/SORT/COPY/FLUSHDB/SELECT/SUBSCRIBE 等），且复用各命令完整的选项语义与 RESP3 形态。入队期校验：未知命令（`ERR unknown command 'X', with args beginning with: 'a' 'b' `）与 arity 错误（`ERR wrong number of arguments for '<cmd>' command`，小写）立即报错并置 txError，`EXEC` 回 `EXECABORT Transaction discarded because of previous errors.`（事务整体丢弃、一条不执行）；`EXEC x` 回 `EXECABORT ... wrong number of arguments for 'exec' command`。`WATCH` 在 MULTI 内一律报 `ERR WATCH inside MULTI is not allowed`；`UNWATCH`/`PING`/`SELECT` 等正常入队（仅 MULTI/EXEC/DISCARD/WATCH/RESET/QUIT 立即执行）。EXEC（成功或 abort）与 DISCARD 后清空连接 WATCH/dirty 集合（修复乐观锁永久失效）。阻塞命令（BLPOP/BRPOP/BLMOVE/BLMPOP/BZPOP*/BZMPOP/BRPOPLPUSH/XREAD BLOCK/XREADGROUP BLOCK）在 EXEC 内非阻塞——经 `blockCtx()` 传入已取消 ctx，仅做立即尝试、同事务前置写入可见。DEL/UNLINK 仅对真正删除的键标脏（no-op 不使其他连接 WATCH abort）。EXEC 内逐命令经 `propagateCommandResult` 传播（与单命令 processRequest 完全一致的规范化）。已声明偏差：MULTI 内容器命令未知子命令（如 `OBJECT FOO`）不做入队期即时校验（无统一子命令注册表），仍在 EXEC 结果数组内报错。跨族顺带修复：XREAD/XREADGROUP 无数据（key 不存在/无新条目/BLOCK 超时）回 nil 数组（RESP2 `*-1`/RESP3 `_`），修正 ST-17/ST-27 误置的空数组。

> Note (key, 2026-12-21): 通用键命令 25 个对齐 Redis 8.2.1 实测：EXPIRE/PEXPIRE/EXPIREAT/PEXPIREAT 四命令统一支持 NX/XX/GT/LT 条件（选项冲突/未知选项在键查找前报错，文案 `ERR NX and XX, GT or LT options at the same time are not compatible` / `ERR Unsupported option FOO`；GT 对无 TTL 键恒拒绝、LT 恒接受；条件通过且目标时刻已过 → 删键回 1）；秒×1000/相对毫秒溢出报 `ERR invalid expire time in '<cmd>' command`。RENAME 同键仅在键存在时 no-op（不存在 → `ERR no such key`），过期源报错、过期目标不阻塞覆盖，RENAMENX 单帧传播。COPY 同键先于存在性检查报 `ERR source and destination objects are the same`；`DB n` 按 0..15 校验（单库下 1..15 等同默认库，越界 `ERR DB index is out of range`）。SWAPDB 参数校验（invalid first/second DB index、out of range），0..15 no-op OK。RESTORE 完整参数体系（TTL/REPLACE/ABSTTL/IDLETIME/FREQ 及取值范围校验），payload 经 CRC64 校验（损坏 → `ERR DUMP payload version or checksum are wrong`），ABSTTL 过去时刻恢复后键立即过期。OBJECT 子命令 arity 用 `object|<sub>` 命名、未知子命令 `unknown subcommand ... Try OBJECT HELP.`、FREQ 存在键回 LFU 文案、HELP 为 15 行 SimpleString 数组。SORT 对齐 Redis：仅 list/set/zset（string/hash/stream → WRONGTYPE）；zset 按成员值排序（非 score）；数值转换失败报 `ERR One or more scores can't be converted into double`（即使元素在 LIMIT 窗口外）；BY 模式无 `*` → dontsort（保持源序，DESC 仅反转）；BY+ALPHA 为字符串权重比较；LIMIT 在排序后应用（offset<0→0，count<0→不限）；平手按元素字典序、DESC 整体反转；GET 支持 `#` 与 `hash->field`，缺失回 nil bulk（RESP3 Null），STORE 存空串；多 GET 按元素交错输出；STORE 无条件先删目标。全部 arity 文案小写命令名、多余参数报 arity。已声明偏差：OBJECT ENCODING 编码名（raw/quicklist/hashtable/skiplist vs Redis embstr/int/listpack）、TTL 秒级精度、IDLETIME 恒 0、RESTORE IDLETIME/FREQ 接受并忽略、单库下 SWAPDB/COPY DB 为 no-op。

> Note (geo, 2026-12-21): GEO 搜索语义对齐 Redis 8.2.1 实测：`GEORADIUS`/`GEORADIUSBYMEMBER`/`GEOSEARCH`/`GEOSEARCHSTORE` 的 `ASC`/`DESC` 按距离排序；`COUNT n`（无 `ANY`）返回/存储最近 n 个（先按距离升序再裁剪），`ANY` 保持扫描序仅裁剪。`GEORADIUS ... STORE dst`/`GEOSEARCHSTORE` 为覆盖语义：无条件覆盖任意类型 dest（清扫旧容器数据 + zset rank cache 失效）、空结果整键删除 dest、`dst==src` 时以结果集覆盖。`GEODIST` 缺失键/成员返回 nil（RESP3 Null）而非错误。`GEOPOS` 缺失成员 RESP2 回 nil array 元素（RESP3 Null）；RESP3 下 `GEOPOS`/`WITHCOORD` 坐标为 Double 类型。`GEOADD` 尾随参数非 3 倍数报 `ERR syntax error`；`NX`+`XX` 同报 syntax error；坐标解析失败报 `value is not a valid float`、越界报 `invalid longitude,latitude pair <lon>,<lat>`（`%.6f` 格式）。`BYBOX` 负宽高报 `height or width cannot be negative`（`BYRADIUS` 负半径仍报 `radius cannot be negative`）。`GEOSEARCH`/`GEOSEARCHSTORE` 最小参数形态（无 BY 子句）报 arity；`GEOHASH key`/`GEOPOS key`（无成员）回空数组。距离/`STOREDIST` 分数为 float64 算术（Redis 用 x87 long double），与 Redis 有 ~1e-13 相对量级的尾数差异（`GEODIST` 的 `%.4f` 回复不受影响）。


> Note (sanitize-payload, 2026-12-24): `sanitize-payload` 与 Lua/module 无关，是 `RESTORE` 的 RDB payload
> 深度完整性校验（对齐 Redis `USER_FLAG_SANITIZE_PAYLOAD` / `rdbLoadObject` 的 deep integrity validation）：
> `CONFIG SET/GET sanitize-dump-payload` 三值 `no`/`yes`/`clients`（`CONFIG REWRITE` 回写 `[server]`、启动
> 加载恢复）、ACL `skip-sanitize-payload` 用户在 `clients` 模式跳过、`INFO` Stats 段
> `dump_payload_sanitizations` 计数。`RESTORE` 深度校验在分配/迭代前校验集合声明长度不超过剩余可读字节数，
> 预分配容量始终钳制（防恶意 length 触发 OOM），尾随垃圾字节在基本校验即拒绝（对齐 Redis 实测）。
> **已声明偏差**：BoltDB 默认 `sanitize-dump-payload = yes`（Redis 默认 `no`）——默认开启深度校验作为健壮性
> 基线（安全增强）。`clients` 模式下来自 master 的复制重放 `RESTORE` 跳过校验（对齐 Redis `CLIENT_MASTER`）。

> Note (vectorset, 2026-12-24): Vector Set 12 命令（VADD/VREM/VSIM/VDIM/VCARD/VEMB/VLINKS/
> VINFO/VSETATTR/VGETATTR/VRANDMEMBER/VISMEMBER）以 Redis 8.2.1 `modules/vector-sets` 为基线，
> 阶段 1 为 **O(N) 精确检索原型**（无 HNSW，**不宣称生产级向量检索**）。量化真实生效
> （默认 Q8=int8、BIN=符号、NOQUANT=FP32），`VEMB` 返回量化近似值；`VALUES <dim>` 必须带维度前缀、
> `FP32` 为二进制、`ELE` 为元素名；`VSIM` 余弦相似度映射 [0,1]（同向=1/正交=0.5），查询向量同样
> 量化（相同向量 score=1）。属性 JSON + `FILTER '.field == v'` 等表达式子集。RDB 类型 17 自回环，
> 复制经 live-push + FULLRESYNC。**已声明偏差**：无 HNSW（VSIM 全量扫描）、VLINKS/VINFO 图字段为占位、
> 量化/距离分数浮点精度级差异（排序一致）、同分元素 tie-break 按字典序、VEMB RAW 为简化格式、
> EF/M/FILTER-EF/CAS 接受但无索引效果（TRUTH 语义天然成立）。审核报告：
> `docs/audits/vector-set-prototype-2026-12-24.md`。

> Note (lua, 2026-12-24): Lua 脚本阶段 1（EVAL/EVALSHA/EVAL_RO/EVALSHA_RO + SCRIPT LOAD/EXISTS/FLUSH）
> 基于 gopher-lua（纯 Go，Lua 5.1）。`redis.call`/`redis.pcall` 走真实写路径（**effects replication**：
> 写命令效果复制到 replica），脚本经全局互斥锁**原子执行**（对齐 Redis 单线程），EVAL 的 KEYS 做
> Cluster 同槽校验。类型转换对齐 Redis 实测：status reply→`{ok=...}` 表、error→`{err=...}` 表、
> nil bulk/Null→`false`、Array→table、`return true`→Integer 1、`return false/nil`→RESP2 nil bulk
> / RESP3 Null（R2 修复后按协议版本）。
> 错误格式对齐（`ERR <msg> script: <sha>, on @user_script:<line>.`）。EVAL_RO 拒绝写命令。
> **阶段 2+3+API 已补齐**：SCRIPT KILL（无写可杀/有写 UNKILLABLE/NOTBUSY）+ 超时 BUSY
> （lua-time-limit=5000ms，白名单 SCRIPT KILL/SHUTDOWN/连接管理）+ FUNCTION LOAD/LIST/DELETE/FLUSH +
> FCALL/FCALL_RO（`function(keys,args)` 参数传递）+ redis.log/sha1hex/error_reply/status_reply + LOG_*。
> 声明偏差：Redis 未超时时其他命令因单线程阻塞，BoltDB 并发架构下未超时时普通命令正常并发执行
> （仅超时后 BUSY）；FUNCTION 每次 FCALL 重建 LState（语义一致）。审核报告：
> `docs/audits/lua-eval-function-2026-12-24.md`。

> Note (client-tracking, 2026-12-25): **CLIENT TRACKING 缓存失效通知（C1）** 按 Redis 8.2.1 实测实现：
> 读路径追踪（默认按 key：读命令记录 key，含不存在的 key；OPTIN 仅 `CLIENT CACHING YES` 后一次读；
> OPTOUT 默认追踪、`CACHING NO` 后一次读不追踪）+ 写路径失效广播（**逐 key 独立 push**——Redis 实测
> `DEL m1 m2 m3` → 3 条 `invalidate [k]`，不合并）+ EXEC/Lua 结束时统一 flush（**QUEUED 入队不触发**，
> 否则会推两次）+ RESP3 push 投递（REDIRECT 目标须 RESP3，RESP2 无 push 帧静默丢弃；发起方不收）+
> NOLOOP（自己的写跳过；但 key 先被他人改过后本连接再写仍会收到——本地缓存可能还是旧值）+
> `FLUSHDB`/`FLUSHALL` 推 `invalidate` + null（全库失效）+ `CLIENT TRACKING OFF` / 断开 / `RESET` 注销。
> INFO 指标：`tracking_clients`（INFO clients）、`tracking_total_keys/items/prefixes`（INFO stats，与
> Redis 同段）+ BoltDB 扩展 `tracking_backpressure_closed`、`tracking_table_evictions`；配置项
> `tracking-table-max-keys`（默认 1000000，CONFIG GET/SET/REWRITE）。**资源上限行为对齐 Redis 8.2.1
> （源码 + 实测）**：① 追踪表超出 `tracking-table-max-keys` 时**淘汰一个已有条目并给被淘汰 key 的
> 追踪者推 `invalidate`**（Redis `trackingLimitUsedSlots` → `trackingInvalidateKey(NULL,key,0)`，
> "like if the key was modified"），再为新 key 腾位；② 失效推送队列（128）满时**断开该客户端连接**
> （Redis 输出缓冲超限 "scheduled to be closed ASAP"，客户端重连后本地缓存干净），不做静默丢弃。
> **C1b 正确性收口**：副本 apply（普通数据命令与 REPLLOG feed）成功后按写 key 推失效（origin=nil，
> NOLOOP 客户端也收到）、FULLRESYNC `LoadRDB` 整体替换数据集推 `invalidate` + null（方案
> `docs/plans/client-tracking-expiry-replication.md` §2）；**被追踪 key 的 TTL 自然过期**按 key 定时器
> （只在有 tracking 客户端/追踪兴趣时登记，无全库扫描）到期判活后推 `invalidate`（覆写/PERSIST/DEL/
> 改期重排，FLUSHDB/FLUSHALL 清理，§3）；NO-EVICT 语义见下方 Note。
> 方案：`docs/plans/client-tracking-invalidation.md`。

> Note (r2-client-suites, 2026-12-25): **R2 三语言客户端端到端回归**（报告
> `docs/audits/r2-client-end-to-end-regression-2026-12-25.md`）：redis-py 355 / node-redis 222 /
> redis-cli 150 全绿，覆盖 save 默认值/规范化/SAVE/BGSAVE/LASTSAVE/INFO persistence、
> `appendonly yes` 明确拒绝、maxmemory/noeviction OOM 与 GET/DEL 放行、Lua EVAL/SCRIPT/EVALSHA/
> FUNCTION/FCALL、以及真实 RESP3 CLIENT TRACKING 推送（模式切换、TTL 过期、BCAST NOLOOP、
> OPTIN CACHING YES、REDIRECT、TRACKINGINFO/INFO 指标；副本 apply 由 Go 集成覆盖）。
> **顺带修复三处真实协议缺陷**：① Lua `luaToRESP` 的 false/nil（含数组元素与 FUNCTION LIST
> description）原先无条件返回 RESP3 Null `_`，RESP2 驱动解析报错 → 现按 `respVersion` 返回
> RESP2 nil bulk `$-1` / RESP3 `_`；② `CLIENT TRACKING OFF` 后 tracking loop 返回主循环时遗留
> reader goroutine 与主循环抢读同一 `bufio.Reader` 吞命令（OFF 后下一条命令超时）→ 现在 OFF
> 后继续在 tracking loop 处理（统一走 `writeCommandResponses`），仅 pubsub/monitor/关闭退出。
> 此外 `TS.INFO` 的空 `duplicatePolicy`/`sourceKey` 在 RESP2 改回 nil bulk（RESP3 仍 Null），
> 修复 redis-py RESP2 解析 `_` 失败。**声明边界**：redis-py 6.4 原生客户端缓存要求 HELLO
> `server=redis` 且版本≥7.4，BoltDB HELLO 保持 `server=boltdb`，故用 redis-py RESP3 解析器显式
> 断言 push（node-redis 用 `emitInvalidate` 事件），不冒充 Redis 身份；tracking 混合连接的
> 后续收口见下一条 Note。
>
> Note (tracking-mixed-mode-reader, 2026-12-27): **同连接 tracking + Pub/Sub/MONITOR 已收口**
> （报告 `docs/audits/tracking-mixed-mode-reader-2026-12-27.md`）。唯一
> `connectionCommandReader` 贯穿普通命令、Pub/Sub、MONITOR，模式切换只交接事件处理；
> `trackingOut` 在特殊模式中继续投递，允许 invalidate/message/MONITOR 行与命令响应交错。
> 真实 TCP/RESP3 测试覆盖 OFF、SUBSCRIBE/UNSUBSCRIBE、RESET、MONITOR、PING/QUIT，118
> `-race` 定向 20 轮、server 全包与相关集成全绿。MONITOR 命令集仍维持既有 PING/QUIT 子集，
> 三重模式（tracking + Pub/Sub + MONITOR）不作为本次新增语义声明。
>
> Note (repl-watermark-cache, 2026-12-27): **ROLE/INFO 复制水位读取性能**：
> `ReplLogCurrentTS` 用实际 REPLLOG/NOOP 提交维护内存水位，清库失效、重开库从持久化日志
> 重新初始化；不改变 ts 复制协议、FULLRESYNC 或 RDB 格式。报告
> `docs/audits/repl-current-ts-cache-2026-12-27.md`。
>
> Note (r4b-rss, 2026-12-27): **INFO memory RSS 观测口径**：`used_memory_rss` 使用 Linux
> `/proc/self/statm` resident pages，`used_memory_rss_source` 标记 `proc_statm`/`unsupported`/`error`。
> 非 Linux 不用 `MemStats.Sys` 代替 RSS；`used_memory` 与 maxmemory 仍为 Go `MemStats.Alloc`，
> 没有新增 RSS 硬上限或淘汰触发。报告 `docs/audits/r4b-rss-observation-2026-12-27.md`。
>
> Note (r4b-resident-cap, 2026-12-29): **RSS 硬上限（BoltDB 扩展，非 Redis 既有配置）**：
> `CONFIG SET maxmemory-resident <n>`（k/m/g/t 可带 b，规范化字节数，默认 0=禁用）启用
> `used_memory_rss` 上限；`maxmemory-strict`（yes/no，默认 no）控制观测源不可用时的策略：
> no 忽略驻留分量（仅 Alloc 上限生效）并告警，yes fail-closed 按超限处理。
> 两个上限任一超限即触发淘汰/拒绝非豁免写（OOM 文案与既有 maxmemory 一致）；
> 淘汰路径在 resident 可用时用 `debug.FreeOSMemory()` 尝试归还堆页。
> resident-only（maxmemory=0）也生效；resident 源不可用 + strict=yes 时不因该分量删除 key，
> Alloc 同时超限则仍先按 Alloc 淘汰。未启用 resident 时不读取 RSS（无后台采样）。
> `INFO memory` 新增 `maxmemory_resident` / `maxmemory_resident_human` / `maxmemory_strict`；
> CONFIG GET/SET/REWRITE 与 `[server]` TOML 全链路；启动非法值告警回退 0/no。
> 报告 `docs/audits/r4b-resident-hard-cap-2026-12-29.md`，方案 `docs/plans/rss-hard-cap.md`。
>
> Note (lua-stage4, 2026-12-27): **R3 Lua 阶段 4 支持子集**（报告
> `docs/audits/lua-stage4-security-replication-2026-12-27.md`）：脚本内管理/复制拓扑/连接/
> 事务/嵌套脚本命令统一拒绝；脚本 ACL 使用 `ERR ACL failure in script` 文案。
> `redis.REPL_*`、`set_repl`、`replicate_commands` 支持 ALL/REPLICA effects；后续
> `lua-repl-local-only` Note 已补齐 REPL_NONE/REPL_AOF local-only 语义。
>
> Note (lua-repl-local-only, 2026-12-29): **Lua `REPL_NONE` / `REPL_AOF` local-only 语义**
> （方案 `docs/plans/lua-repl-none-aof.md`）：`redis.set_repl(REPL_NONE/REPL_AOF)` 接受并返回
> nil；脚本后续写命令本地生效，但 REPLLOG 在同一 commit 写入 `NOOP` 墓碑保持 ts 连续，
> 副本只推进水位、不 apply 数据（不触发副本 tracking 失效）。BoltDB 无 AOF（`appendonly yes`
> 仍明确拒绝），因此 `REPL_AOF` 与 `REPL_NONE` 一样是 local-only，不创建 AOF 文件/缓冲；
> 若未来实现 AOF 需重新评审。`replicate_commands()` 对齐 Redis 8.2.1：返回 1 且**不重置**
> `set_repl`（恢复复制需显式 `set_repl(REPL_ALL/REPL_REPLICA)`）；模式每次脚本调用重置为默认
> ALL，脚本内可逐条切换。local-only 写仍计 `rdb_changes_since_last_save`、本地 tracking 失效
> 与 maxmemory 准入；已有副本不会收到 local-only 数据，但后续 FULLRESYNC 以 master 快照为准
> 会包含本地数据（与 Redis 一致）。local-only `FLUSHDB`/`FLUSHALL` 只清 master 用户数据并保留
> 既有 REPLLOG（清库内部 commit 也写连续 NOOP 墓碑），已有副本保留原数据且不因 ts 空洞触发
> 重连/FULLRESYNC；普通外部 FLUSHDB 既有清空/重建 REPLLOG 语义不变。
>
> Note (rdb-snapshot-tool, 2026-12-27): **R5c 快照运维工具**（报告
> `docs/audits/rdb-snapshot-tool-2026-12-27.md`）：`scripts/rdb_snapshot.sh` / `cmd/rdbcheck`
> 提供 list/latest/validate，默认目录 `$BOLTDB_BACKUP_DIR` 或 `./backup`，支持 `RDBCHECK_BIN`
> 预编译入口。仅列受管 `dump_*.rdb[.gz]`，校验在临时 Badger 库完整加载，不修改运行实例。
>
> Note (rdb-startup-restore, 2026-12-27): **R5b `load-latest-rdb = "on-startup"`**（报告
> `docs/audits/rdb-startup-restore-2026-12-27.md`）为 BoltDB 扩展，默认 off；仅在物理无用户
> TYPE_ 记录时加载 mtime 最新受管 RDB，非空库跳过。快照先在临时 Badger 库完整预验，缺失/
> 损坏即启动失败，不回退旧快照、不合并已有数据。恢复发生在复制初始化前，不恢复复制游标；
> CONFIG SET 仅在下一次启动生效，支持 GET/REWRITE/TOML。
>
> Note (rdb-snapshot-retention, 2026-12-27): **R5a `max-rdb-snapshots`**（报告
> `docs/audits/rdb-snapshot-retention-2026-12-27.md`）为 BoltDB 扩展配置，默认 `0=不限制`；
> 正整数在后续成功 SAVE/BGSAVE 后保留当前文件及最新 keep-1 份旧受管 `dump_*.rdb[.gz]`。
> 手工/临时文件不清理，失败保存不触发清理，清理错误不影响已成功保存状态；CONFIG GET/SET/
> REWRITE/TOML 生效。INFO persistence 扩展 `rdb_snapshots_pruned` / `rdb_snapshot_prune_errors`。
>
> Note (save-autosave, 2026-12-25): **C3 `save` 规则自动 BGSAVE**（方案
> `docs/plans/save-auto-bgsave.md`）：默认 `save = "3600 1 300 100 60 10000"`（对齐 Redis 8.2.1）；
> `CONFIG SET save` 按 Redis 规则校验/规范化（成对 `seconds>=1 changes>=0`、字面单空格切分、空串
> 禁用、非法值 `... - Invalid save parameters`）；`CONFIG REWRITE`/TOML 单串回写（声明：非 Redis
> 多行 save 指令）；TOML `[server] save` 为 `*string`：未配置用默认规则，显式
> `save = ""` 关闭自动保存。自动调度每 100ms 检查，条件为
> `dirty >= changes && (unixtime-lastsave) > seconds`（多规则 OR；严格大于），失败后 5s 重试；
> 后台保存成功按启动时 dirty 基线扣减（保留保存期间并发写入）。`SAVE`/`BGSAVE [SCHEDULE]`/`LASTSAVE`：
> SAVE/BGSAVE 互斥 `ERR Background save already in progress`；BGSAVE 非法参数 `ERR syntax error`，EXEC 内
> 返回 `Background saving scheduled`；`rdb_saves` 尝试即递增（含失败）；INFO persistence 输出
> `rdb_changes_since_last_save` / `rdb_bgsave_in_progress` / `rdb_last_save_time` /
> `rdb_last_bgsave_status` / `rdb_last_bgsave_time_sec` / `rdb_current_bgsave_time_sec` / `rdb_saves`；
> 初始 `rdb_last_save_time` = 启动时刻；失败 BGSAVE 置 err 且 lastsave/dirty 不变；Handler.Shutdown
> 停止调度并等待在途保存完成。**已声明偏差**：AOF 不实现，`CONFIG SET appendonly yes` 明确报错、
> 启动配置告警回退 no（不借 BGSAVE 冒充 AOF）；dirty 为成功写命令级近似（MSET 两键计 1，Redis 计 2）；
> 重试延迟用实际时间差；EXEC 内 BGSAVE 立即异步启动并返回 scheduled；`SHUTDOWN SAVE/NOSAVE` 不额外
> 落最终 RDB（仍由 Badger 持久化）；无配置文件启动也初始化默认 save 规则。
>
> Note (maxmemory-eviction, 2026-12-25): **C2 P2 maxmemory 淘汰策略**（方案
> `docs/plans/maxmemory-eviction.md`）：`CONFIG SET maxmemory-policy` 支持 `noeviction` +
> `allkeys-lru` / `volatile-lru` / `allkeys-random` / `volatile-random` / `volatile-ttl`
> （`allkeys-lfu` / `volatile-lfu` 明确未实现并拒绝）。超限在 CONFIG SET maxmemory 与写
> 命令/EXEC/Lua 入口同步淘汰（`keyEvictMu` 串行，单次 ≤4096 key，`SnapshotMuRLock` 屏障
> 之前触发）；候选由 `store.SampleKeys` 以持久化轮转游标做有界近似采样（避免随机前缀
  Seek 的分布偏斜与 O(N) 全库扫描）。
> LRU 用有界热键访问时钟环（16 分片 × 6250 条，近似 CLOCK，非精确 LRU）；`volatile-*`
> 仅淘汰带 TTL 的 key（无可淘时仍 OOM）；`volatile-ttl` 优先剩余 TTL 最短。淘汰删除向
> CLIENT TRACKING 客户端推 invalidate、主节点以 DEL 传播副本（副本 evicted_keys 不递增，
> 对齐 Redis 8.2.1 实测）；`evicted_keys`（INFO stats）递增；`maxmemory-samples`（1–64，
> 默认 5）支持 CONFIG/REWRITE/启动配置。淘汰路径主动 `runtime.GC()` 使 Alloc 反映释放
> （常规写路径不触发）；`Alloc` 口径非进程硬上限，仍建议 cgroup/GOMEMLIMIT。
>
> Note (maxmemory-clients, 2026-12-25): **C2 P1 maxmemory-clients + CLIENT NO-EVICT
> 运行期语义**（方案 `docs/plans/maxmemory-clients.md`）：`CONFIG SET maxmemory-clients`
> 支持字节值（规范化存储）与 `N%`（`0%`–`100%`；`>100%` 专用错误，非法值
> `argument must be a memory or percent value`）；百分比分母 = `maxmemory`（`maxmemory=0`
> 时禁用），生效限额钳制下限 128KiB（对齐 Redis 8.2.1 `getClientEvictionLimit` 源码 + 实测）。
> 客户端内存按近似估算（每连接 ≈16KB + 当前命令参数 + MULTI 排队参数 + 订阅条数 +
> tracking 结构），总量超限时按内存**从大到小驱逐普通连接**（100ms 周期 + CONFIG 变更
> 唤醒），跳过 `CLIENT NO-EVICT ON`（至此该标志获得运行期语义）；`evicted_clients`
> （INFO stats）递增，`mem_clients_normal` / `mem_clients_slaves`（INFO memory，副本连接
> 在复制接管后不进入连接表 → slaves 恒 0，已声明）。与 `maxmemory` OOM 写拒绝完全独立，
> `NO-EVICT` 不是 OOM/输出缓冲断连豁免。
>
> Note (maxmemory-noeviction, 2026-12-25): **C2.1 maxmemory + noeviction 对齐 Redis 8.2.1**：
> `CONFIG SET maxmemory <n>`（k/m/g/t 可带 b，字段存规范化字节数）生效；`used_memory`
> （Go `MemStats.Alloc`，对齐 INFO memory 口径，非 RSS）> maxmemory 时，非豁免写命令返回
> `OOM command not allowed when used memory > 'maxmemory'.`，读取与 Redis 无 `denyoom` 的写命令
> （`oomExemptWriteCommands`，52 条：DEL/EXPIRE/PERSIST/POP/SREM/ZREM/HDEL/XDEL/PUBLISH/RENAME/
> FLUSHDB 等）允许；MULTI 入队期 OOM 置 dirty、EXEC 时重检超限整事务 EXECABORT；Lua
> `redis.call` 写抛 OOM、读正常；副本 apply 忽略上限（store 直写，对齐 Redis）；`INFO memory`
> 的 `maxmemory/maxmemory_human/maxmemory_policy` 返回生效值。`maxmemory-policy` 当前支持
> `noeviction` + 5 种 lru/random/ttl 淘汰策略（见下方 maxmemory-eviction Note）；LFU 仍明确
> 报错未实现；`CLIENT NO-EVICT` 不是 OOM 豁免。
> 方案：`docs/plans/maxmemory-noeviction.md`。
>
> Note (client-no-evict, 2026-12-25): **CLIENT NO-EVICT 对齐 Redis 8.2.1（源码 + 实测）**：
> NO-EVICT 只豁免 `maxmemory-clients` 的客户端驱逐（**C2 P1 已实现，2026-12-25**），**不豁免**
> `client-output-buffer-limit` 超限断连——实测 Redis 对 NO-EVICT 客户端（`CLIENT INFO`
> flags 字母 `e`，TRACKING 时 `te`）输出缓冲超限仍 "scheduled to be closed ASAP" 断开并递增
> `client_output_buffer_limit_disconnections`。BoltDB 的输出缓冲超限检查（普通写响应 /
> Pub/Sub / MONITOR 循环）与 tracking 失效推送队列背压断连对 NO-EVICT 客户端一视同仁；
> `CLIENT LIST` NO-EVICT 标志字母 `O`→`e`（`e` / `Pe`）。NO-EVICT 当前只豁免客户端
> 驱逐，不是 maxmemory 写入 OOM 豁免。

## Test Coverage

Compatibility is verified by three independent test suites:

| Suite | Tests | Language | Coverage |
|-------|-------|----------|----------|
| `redis_py_compat.py` | 355 | Python (redis-py 6.4.0) | 基础命令 + ACL/JSON/TimeSeries + R2 save/maxmemory/Lua/RESP3 tracking |
| `redis_node_compat.mjs` | 222 | Node.js (node-redis 5.12.1) | 同上 + RESP3 `emitInvalidate` 事件 |
| `redis_cli_compat.sh` | 150 | redis-cli 8.x | RESP wire format、pipeline、inline commands + R2 |

Run all suites:
```bash
python3 scripts/redis_py_compat.py
node scripts/redis_node_compat.mjs
bash scripts/redis_cli_compat.sh
```

## Adding New Deviations

When a new deviation is discovered:

1. **If it's a bug**: Fix it (like RENAME/SETEX above) and add a regression test
   in `handler_boundary_test.go` or the relevant `_test.go` file.

2. **If it's by design**: Add a row to "Known Deviations" above with a clear
   reason. Add a test that documents the behavior (use `t.Logf` to note the
   deviation, don't fail the test).

3. **If it's ambiguous**: Check Redis source code for the canonical behavior.
   When in doubt, match Redis — users expect Redis semantics.
