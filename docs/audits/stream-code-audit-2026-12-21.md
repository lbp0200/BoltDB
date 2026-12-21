# STREAM 类型实现审核报告

- **日期**: 2026-12-21
- **审核对象**: `main` @ `21074d2`（geo 审核修复后）
- **方法**: 全量静态阅读（store 层 `stream_types.go`/`xadd.go`/`xrange.go`/`xread.go`/`xreadgroup.go`/`xgroup.go`/`xack.go`/`xautoclaim.go`/`xdel.go`/`xtrim.go`/`xinfo.go` + server 层 `stream_commands.go` 1767 行 + 重放/RDB/DUMP/COPY 交叉路径）+ Redis 8.2.1 差分实测（探针 `/tmp/stream_probe.py` 159 用例 × RESP2/RESP3）
- **差分环境复现**:
  ```bash
  redis-server --port 16379 --dir /tmp/redis-probe --save '' --appendonly no --daemonize yes
  GOTOOLCHAIN=go1.27.5 go build -o /tmp/boltdb-audit ./cmd/boltDB/
  /tmp/boltdb-audit -addr 127.0.0.1:16388 -dir /tmp/bolt-audit-set -log-level error
  python3 /tmp/stream_probe.py && python3 /tmp/stream_probe.py --resp3
  ```

## 结论摘要

共确认 **55 项**问题（编号 ST-01～ST-55）：**P0×18**（含两项存储格式级缺陷：stream 数据键字典序错序、字段重复丢失；XREADGROUP PEL 读完全未实现；XREAD 多流两块语法解析错误；XAUTOCLAIM 乱序+游标错+缺第三元素；XTRIM MINID off-by-one；XGROUP 无 BUSYGROUP/NOGROUP；XADD MINID 语义错、MAXLEN 0 失效、ID 等于 last 被接受），**P1×25**，**P2×12**。差分探针初始 **98/159 用例不一致**；修复后 RESP2/RESP3 均仅剩 2 项已声明偏差（`~` 近似修剪语义）。

---

## P0 — 数据正确性 / 语义

### ST-01 XADD 显式 ID 校验缺失（等于 last 被接受；0-0 被接受）

- **位置**: `XAdd`（`compareStreamID(id, last) < 0` 才报错——等于不报；无 0-0 检查）
- **现象**: `XADD k 100-5 f v` 两次第二次成功（Redis 报 `ERR The ID specified in XADD is equal or smaller than the target stream top item`）；`XADD k 0-0 f v` 成功（Redis 报 `ERR The ID specified in XADD must be greater than 0-0`）。
- **修复**: 严格大于 last 且大于 0-0，Redis 文案对齐；无效 ID 统一 `ERR Invalid stream ID specified as stream command argument`。

### ST-02a 【存储格式】stream 数据键字符串 ID 字典序 ≠ 数值序

- **位置**: `streamDataKey`（`stream:<key>:data:<id-string>`）
- **现象**: `100-10` < `100-9`、`1000-0` < `999-0`（字典序）——所有跨位数 ID 的流**迭代顺序错误**：XRANGE/XREAD/XREVRANGE/XAUTOCLAIM/XTRIM/XINFO first/last 全部受影响。
- **修复**: 数据键尾缀改为 **16 字节大端 (ts, seq) 二进制**（`StreamIDFromDataKeyOf` 导出给 RDB 生成路径）；meta 编码 48→64 字节（补 MaxDelSeq/EntriesAdded），旧 48 字节兼容读取。

### ST-02 XADD 部分 ID 未规范化 / `<ts>-*` 自动序列缺失

- **现象**: `XADD k 101 f v` → 返回 `101`（Redis 规范化为 `101-0`）；`XADD k 100-*` → 报错 invalid sequence（Redis 自动接续 `100-6`）。
- **修复**: 部分 ID 补 seq 0 输出规范化；`<ts>-*` 自动序列（等于 last ts 接 lastSeq+1，更旧 ts 沿用 last ts 保单调）；`parseStreamIDOpt(allowAuto)`。

### ST-03 XADD 奇数字段报 syntax error（Redis 报 arity）

- **修复**: `ERR wrong number of arguments for 'xadd' command`（小写命令名）；无效 ID 的校验先于字段奇偶检查（`XADD k FOO ...` 报 invalid stream ID）。

### ST-04 XADD `MAXLEN ~ n` 未解析

- **现象**: `XADD k MAXLEN ~ 3 200-0 f v` → `ERR value is not an integer`（`~` 落入 ParseInt）。
- **修复**: XADD/XTRIM 的 MAXLEN/MINID 均接受 `~`/`=` 前缀（`MaxLenApprox` 标记，行为=精确删，已声明偏差）。

### ST-05 XADD MINID 语义错误（约束新 ID 而非修剪旧条目）

- **现象**: `XADD k MINID 103-0 200-0 f v`（已有 101-1..105-5）→ BoltDB 报 `ERR ID must be >= MINID` 且不修剪（Redis：添加 200-0 后修剪 < 103-0 的条目，XLEN=4）。
- **修复**: `xaddTrimByMinID`（删除 ID < MINID 的条目；trim 不更新 max-deleted-entry-id——Redis 语义）。

### ST-06 XADD/XTRIM MAXLEN 0 失效（`> 0` 哨兵冲突）

- **现象**: `XTRIM k MAXLEN 0` → 返回 0 什么都不删（Redis 全删）。
- **修复**: `MaxLenSet` 显式标记（XADD options）+ XTRIM 传 `-1`=未指定；MAXLEN 0 = 全删（Redis 实测：XADD MAXLEN 0 连新条目一并修剪）。

### ST-07 XREAD `$` 阻塞唤醒后漂移

- **位置**: `xReadImmediate` 每次重读 `"$"` → 跟随最新 last → 唤醒后漏读阻塞期间新增的条目。
- **修复**: `xReadResolveDollar` 在首次求值时把 `$` 固化为具体绝对起点。

### ST-09 【存储格式】字段重复丢失 + 字段顺序不保留

- **位置**: 条目载荷 JSON `map[string]string`——重复字段覆盖 + Go map 无序。
- **现象**: `XADD k * f 1 f 2` → Redis 保留两条 `[f,1,f,2]`；BoltDB 只剩 `[f,2]`。字段回复顺序随机。
- **修复**: 载荷改为 `[[f,v],...]` 有序对数组（保留重复与顺序）；`StreamEntry.FieldOrder/FieldValues` + `OrderedFields()`；旧 map 格式兼容读取（按字典序）；`StreamXAddOptions.FieldOrder/FieldValues` 全链路（server handler/重放/DUMP/RDB/COPY）保序。

### ST-11/12 XRANGE 部分终点 ID / exclusive 区间

- **现象**: `XRANGE k 100 100` → 空集（Redis：终点 `100` 补全为 `100-MaxSeq`，返回 ts=100 全部）；`(100-2` exclusive 前缀被当无效 ID（起点回退 0-0，返回从头开始）。
- **修复**: `parseStreamRangeID`（exclusive 前缀 `(`；部分终点补 MaxSeq；起点部分补 0）；XRANGE/XREVRANGE 全支持。

### ST-14 XREVRANGE COUNT 取错端

- **位置**: `XRevRange` 复用 `XRange(key, stop, start, count)` 升序取**最低端** n 条再反转。
- **现象**: 5 条流 `XREVRANGE k + - COUNT 2` → `[100-2, 100-1]`（Redis `[100-5, 100-4]`）。
- **修复**: badger Reverse 迭代器从高端扫描。

### ST-17 【协议】XREAD/XREADGROUP 的 STREAMS 段是「两块」而非交错对

- **位置**: 原实现把 `STREAMS k1 k2 id1 id2` 解析为交错 `(k1,id1),(k2,id2)`——第二对把 key 当 ID → `ERR Invalid stream ID`。
- **修复**: 先所有 key、后所有 ID 两块解析（XREAD + XREADGROUP 两处）。

### ST-18 XREAD 空结果/奇数流表回复形态

- **修复**: 无匹配的流被省略（Redis 语义）；RESP2 空结果 `*0` 空数组（非 nil bulk）；`XREAD STREAMS k`（<2）→ arity；奇数 → `ERR Unbalanced 'xread' list of streams: ...`；无 STREAMS 关键字 → arity。

### ST-19/20/21 XGROUP CREATE 三项

- `XGROUP CREATE nokey g $`：BoltDB 静默建流（Redis：`ERR The XGROUP subcommand requires the key to exist. Note that for CREATE you may want to use the MKSTREAM option to create an empty stream automatically.`）——仅 MKSTREAM 允许自动创建。
- 重复 CREATE：静默覆盖（Redis：`BUSYGROUP Consumer Group name already exists`）。
- `$` 存字面量（组从 0-0 开始读，Redis `$`=当前 last）——规范化解析存储（`100-5`）；显式部分 ID 规范化（`0`→`0-0`）。

### ST-26 【核心】XREADGROUP 具体 ID 的 PEL 读完全未实现

- **位置**: `XReadGroupOptions` 无 IDs——用户提供的流 ID 被丢弃，一律按 `>` 处理。
- **现象**: `XREADGROUP GROUP g c1 STREAMS k 0`（读 c1 的 pending 历史）→ 返回空/新消息（Redis：返回 c1 的 PEL 条目）。
- **修复**: `IDs` 参数贯通；具体 ID → 返回该 consumer 名下 PEL 中 ID > 给定值的条目（不新建 PEL、不推进 last-delivered）；`>` 语义不变；空 PEL 的流也返回 `[key, []]`；多流混合（部分 `>` 部分具体 ID）支持。

### ST-32/33 XPENDING 无序 + 无 NOGROUP

- **现象**: PEL map 迭代随机序（extended 回复乱序、limit 取错条目）；组不存在返回空 summary（Redis：NOGROUP）。
- **修复**: `sortStreamIDs` 升序（XREADGROUP PEL 读/XAUTOCLAIM/XPENDING 全路径）；NOGROUP 错误（无后缀）。

### ST-43/44/45/46/47 XAUTOCLAIM 五项

- 回复 2 元素（Redis 7.0+ 为 **3 元素** `[next-id, entries, deleted-ids]`）；
- candidates map 迭代**随机序**（每次返回不同子集）；
- 游标：返回最后 claimed ID（Redis：下一个未处理候选；耗尽 `0-0`）；
- start 排除自身（Redis：**包含** `>= start`）；
- PEL 中已 XDEL 的条目被"认领"（Redis：从 PEL 清除 + 计入 deleted 清单）。
- **修复**: 有序 PEL 扫描 + 三元素回复 + deleted 清单 + 游标语义；FORCE 选项移除（Redis 8.2 无此选项）。

### ST-52 XTRIM MINID off-by-one（少删一条）

- **位置**: `entriesToDelete` sentinel 逻辑——仅 MAXLEN 分支放哨兵 `""`，MINID 单独使用时 `[1:]` 切片跳过**第一个真实匹配**。
- **现象**: `XTRIM k MINID 100-4`（100-1..100-5）→ 返回 2 删 2（Redis 返回 3 删 3）。
- **修复**: 重写删除循环（MAXLEN/MINID 各自独立、无哨兵）。

### ST-53/55/56 XTRIM MAXLEN 0 / LIMIT / 互斥

- MAXLEN 0 不删（同 ST-06）；`LIMIT` 报 unknown option（Redis：`LIMIT` 需配 `~`，`ERR syntax error, LIMIT cannot be used without the special ~ option`；`~ + LIMIT n` = 最多删 n 条）；MAXLEN+MINID 同用静默按 MAXLEN（Redis：`ERR syntax error, MAXLEN and MINID options at the same time are not compatible`）。

### ST-58 XTRIM/XDEL 后 FirstID 恢复错误

- **位置**: `XTrim` 用 `txn.Get(prefix)`（前缀本身永不存在）恢复 FirstID → trim 后 FirstID 停留在已删条目。
- **修复**: 遍历实际剩余首条目（事务内 Get 校验已删键）。

---

## P1 — 语义 / 形态 / 文案（摘要）

| 项 | 修复 |
|---|---|
| ST-08 | XADD 时钟回退单调保障（`*` ID now < last 时沿用 last+1） |
| ST-10 | XDEL 无效 ID → invalid stream ID（原静默 0） |
| ST-13 | XRANGE/XREVRANGE COUNT：负数/非整数 → `value is not an integer or out of range`；COUNT 0 → 空（RESP3 Null）；COUNT 后多余参数 → syntax error |
| ST-15/16 | XRANGE/XREVRANGE/XREAD/XREADGROUP/XCLAIM/XAUTOCLAIM/XTRIM/XINFO arity 小写命令名（`xinfo\|stream` 等子命令格式） |
| ST-22 | XGROUP SETID/DELCONSUMER/CREATECONSUMER 缺组 → `NOGROUP No such consumer group 'g' for key name 'k'`；XGROUP DESTROY 缺组返回 0（原恒 1） |
| ST-23 | XGROUP/XINFO 未知子命令 → `ERR unknown subcommand 'FOO'. Try XGROUP HELP.`；XGROUP HELP 实现（Redis 8.2 文案） |
| ST-24 | XGROUP CREATE 无效 startID 校验 |
| ST-27 | XREADGROUP 空回复 RESP2 `*0`（原 nil bulk） |
| ST-28 | NOACK 语义保留（读后 XAck） |
| ST-29/30 | NOGROUP 文案（XREADGROUP 带 ` in XREADGROUP with GROUP option` 后缀；XPENDING 无后缀） |
| ST-31 | XPENDING summary `[consumer, count]` 的 count 为 bulk string（Redis 历史行为）；min/max 空为 nil |
| ST-34 | XPENDING extended COUNT 0 → 空（原返回全部） |
| ST-36 | XPENDING ID 区间数值比较（原字符串比较，跨位数 ID 错位） |
| ST-37 | XCLAIM FORCE 只对流内存在条目生效（原为不存在 ID 创建 PEL 幽灵条目并返回 `[id, []]`） |
| ST-38 | XCLAIM/XAUTOCLAIM min-idle-time 无效/负数 → `ERR Invalid min-idle-time argument for XCLAIM/XAUTOCLAIM` |
| ST-39 | XCLAIM/XAUTOCLAIM 异类型键 → WRONGTYPE 优先于 NOGROUP（`checkKeyType`） |
| ST-42 | XCLAIM JUSTID/IDLE/TIME/RETRYCOUNT/LASTID 校验（负数 → out of range） |
| ST-49 | XAUTOCLAIM COUNT 默认 100（store 层兜底） |
| ST-54 | XADD/XTRIM MAXLEN 负数 → `ERR The MAXLEN argument must be >= 0.` |
| ST-59 | XINFO STREAM 数值字段 Integer（原 bulk string）；radix-tree-keys/nodes 近似值（length>0 → 1/2；空流 0/1） |
| ST-61 | XINFO STREAM `entries-added` 累计值（meta 新增字段，XDEL/trim 不减；`last-entry` 修复源于 ST-14） |
| ST-62/63 | XINFO STREAM/GROUPS/CONSUMERS 缺 key → `ERR no such key`；CONSUMERS 缺组 → NOGROUP 变体 |
| ST-64 | XINFO GROUPS 补 `entries-read`/`lag`（组持久化 EntriesRead + LagKnown；SETID 显式 ID 后 lag=nil——Redis 语义） |
| ST-65 | XINFO CONSUMERS 补 `pending`（该消费者 PEL 计数）/`inactive`（未读 -1）字段；消费者按名排序 |
| ST-66 | XINFO 未知子命令 → `unknown subcommand`（原 syntax error） |
| ST-51 | （见已声明偏差表）`~` 近似语义按精确实现 |

## P2 — 文案 / 细节（摘要）

- ST-25 XGROUP ENTRIESREAD 校验保留；SETID ENTRIESREAD 接受
- ST-35 XPENDING IDLE 过滤（min-idle-time > 0）保留并修数值比较
- ST-40/41 XCLAIM 传播帧带全部选项（IDLE/TIME/RETRYCOUNT/FORCE/LASTID）；重放解析对齐
- ST-50 XAUTOCLAIM 空流 next-id `0-0`（原 `0`）
- ST-55 XTRIM LIMIT 传播帧带 LIMIT
- ST-68 XACK 部分 ID 规范化（`XACK k g 1` → `1-0`，Redis 实测）
- ST-69 XDEL 后 PEL 残留由 XAUTOCLAIM 清理（deleted 清单）

## RESP3 形态

- XREAD/XREADGROUP 空结果 → Null `_`（非 nil bulk）；XPENDING min/max/consumers nil → Null；XINFO STREAM first/last-entry nil → Null；XINFO GROUPS entries-read/lag nil → Null；XRANGE COUNT 0 → Null；数值字段 Integer。

## 已声明偏差（不修）

| 项 | Redis 8.2.1 | BoltDB | 原因 |
|---|---|---|---|
| `MAXLEN ~` / `MINID ~` 近似修剪 | radix 节点边界粗化（实测 `XTRIM k MAXLEN ~ 2` 返回 0——一个不删；`XADD MAXLEN ~ 3` 后 XLEN=6） | 精确删除（返回精确条数） | 无 radix 树结构；Redis 文档允许近似值（“may retain more”），精确删是合法近似；差分探针仅剩此 2 项 |
| `radix-tree-keys/nodes` | 实际 radix 树节点计数 | 1/2（有条目）或 0/1（空） | 近似值；键数为真实条目数语义不兼容则已声明 |
| XACKDEL/XDELEX/XNACK/XCFGSET | 无此命令（项目自有扩展） | 保留 | 内部复制协议配套 |

---

## 修复状态（2026-12-21 实施）

全部 55 项已修复。回归守卫：`internal/store/stream_audit_fixes_test.go`（14 项 TestStreamAudit_*）+ `internal/server/stream_audit_fixes_test.go`（9 项 TestStreamAudit_Server_*）。差分探针 159 用例（RESP2+RESP3）仅剩 2 项已声明偏差。

重放/RDB/COPY 同步：XADD 帧带字段序 + `~` + MAXLEN 0；XGROUP CREATE 帧带 MKSTREAM（从侧重放无条件允许建流——replica 信任 master）；XTRIM 帧带 LIMIT；XAUTOCLAIM 帧无 FORCE；RDB 生成读取二进制数据键 + 字段序（`StreamIDFromDataKeyOf`/`DecodeStreamFieldsOf` 导出）；COPY/DUMP/RESTORE 链路字段序保留。

## 差分汇总

| 探针 | 用例 | 修复前不一致 | 修复后不一致 |
|---|---|---|---|
| `stream_probe.py`（RESP2） | 159 | 98 | 2（`~` 近似，已声明偏差） |
| `stream_probe.py --resp3`（RESP3） | 159 | ~100 | 2（同上） |
