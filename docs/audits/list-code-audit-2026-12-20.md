# List 类型实现审核报告

- **日期**: 2026-12-20
- **审核对象**: `main` @ `6ee4882`
- **方法**: 全量静态阅读（`internal/store/list_types.go` 222 行、`lpush_rpop.go`、`lpushpop_core.go`、`lrange_lindex.go`、`linsert.go`、`ltrim.go`、`blpop.go` 380 行、`internal/server/list_commands.go` 765 行、以及 del/rename/cleanup/memory/dump_restore/rdb/write_command/define 中的 list 路径）+ Redis 8.2.1 差分实测（本机 16379 vs BoltDB 16388，探针 `/tmp/list_probe{,2,3,4,5}.py` 共 97 用例，41 项不一致 + SAVE/重启专项实测）
- **差分环境复现**:
  ```bash
  redis-server --port 16379 --dir /tmp/redis-probe --save '' --appendonly no --daemonize yes
  /tmp/boltdb-audit -addr :16388 -dir /tmp/bolt-audit-list -log-level error   # go build -o /tmp/boltdb-audit ./cmd/boltDB/
  python3 /tmp/list_probe.py && python3 /tmp/list_probe2.py && python3 /tmp/list_probe3.py && python3 /tmp/list_probe4.py && python3 /tmp/list_probe5.py
  ```

## 结论摘要

共确认 **22 项**问题：**P0×9**（链表结构损坏、空串元素静默丢失、阻塞唤醒重复消费、SAVE/复制同步可被元素内容破坏、键空间前缀重叠毁坏嵌套键、清空/过期残留并复活进 RDB）、**P1×5**（LPOP/RPOP count 未实现、LPOS 语义错误群、参数校验文案、DUMP O(n²)、SET 无法覆盖 list 键；写路径类型检查缺失并入 LS-08）、**P2×8**（错误文案、吞错、空串元素返回 nil、传播噪声、性能形态）。

根因集中在四个结构性缺陷：
1. **链表环维护不一致**（一半代码按环形链表假设、一半按线性——head.prev 陈旧自链接 + tail.next 缺失）；
2. **空串值与「无元素」哨兵混用**（`""` 同时表示「弹空」「元素为空串」「出错」）；
3. **`LIST:<key>:` 扁平前缀键空间**（与 hash 修复前的 HA-05 同构）；
4. **TTL 只挂 length 锚键**，节点/指针键与 `TYPE_` 永不过期，弹空/过期后残留（与 hash HA-01/HA-08 同构）。

---

## 存储结构背景（理解发现的前提）

物理键格式（`list_types.go:21`）：

| 存储键 | 内容 | TTL |
|---|---|---|
| `TYPE_<key>` | `LIST` | 无（永不过期） |
| `LIST:<key>:length` | uint64 长度 | **键级 TTL 唯一锚点**（`setEntryPreserveTTL`） |
| `LIST:<key>:start` / `:end` | 头/尾节点 UUID | 无 |
| `LIST:<key>:<uuid>` | 元素值（**原样写入，不压缩**） | 无 |
| `LIST:<key>:<uuid>:next` / `:prev` | 前后驱节点 UUID | 无 |

- 首个元素创建时 `linkNodes(node, node)` 自环；但后续增长**不维持环形不变量**：`RPush` 只写 `end.next=new`，从不补 `new.next=head`；`head.prev` 停留在建表时的自指（见 LS-01/LS-02）。
- 每元素 3 个键（值 + next + prev）+ 元数据 3 键；`length` 键过期即整个键「逻辑死亡」，但其余键全部滞留（LS-07b）。

---

## P0 — 数据正确性 / 持久化 / 结构

### LS-01 LINSERT BEFORE 头元素损坏链表（正向遍历永久失明）

- **位置**: `internal/store/linsert.go` BEFORE 分支（读 `pivot.prev` 当作前驱）+ `list_types.go` RPush 增长路径（`head.prev` 陈旧自指）
- **现象**（探针 T87–T104，6 元素列表 `RPUSH k a b c d e; LINSERT k BEFORE a X` 后）:
  | 命令 | Redis 8.2.1 | BoltDB |
  |---|---|---|
  | `LRANGE k 0 3`（正向窗口） | `[X,a,b,c]` | `[X,a]`（环处断） |
  | `LINDEX k 2`（前半正向） | `b` | `X`（visited 断 → nil/错值） |
  | `LPOS k b` | `2` | `nil` |
  | `LREM k 1 b` | `1` | `0`（正向扫描够不着） |
  | `LTRIM k 0 3` | 4 元素 | **6 元素（静默无效）** |
  | `LINSERT k AFTER c Z` | `7` | `-1`（pivot 扫描失败） |
- **根因**: `RPUSH` 增长的列表里 `head.prev` 仍是建表时的**自指链接**（应指向尾或不存在）。`LINSERT BEFORE <head>` 读 `head.prev` 得到 head 自己 → `linkNodes(head, X)` 把 `head.next` 改写成 X，形成 `X↔head` 小环，其余节点正向不可达。反向遍历（`LRANGE` 后半窗、`LINDEX` 后半、`RPop`）继续正常，**掩盖损坏**。左侧 `LPOP` 只重连 `end↔newStart`，`head.next` 仍指向已删节点——损坏**不能自愈**（T103: LPOP 后 LPOS 仍 nil）。
- **触发条件**: 列表经 RPUSH 增长（头元素从未被 LPUSH 覆盖/弹出过）+ `LINSERT BEFORE <头元素>` —— 极常见序列。
- **影响**: 列表面上可读（反向路径正常），但正向读/写/裁剪静默丢失数据；LTRIM 静默无效并**照常传播**（副本同样状态）。
- **修复方向**: 统一环形不变量——增长/删除路径维护 `head.prev=tail`、`tail.next=head`（或明确线性语义：`head.prev`/`tail.next` 不存在，插入分支按缺失回退）。LINSERT BEFORE 头、AFTER 尾分支显式处理端点。回归：T87–T104 全组 + 随机操作序列 vs Redis 差分。

### LS-02 LINSERT AFTER 尾元素直接报错 `Key not found`

- **位置**: `internal/store/linsert.go` AFTER 分支（`txn.Get(pivot.next)` 无 `ErrKeyNotFound` 回退）
- **现象**（T88）: `RPUSH k a b c; LINSERT k AFTER c Y` → Redis 返回 `4`；BoltDB 报 `err:Key not found`，插入失败。
- **根因**: RPUSH 增长列表的 `tail.next` 键不存在（从不写）。BEFORE 分支对缺失 prev 有回退（回退到 end——恰是环形语义），AFTER 分支没有。
- **修复方向**: 与 LS-01 同根，统一环/线性语义后自然消失。

### LS-03 空串元素：LMOVE/RPOPLPUSH 静默丢数据，LPOP/RPOP 返回 nil

- **位置**: `listPopInTxn`/`LPop`/`RPop`（`""` 哨兵混用）；`LMove`/`RPopLPush` 的 `if popped == "" { return nil }`；server `handleLPOP` 等的 `value == ""` → nil bulk
- **现象**:
  - T18: `RPUSH k "" x; LMOVE k dst LEFT LEFT` → Redis: dst=`[""]`；BoltDB: **元素从源删除但 dst 为空——元素无声消失**（节点已在 `listPopInTxn` 删除，push 被跳过；且已传播，副本同样丢失）。
  - T75: `RPOPLPUSH` 空尾元素同型丢失。
  - T16/T85: `LPOP/RPOP` 空串元素返回 nil（Redis 返回空 bulk `$0`）；LINDEX 同型（`value==""` → nil）。
  - 阻塞即时路径：列表头只有空串元素时 `BLPOP` 立即路径 `value != ""` 不成立 → **永久阻塞到超时**。
- **修复方向**: 弹出接口改 `(value string, ok bool, err error)` 三态；server 按 ok 区分 nil bulk vs 空 bulk。回归：T16/T18/T75/T85 + BLPOP 空串头。

### LS-04 BLPOP/BRPOP/BLMPOP 唤醒语义错误（重复消费/取错端/计数失效）

- **位置**: `internal/store/blpop.go` `notifyBlockingPop`（发送值即视为完成弹出）+ `BLPOPBlocking`/`BRPOPBlocking`/`BLMPopBlocking` 的 `case result := <-resultCh: return result...`（直接返回，不弹出）
- **现象**:
  | 场景 | Redis | BoltDB |
  |---|---|---|
  | T46 阻塞 BLPOP 被 RPUSH a b c 唤醒 | 返回 a，列表剩 `[b,c]` | 返回 a，**列表仍 `[a,b,c]`**（元素未删除→下次 LPOP 再得 a，重复消费） |
  | T47 阻塞 BRPOP 被 RPUSH 唤醒 | 返回 **c**（尾） | 返回 **a**（头）且不删除 |
  | T50 阻塞 BLMPOP COUNT 10 被 RPUSH a b 唤醒 | 弹出 `[a,b]`（阻塞时 COUNT 生效） | 只「返回」1 个且不删除（代码注释「阻塞时 COUNT 被忽略」与实测相反） |
- **根因**: 唤醒通道直接投递值当结果，无弹出动作；通道按 key 不分 BLPOP/BRPOP 方向；通知值由 push 方随手取（LPUSH 取 `values[0]`、RPUSH 也取 `values[0]`）。
- **对照**: `BRPOPLPUSHBlocking`/`BLMoveBlocking` 用的是正确模式（唤醒后**重新执行**弹出，T84 通过）。
- **修复方向**: BLPOP/BRPOP/BLMPOP 改「唤醒 → 重弹」模式（对齐 BRPOPLPUSHBlocking）；通知只作信号不带值；BLMPOP 阻塞唤醒按 COUNT 弹出。

### LS-05 SAVE/BGSAVE/复制同步可被元素内容破坏（RDB 解压魔法数冲突）

- **位置**: `internal/replication/rdb.go` `readListInTxn`（对**原样存储**的节点值调用 `store.DecompressData`）
- **现象**（T54/T55）:
  ```
  RPUSH k "SNAPgarbagepayload"; SAVE
  → Redis: OK
  → BoltDB: err: generate RDB failed: snappy decompress error: snappy: corrupt input
  RPUSH k "LZ4\x01garbage"; SAVE → lz4: bad magic number
  ```
- **根因**: 列表写路径不压缩（`createNode` 原样 Set），但 RDB 读路径按前缀魔法数（`SNAP`/`ZSTD`/`LZ4\x01`，`compression.go:27`）猜解压。元素值恰好以魔法数开头（4 字节，可自然发生也可被构造）→ 解压失败 → **SAVE/BGSAVE 报错、FULLRESYNC 生成失败**（副本同步被单元素内容劫持）。
- **影响**: 持久化与复制可用性；持久层拒绝服务。
- **修复方向**: 要么列表写路径走压缩（与 hash/zset 对称，读路径魔法数即自洽），要么 RDB 读路径不猜解压（列表不压缩就不解）。回归：T54/T55 + 首字节魔法数全组合。

### LS-06 扁平前缀键空间：DEL/RENAME 毁坏嵌套键、启动清理误删活数据

- **位置**: `listKey`（`LIST:<key>:` 前缀）、`del.go` LIST 分支、`rename.go` `renameDeleteTarget`/`renameCopyCollectionKeys`、`cleanup.go` `cleanupOrphanedListData`（**启动时运行**，`NextStartup` ← `cmd/boltDB/main.go:162`）
- **现象**:
  | 操作 | Redis | BoltDB |
  |---|---|---|
  | T24 `DEL a`（`a:1` 也是列表） | `a:1` 完好 | **`a:1` 被清空摧毁**（`EXISTS=0`） |
  | T26 `RENAME a b` | `a:1` 完好 | **`a:1` 被摧毁** |
  | T25 `RENAME h h:sub` | `h:sub`= 原内容 | **全灭**（`EXISTS=0`） |
  | 启动清理 | — | `LIST:a:sub:*` 提取键名得 `a`（`SplitN(key,":",3)[1]` 只取第一段）；`TYPE_a` 缺失（如 a 已删/过期被清）→ `deleteByPrefix(LIST:a:)` **删除活键 a:sub 的数据** |
- **根因**: 与 hash HA-05 同构的扁平 `TYPE:<key>:` 键空间：`LIST:a:` 前缀包含 `LIST:a:sub:*`。**cleanupOrphanedListData 不同于已删除的 hash 版本——它在启动路径上真实运行**，构成必然触发的数据删除事故链（过期键 a → 启动清 TYPE_a → 前缀删除 → 活键 a:sub 段灭）。
- **修复方向**: 照搬 hash 修复——长度定界键空间 `LIST|<len(key)>|<key>|<len>|...`（或至少把 `cleanupOrphanedListData` 改为逐键判活删除）；DEL/RENAME/前缀删除全部换定界前缀；删除/迁移说明进 compatibility.md。

### LS-07a 清空残留：EXISTS/TYPE/DBSIZE/KEYS/RDB 全链谎报 + LPUSHX 复活

- **位置**: `listPopInTxn`/`LRem`/`LMPOP` 弹空路径（写 `length=0,start="",end=""` 但不删 `TYPE_`/meta）；`RPOPLPUSH` 同型
- **现象**:
  - T67: `RPUSH k a; LPOP k` → Redis: `EXISTS=0`；BoltDB: `EXISTS=1`、`TYPE=list`、`DBSIZE=1`、**`KEYS *` 返回 `k`**
  - T69/T71: LREM 清空 / RPOPLPUSH 转空后同型残留
  - T14: 残留键上 `LPUSHX/RPUSHX` 返回 `1/2` 并写入（Redis: 键已删 → `0`）
  - **重启实测**: `RPUSH empty a; LPOP empty; SAVE; 重启` → `EXISTS empty`=`1`、`TYPE=list`、`DBSIZE=2`（空列表序列化进 RDB 并复活；Redis 重启后无此键）
  - T86: 弹空后源键 TTL 残留 50s（Redis: 键删了 TTL=-2）
- **修复方向**: 弹空即删 `TYPE_`+meta（`maybeDeleteEmptyList`），RDB 跳过 length=0 的列表；LPUSHX/RPUSHX 判「活」而非「TYPE_ 存在」。

### LS-07b 过期残留：节点键永久泄漏 + DBSIZE/KEYS 谎报 + WRONGTYPE 拒写

- **位置**: TTL 只挂 `LIST:<key>:length`（`base.go getKeyValueKey` LIST 分支）；`start/end/节点/TYPE_` 无 TTL
- **现象**:
  - T68: 过期列表 → `DBSIZE=1`、`KEYS *`=['k']（Redis: 0/[]）；T93/T94: **string/zset 过期键同样泄漏进 KEYS（跨类型通用问题，SCAN 的 TYPE_ 迭代无判活）**；T95 SCAN 全迭代返回过期键
  - **代码级**: 过期后 `LIST:<key>:<uuid>*` 节点键无任何 TTL、任何路径不清理 → 磁盘/内存**永久泄漏**（`DEL 过期键`的 `!alive` 分支只对 zset/hash 清扫，LIST 无；启动 cleanup 反而走 LS-06 误删路径）
  - T21: 过期键上 `LPUSHX/RPUSHX` 复活返回 1/2（`listPushXInTxn` 只查 `TYPE_`）——Redis 0
  - **末组实测**: `SET s v; EXPIRE s 1; 等待; RPUSH s x` → Redis 正常建列表；BoltDB **WRONGTYPE 报错拒写**（`LPush`/`RPush`/`listPushInTxn` 查 TYPE_ 无判活——过期 string/hash 键同型拒绝）
- **修复方向**: 照搬 hash `hashWriteCheckInTxn` 模式——写路径统一判活 + 过期清扫（清 `LIST:<key>:` 残留再重建）；LS-06 改定界前缀后清扫不再误伤。

### LS-08 写路径类型检查缺失（LINSERT/RPOPLPUSH）

- **位置**: `linsert.go`（`listGetMetaTxn` 直查 meta，无 TYPE_ 检查）、`RPopLPush`（无任何检查；对照 `LMove` 有 `checkKeyType`）
- **现象**: T29/T31/T76/T77: 对 string/hash 键 `LINSERT`→返回 0、`RPOPLPUSH`→返回 nil（Redis: WRONGTYPE）；若这些键恰有陈旧 `LIST:` meta（LS-06/LS-07b 残留），会**从幽灵链表弹出数据**。
- **修复方向**: 事务内 `checkLiveKeyType`（对齐 LMove）；顺带修 TOCTOU（`checkTypeBeforeOp` 在锁外，LS-22）。

---

## P1 — Redis 语义 / 功能缺口

### LS-09 LPOP/RPOP 不支持 count 参数

- **位置**: `internal/server/list_commands.go` `handleLPOP`/`handleRPOP`（args[1] 完全忽略）；store 接口单元素
- **现象**（T40）: `LPOP k 2` → Redis `['a','b']`（数组）；BoltDB 弹 1 个返回 bulk（`'a'`）；`RPOP k 5` 超量只给 1；`LPOP k 0` → Redis nil，BoltDB 又弹一个。重放路径同样忽略。
- **修复方向**: `LPopCount(key, count) (values, ok, err)`；Redis 语义 count>剩余量给全部、count=0 nil、单元素时仍返回数组。

### LS-10 LPOS 语义错误群

- **位置**: `internal/store/lrange_lindex.go` `LPos` + `handleLPOS`
- **现象**:
  | 用例 | Redis | BoltDB |
  |---|---|---|
  | `LPOS k a RANK -2`（尾起第 2 个匹配） | `2` | `nil`（负 rank 按**位置**偏移而非尾起匹配计数） |
  | `LPOS k a COUNT 0`（=全部） | `[0,2,4]` | `0`（单值） |
  | `LPOS k a RANK 2`（无 COUNT） | `2`（单整数） | `['2','4']`（数组——返回形态判据用错） |
  | `RANK -1 MAXLEN 3` | `4` | `nil` |
  | `RANK 0` | 错误 `RANK can't be zero...` | 返回 0 |
  | `COUNT -1` / `MAXLEN -1` | 错误 `COUNT can't be negative` 等 | 当作全量/全扫处理 |
  | 空键 + COUNT | `[]`（空数组） | `nil` |
- **修复方向**: 负 rank = 从尾按**匹配数**计（反向扫描或正向计数过滤）；多值形态判据改为「指定了 COUNT → 数组」；参数校验与文案对齐（含 `RANK can't be zero`）。

### LS-12 LMPOP/BLMPOP 参数细节

- **位置**: `handleLMPOP`/`handleBLMPOP`
- **现象**: T44: `COUNT 0` → BoltDB `value is not an integer or out of range`（Redis: `count should be greater than 0`）；T45: 尾随垃圾参数（`LMPOP 1 k LEFT XTRA`）被**静默忽略并执行**（Redis: `syntax error`）。
- **修复方向**: 文案对齐 + 参数穷尽校验。

### LS-13 DUMP 列表 O(n²)

- **位置**: `dump_restore.go` `getListData`（LLen + 逐下标 LIndex，每次从头走链）
- **影响**: 5k 元素 DUMP ≈ 1250 万次 txn.Get（数秒~分钟级）；BGSAVE/SAVE/FULLRESYNC 生成路径同型（`rdb.go readListInTxn` 是 O(n) 正确写法，DUMP 未复用）。
- **修复方向**: DUMP 改走 `readListInTxn` 式单趟遍历。

### LS-14 SET 不能覆盖 list 键（跨类型，list 直接受影响）

- **位置**: string SET 路径的类型检查（本报告范围外确认现象）
- **现象**（T61/T62）: `RPUSH k a b; SET k v` → Redis 覆盖为 string；BoltDB **WRONGTYPE 拒绝**（对已过期的 list 键同样拒绝）。Redis 语义 SET 无条件覆盖。
- **归属建议**: 记入 string/通用层审计项（与 LS-07b 的过期判活同根），本报告登记以便跟踪。

---

## P2 — 错误处理 / 文案 / 形态

### LS-15 LSET 错误文案

- T6/T82: 键不存在/已过期时 `LSET` 报 `index out of range`（Redis: `no such key`）。

### LS-16 读命令吞非 WRONGTYPE 错误

- `handleLLEN` err→`0`、`handleLRANGE` err→空数组、`handleLPOP/RPOP` err→nil bulk（HA-17 同型）。上抛 wrapLogError。

### LS-17 空串元素返回 nil（LS-03 的读侧）

- `LINDEX`/`LPOP`/`RPOP` 对**存在的**空串元素返回 nil（Redis 空 bulk）；键统计随之误报 miss。

### LS-18 阻塞通道不区分方向（LS-04 根因记录）

- `blockingPopChans` 按 key 单通道，BLPOP/BRPOP 共用；通知值由 push 方选定。结构性记录，随 LS-04 修复。

### LS-19 空弹出仍传播

- `RPop/LPop/LMPOP` 空键时事务提交并写 `RPOP` 等传播条目（应 `noopLogValue()`，对照 `Expire` 未命中路径）。日志噪声/位移无谓膨胀。

### LS-20 杂项代码卫生

- `RPush` 缺 `checkErrorInjector`（LPush 有，故障注入不对称）；store 层非阻塞 `BLPOP/BRPOP/BRPOPLPUSH`（timeout 参数被忽略的旧变体）无生产调用（死代码，建议删除防误用）。

### LS-21 性能形态（记录，非修复项）

- 每元素 3 键（值+next+prev）+ push 6 键写、pop 5 键写；`LINDEX/LSET/LTRIM/LINSERT/LREM/LPOS` 全 O(n) 走链；大列表操作写放大显著（10k 元素 RPUSH ≈ 6 万事务键）。Redis quicklist 对照。与 LS-13 合并考虑读路径单趟化。

### LS-22 TOCTOU：类型检查在锁外

- `LPop/RPop/LMPop` 的 `checkTypeBeforeOp` 在 `keyLockMgr.Lock` 之前执行；竞态窗口内类型被改 → 事务内无复查 → 静默返回空。事务内 `checkLiveKeyType` 一并解决。

---

## 差分通过项（防回归基线，33 项）

RPUSH/LPUSH 顺序与返回长度；LRANGE 边界（负索引/越界/空窗）；LINDEX 越界 nil；LSET 中位；LREM count 三态语义（0/正/负）；LTRIM 常规+负索引+清空删键（**LTRIM 是唯一正确删除键的清空路径**）；RPOPLPUSH/LMOVE 四方向、同键旋转；LINSERT 中位插入与返回值（**含 pivot 未找到 -1——与 Redis 一致**）；LINSERT 头/尾边界在 LPUSH-增长/混合增长列表上通过（LS-01 只打击 RPUSH-增长形态）；LPUSHX/RPUSHX 多值与常规键；LMPOP 多键顺序/WRONGTYPE/COUNT 常规；BLPOP 多键顺序/超时（含浮点秒）/nil 形态；BRPOPLPUSH 阻塞唤醒重弹模式；EXPIRE/PERSIST/TTL 保留（push/弹空前后）；RENAME 常规+TTL 保留；COPY（不碰嵌套、TTL 保留）；DUMP/RESTORE 回环（明文载荷，长度差异为已声明偏差）；过期列表 DUMP→no such key（hash 修复的入口判活已覆盖）；KEYS/SCAN 不泄漏存储键（**仅泄漏过期 TYPE_，LS-07b**）；LPUSH on hash→WRONGTYPE（写路径 LPush/RPush 有类型检查——但对**过期**键失效 LS-07b）。

## 修复优先级建议

1. **第一批（P0 结构）**: LS-01/02 统一环形不变量（一处根因两个症状，回归面最大）→ LS-03 哨兵三态化（接口改动中等）→ LS-04 唤醒重弹模式（参照 BRPOPLPUSHBlocking 已有正确实现）→ LS-05 RDB 解压歧义（列表统一走压缩写入或去除猜解压）。
2. **第二批（P0 键空间）**: LS-06/07a/07b/08 一揽子——长度定界键空间 + 写路径判活清扫 + 弹空删键 + RDB/DBSIZE/KEYS 对齐（照搬 hash 修复全套模式与回归测试形态 `TestHashAudit_*`）。
3. **第三批（P1）**: LS-09 LPOP/RPOP count → LS-10 LPOS → LS-12 文案 → LS-13 DUMP 单趟化 → LS-14 归属 string 审计。
4. **第四批（P2）**: LS-15–LS-20 顺手清尾。

---

## 修复状态（2026-12-20 实施）

全部 22 项已修复（LS-11 并入 LS-08，实际 21 项 + 附带项）。回归守卫：
`internal/store/list_audit_fixes_test.go`（15 项）+ `internal/server/list_audit_fixes_test.go`（9 项），
差分探针 `/tmp/list_probe{,2,3,4,5}.py` 97 用例对齐 Redis 8.2.1（仅 DUMP 载荷长度与计时抖动为已声明偏差）。

| 项 | 状态 | 修复要点 / 位置 |
|---|---|---|
| LS-01 / LS-02 | ✅ | `listUpdateMeta` 统一 `linkNodes(end, start)` 维护环形不变量（`start.prev=end`、`end.next=start`）；`linsert.go` 头/尾分支按环语义自然成立（`list_types.go`、`linsert.go`） |
| LS-03 | ✅ | 弹出/索引接口三态 `(value, ok, error)`：`listPopInTxn`/`LPop`/`RPop`/`LIndex`/`RPopLPush`/`LMove`/`BLMove`/`BLMoveBlocking`；server `nilBulkOrNull`/`nilArrayOrNull` 按 ok 区分 nil 与空 bulk；`popValue` 唤醒结构（`list_types.go`/`lpushpop_core.go`/`lpush_rpop.go`/`lrange_lindex.go`/`blpop.go`/`list_commands.go`/`handler_utils.go`） |
| LS-04 | ✅ | 阻塞弹出改「唤醒 → 重弹」：`blockingPop`（BLPOP/BRPOP 共享）、`BLMPopBlocking` 按 COUNT 重弹；通知只作信号（`blpop.go`、`lpushpop_core.go`） |
| LS-05 | ✅ | RDB 列表读路径不再猜解压（节点原样落盘、原样读回）；`rdbPrimaryValueKey` LIST 指向 `length` 锚（`internal/replication/rdb.go`） |
| LS-06 | ✅ | 长度定界键空间 `LIST\|<len(key)>\|<key>\|<suffix>`（`listNamespace`/`listRoot`/`listDataPrefixBytes`）；DEL/RENAME/COPY/Cleanup/Memory/SCAN 提取全换定界前缀；启动 `NextStartup` 回收 `LIST:` 旧前缀（`list_types.go`/`del.go`/`rename.go`/`cleanup.go`/`memory.go`/`define.go`） |
| LS-07a | ✅ | `listUpdateMeta(length=0)` 删 meta + TYPE_（弹空即删键）；RDB 生成跳过空列表；LPUSHX/RPUSHX 只认活列表（`list_types.go`/`lpushpop_core.go`/`lpush_rpop.go`/`rdb.go`） |
| LS-07b | ✅ | 写路径统一 `listWriteCheckInTxn`（事务内 `keyIsAliveInTxn` 判活 + 死键清扫）；恢复同族缺陷同时修：`hashWriteCheckInTxn`/`SAdd`/`SRem` 过期键不再 `WRONGTYPE` 拒写；`Scan`/`Keys`/`DBSize` 加 `keyScanAliveInTxn` 判活（跨类型修 string/zset 过期泄漏）；`Del` `!alive` 分支清扫 LIST 数据（`list_types.go`/`hash.go`/`set.go`/`scan.go`/`del.go`） |
| LS-08 / LS-22 | ✅ | LINSERT/RPOPLPUSH/LMOVE/写路径事务内 `checkLiveKeyType`/`listWriteCheckInTxn`（TOCTOU 消除）；错误回 `WRONGTYPE`（`linsert.go`/`lpush_rpop.go`/`blpop.go`/`list_commands.go`） |
| LS-09 | ✅ | `LPopCount`/`RPopCount`/`listPopCount`（count=0 不弹、超量给全部、弹空删键）；server count 参数解析与文案（`lpush_rpop.go`/`list_commands.go`/`write_command.go`） |
| LS-10 | ✅ | `LPos` 重写：负 rank 从尾按匹配计数且按扫描方向排序、MAXLEN 按扫描方向、COUNT 0 全量、未指定 COUNT 单值；server 单值 `Integer`/COUNT `NestedArray` of `Integer`、参数错误文案逐字对齐（`lrange_lindex.go`/`list_commands.go`） |
| LS-11 | ✅（并入 LS-08） | 同 LS-08 类型检查与 TOCTOU |
| LS-12 | ✅ | `LMPOP`/`BLMPOP` 参数穷尽校验（COUNT<=0 → `count should be greater than 0`、负数 → `value is out of range, must be positive`、尾随垃圾 → `syntax error`）（`list_commands.go`） |
| LS-13 | ✅ | `getListData` 改单趟链遍历 O(n)（不再 LLen+逐下标 LIndex）（`dump_restore.go`） |
| LS-14 | ✅ | `Set`/`SetWithTTL`/SETEX/PSETEX 无条件覆盖任何类型（`purgeContainerDataInTxn` 清扫旧容器 + zset rank cache 标脏）（`string.go`） |
| LS-15 | ✅ | `LSet` 返回 `ErrNoSuchKey`/`ErrIndexOutOfRange`，server 映射 `ERR no such key`/`ERR index out of range`（`lrange_lindex.go`/`hash.go`/`handler_utils.go`） |
| LS-16 | ✅ | `handleLLEN`/`handleLRANGE`/`handleLPOP`/`handleRPOP` 非 WRONGTYPE 错误上抛 `wrapLogError`（`list_commands.go`） |
| LS-17 | ✅ | 空串元素读侧回空 bulk（server 按 ok 判断；LINDEX/LPOP/RPOP）（`list_commands.go`） |
| LS-18 | ✅ | 阻塞通道改纯信号（不再带值/不分方向），随 LS-04 修复（`blpop.go`/`lpushpop_core.go`） |
| LS-19 | ✅ | 空弹出 / 无变化写路径 `noopLogValue()`（LPop/RPop/LPopCount/RPopCount/LMPop/… 的 D4 帧）（`lpush_rpop.go`/`write_command.go`） |
| LS-20 | ✅ | `RPush` 补 `checkErrorInjector`；删除死代码非阻塞 `BLPOP`/`BRPOP`/`BRPOPLPUSH`（`lpush_rpop.go`/`blpop.go`） |
| LS-21 | —（记录项） | 每元素 3 键结构保留；读路径单趟化已随 LS-13 实施 |
| LS-22 | ✅ | 见 LS-08 |

附带修复（修复过程中发现）：
- `lockListKeysOrdered` 分片锁顺序死锁 → 委托 `LockMulti`（`list_types.go`）。
- `SET`/`SETEX`/`PSETEX` 覆盖跨类型键时清扫旧容器（含 zset rank cache）（`string.go`/`del.go`）。
- `HASH`/`SET` 写路径过期判活（与 LS-07b 同族）（`hash.go`/`set.go`）。
- `Scan`/`Keys`/`DBSize` 跨类型判活（过期 string/zset 不再泄漏进 KEYS/SCAN/DBSIZE）（`scan.go`）。

已知保留偏差：列表节点不压缩 → `DUMP` 载荷比 Redis LZF 压缩版长（自回环可用，不与真实 Redis 互操作）；`PEXPIRE` 秒级精度（向上取整，见 `base.go` 设计注释）。
