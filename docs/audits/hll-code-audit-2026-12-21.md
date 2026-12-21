# HyperLogLog 实现审核报告

- **日期**: 2026-12-21
- **审核对象**: `main` @ `4e3f57e`（事务/队列审核修复后）
- **范围**: PFADD / PFCOUNT / PFMERGE / PFINFO（4 命令；PFDEBUG/PFSELFTEST 属已声明不做）
- **方法**: 全量静态阅读（`internal/store/hyperloglog.go` 430 行 + `internal/server/bitmap_commands.go` PF* 段 + 类型系统集成 `base.go`/`cleanup.go`/`dump_restore.go`/`rename.go`）+ Redis 8.2.1 差分实测（探针 `/tmp/hll_probe.py` 38 用例 + 大基数逐值对照 + MLE 估计器逆向）
- **差分环境复现**:
  ```bash
  redis-server --port 16379 --dir /tmp/redis-probe --save '' --appendonly no --daemonize yes
  GOTOOLCHAIN=go1.27.5 go build -o /tmp/boltdb-audit ./cmd/boltDB/
  /tmp/boltdb-audit -addr 127.0.0.1:16388 -dir /tmp/bolt-audit-set -log-level error
  python3 /tmp/hll_probe.py
  ```

## 结论摘要

共确认 **18 项**问题（编号 H-01～H-18）：**P0×3**（PFMERGE 触发 index-out-of-range panic 打断连接、HLL 被实现为独立类型而非 Redis 的 string、无任何 WRONGTYPE 校验），**P1×9**，**P2×6**。差分探针初始 **25/38 用例不一致**。修复为**全量重写 HLL 为 Redis 兼容实现**后，剩余 7 项全部为**已声明偏差**（密集编码 vs 稀疏、PFINFO 扩展命令）。

**根因（最重要）**：Redis 的 HyperLogLog **不是独立类型，而是一个 string**——值是带 `HYLL` 魔数的二进制对象（稀疏/密集编码，MurmurHash64A）。BoltDB 此前发明了独立的 `hyperloglog` 类型 + `hll:` 前缀存储 + FNV 哈希 + 每寄存器 1 字节的私有编码，与 Redis 完全不兼容，且缺失全部类型校验与合并边界处理。

## P0 — 崩溃 / 数据正确性

### H-01 PFMERGE 触发 panic（index out of range）

- **现象（实测锚点）**: `PFMERGE d nokey`（源/目标缺失，走 `newHyperLogLog()` 返回 encoding=1、registers=[] 的"稀疏"对象）→ `merge()` 在 `for i := range 16384 { other.registers[i] }` 处对空切片越界 → panic → 连接被 reset（探针 EOF/Connection reset）。
- **位置**: `internal/store/hyperloglog.go:142`（旧 `merge`）。
- **修复**: 全量重写。所有寄存器组固定为 `hllDenseBytes`（12288 字节）密集表示，合并按寄存器数循环，不再存在空切片路径。

### H-02 HLL 被实现为独立类型（应为 string）

- **现象**: 旧实现 TYPE 映射返回 `string` 是**表层掩饰**，但 `GET hll` 回 WRONGTYPE、`OBJECT ENCODING` 回 `string`（Redis 回 `raw`）、`APPEND/GETSET/SETRANGE` 与 Redis 行为完全不同、`COPY hll` 回 `ERR copy failed`、DUMP/RESTORE 用私有 type-9 格式。Redis 中 HLL 就是 string，`GET` 返回 HYLL blob、`STRLEN` 返回其长度、`SET` 可覆盖、`APPEND` 后 PFCOUNT 报 INVALIDOBJ。
- **修复**: HLL 改为 `KeyTypeString` 存储（值 = `HYLL` 密集 blob）。`GET/STRLEN/SET/APPEND/SETRANGE/GETSET/COPY/RENAME/DUMP/RESTORE/TTL` 全部经既有字符串路径自然正确。删除 `base.go`/`cleanup.go`/`dump_restore.go` 中独立类型分支。

### H-03 缺失全部 WRONGTYPE 校验

- **现象（实测锚点）**:
  - `SET k plain; PFCOUNT k` → Redis `WRONGTYPE Key is not a valid HyperLogLog string value.`，旧 BoltDB 回 0。
  - `RPUSH l x; PFCOUNT l`（list/set/hash/zset）→ Redis 通用 WRONGTYPE，旧 BoltDB 回 0。
  - `SET k plain; PFADD k a` → Redis not-valid WRONGTYPE，旧 BoltDB 回 1 且污染键。
  - `PFMERGE dl list` / `PFMERGE d list` → Redis 通用 WRONGTYPE，旧 BoltDB 回 OK。
- **修复**: `hllReadStringInTxn` 统一类型检查（非 string → ErrWrongType），`hllParse` 区分两类错误：非 HYLL 字符串/空串/错误魔数 → `WRONGTYPE Key is not a valid HyperLogLog string value.`；带 HYLL 密集头但长度损坏（APPEND 等）→ `INVALIDOBJ Corrupted HLL object detected`。

## P1 — 语义 / 文案（摘要）

| 项 | 修复 |
|---|---|
| H-04 | **PFCOUNT 与 Redis 逐值一致**：旧用 FNV + 简化估计（n=1000 得 966 vs Redis 1008）。重写为 MurmurHash64A(seed 0xadc83b19) + **Otmar Ertl 最大似然估计（hll-t，含 sigma/tau）**，实测 n=1..100000 全部与 Redis 8.2.1 逐值一致 |
| H-05 | arity 文案大写 `'PFADD'/'PFCOUNT'/'PFMERGE'/'PFINFO'` → 小写 `'pfadd'/'pfcount'/'pfmerge'/'pfinfo'` |
| H-06 | `PFADD key`（无元素）新键应**创建空 HLL 回 1**（旧回 0）；已存在回 0（保持） |
| H-07 | `PFMERGE` 仅 dest 合法（创建/保留空 HLL）：旧 `len(args)<2` 拒绝 → 改 `<1` |
| H-08 | `PFMERGE` 缺源仍创建 dest（旧 panic，见 H-01） |
| H-09 | `PFMERGE` 覆盖 dest **保留 dest TTL**（实测 Redis 保留，非清除）；`PFADD` 原地修改保留 TTL |
| H-10 | `PFMERGE` 的 `markDirtyKeys` 移到成功之后（原在错误路径也标脏） |
| H-11 | `PFMERGE` 自合并（dest==source）正确 |
| H-12 | `PFMERGE` 覆盖普通字符串 dest → not-valid WRONGTYPE（原回 OK） |

## P2 — 细节（摘要）

- H-13 `RestoreHLL` 保留旧格式（type-9 私有 RDB）到**新密集字符串**的转换（旧 DUMP 载荷兼容）。
- H-14 `PFINFO` 是项目自有扩展（Redis 核心无此命令），保留并对齐新内部表示（encoding/card/size）。
- H-15 `hasRedisErrorPrefix` 增补 `INVALIDOBJ `，避免错误文案被包成 `ERR INVALIDOBJ ...`。
- H-16 `PFCOUNT` 多键含缺失键按空参与合并（已符合，补守卫）。
- H-17 `PFADD` 空字符串元素（`""`）正常参与（已符合，补探针用例）。
- H-18 `TYPE`/`EXISTS`/`DEL` 后 `PFCOUNT` 一致性（DEL 后回 0，已符合）。

## 已声明偏差（不修）

| 项 | Redis 8.2.1 | BoltDB | 原因 |
|---|---|---|---|
| HLL 字节编码（GET/STRLEN 长度） | 小基数用**稀疏**编码（~27B） | 恒用**密集**编码（12304B） | 只实现密集写出；估计值不受影响（逐值一致）。稀疏读取（跨引擎 RESTORE）不支持 |
| `PFINFO` | Redis 核心无此命令（unknown command） | 项目自有扩展，返回 [encoding,card,size] | 与 XACKDEL/XNACK 等扩展一致保留 |
| `OBJECT ENCODING` | `raw` | 字符串路径（raw/embstr 按长度） | 属 OBJECT ENCODING 既有声明偏差 |

---

## 修复状态（2026-12-21 实施）

H-01～H-18 全部处理（15 项修复 + 3 项声明偏差）：
- `internal/store/hyperloglog.go` **全量重写**（Murmur64A + hll-t MLE + 密集字符串存储 + 类型/合法性校验）。
- `internal/store/base.go`/`cleanup.go`/`dump_restore.go`：删除独立 HLL 类型分支（HLL 即 string）。
- `internal/server/bitmap_commands.go`：arity 小写、PFMERGE 单参数、dirty 后置。
- `internal/server/handler_utils.go`：`INVALIDOBJ` 加入错误前缀白名单。

回归守卫：`internal/store/hll_audit_fixes_test.go`（7 项 TestHLLAudit_Store_*）+ `internal/server/hll_audit_fixes_test.go`（4 项 TestHLLAudit_Server_*）+ `hyperloglog_helper_test.go`（寄存器往返/估计逐值/解析 3 项）。

## 差分汇总

| 探针 | 用例 | 修复前不一致 | 修复后不一致 |
|---|---|---|---|
| `hll_probe.py` | 38 | 25 | 7（全部已声明偏差） |
| 大基数逐值对照（n=1..100000，含 PFMERGE/多键） | 15 | 多处（含 3 处崩溃） | **0** |

### 修复后剩余 7 项逐项定性

1. `arity` 中 `PFINFO` 段：Redis 无 PFINFO（unknown command），BoltDB 为扩展 → 声明偏差。
2. `get-hll-interop`：GET 长度 12304（密集）vs 27（稀疏）→ 编码声明偏差。
3. `append-hll`：STRLEN 12307 vs 24（编码长度差），**INVALIDOBJ 错误文案已一致**。
4. `getset-hll`：GET blob 字节不同（密集 vs 稀疏），WRONGTYPE 行为一致 → 编码声明偏差。
5. `pfinfo-missing` / `pfinfo-basic` / `pfinfo-on-string`：PFINFO 扩展 → 声明偏差。
