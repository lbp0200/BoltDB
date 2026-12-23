# Bitmap 类型代码审计（2026-12-23）

## 范围与方法

- **范围**：`internal/store/string.go` 的 bitmap/位级与范围操作（`StrLen`/`GetRange`/`SetRange`/`GetBit`/`SetBit`/`BitCount`/`BitCountWithUnit`/`BitOp`/`BitPos`/`BitPosWithUnit`/`BitField` 及 `bitFieldExtract`/`bitFieldWrite`/`bitFieldGetBit`/`bitFieldSetBit`/`parseBitFieldType`/`parseBitFieldOperations`/`bitFieldIncrApply`/`bitFieldBounds`），server `internal/server/bitmap_commands.go`（SETBIT/GETBIT/BITCOUNT/BITPOS/BITOP/BITFIELD/BITFIELD_RO/BITLEN）。
- **方法**：全量静态阅读 + Redis 8.2.1（本机 unix-socket 探针）vs BoltDB（`-addr=127.0.0.1:16399` 独立实例）逐用例差分，含原始字节（`$'\xNN'`）、RESP 形态、exists/strlen 副作用、SAVE 重启、DUMP/RESTORE。
- **前置状态**：bitmap 家族已在 string 审计（`string-code-audit-2026-12-20.md` ST-01~ST-09）修过 20 项（压缩魔数碰撞、异类型覆盖、TTL 保留、BITFIELD 位序 MSB-first、BITPOS/BITCOUNT 边界、SETBIT/GETBIT/BITOP 校验、BITFIELD 回复形态数组），并有 `string_audit_fixes_test.go` + `mutation_kill_phase*` 大量守卫。本次为**增量深度审计**，验证既有修复 + 探测未覆盖边界。

## 修复项（3 项，均 P1，Redis 8.2.1 差分实测驱动）

### BM-01 BITFIELD 不支持 `#` 偏移（按类型宽度索引）

- **位置**：`string.go` `parseBitFieldOperations` 的 `parseOffset`——只接受数字 offset，未实现 `#N` 前缀。
- **现象**：`BITFIELD k GET u8 #1` 在 Redis 返回第二字节值，BoltDB 报 `ERR bit offset is not an integer or out of range`。
- **Redis 语义**：`#N` = 第 N 个类型宽度偏移（offset = N × bits）。实测 `SET mykey foobar`：`u8 #1`=111('o')、`u16 #1`=28514、`u4 #3`=15；`#-1`/`#abc` 报错。
- **修复**：`parseOffset` 支持 `#` 前缀，`idx × int64(bits)`，负/非数字索引报错。
- **守卫**：`TestBitmapAudit_HashOffset`（pre-fix 红 → post-fix 绿）。

### BM-02 OVERFLOW FAIL 未应用于 SET 子命令

- **位置**：`string.go` `BitField` 的 `bitFieldSet` 分支——`bitFieldWrite` 直接截断写入，未做 OVERFLOW FAIL 判定（仅 INCRBY 有 `bitFieldIncrApply` 处理）。
- **现象**：`BITFIELD k OVERFLOW FAIL SET u8 0 300` Redis 返回 nil 元素且不写入，BoltDB 返回 0 且截断写入（300 & 0xFF = 44）。
- **修复**：SET 前判定 `op.overflow == "FAIL"` 且值超 `[lo,hi]` → 跳写入、回报 nil、继续后续操作。
- **守卫**：`TestBitmapAudit_OverflowFailSet`（pre-fix 红 → post-fix 绿）。

### BM-03 missing 键上 BITFIELD 全被 OVERFLOW FAIL 跳过时不创建键

- **位置**：`string.go` `BitField`——`modified=false`（全被 FAIL 跳过）时直接 `return nil`，不写库。
- **现象**：missing 键上 `BITFIELD mk OVERFLOW FAIL SET u8 0 300` Redis **创建零填充键**（exists=1, strlen=覆盖长度），BoltDB 不创建（exists=0）。INCRBY FAIL 同样受影响（pre-existing）。
- **Redis 语义**：含写操作（含被 FAIL 跳过）的 BITFIELD 对 missing 键总是创建键——全部 FAIL 时返回覆盖最大偏移的零填充串；已存在键且全 FAIL 则保持原值。实测 `set u8 0 300 set u8 16 300` 全 FAIL → strlen=3。
- **修复**：跟踪 `writeAttempted`（含被 FAIL 跳过的写）与 `maxNeed`（最大覆盖长度）；`!modified && !live && writeAttempted && maxNeed>0` 时创建 `make([]byte, maxNeed)` 零串。
- **守卫**：`TestBitmapAudit_MissingKeyAllFailCreatesKey`（pre-fix 红 → post-fix 绿）。

## 差分验证通过项（无需修改）

以下用例 BoltDB 与 Redis 8.2.1 完全一致（既有 ST-* 修复质量良好）：

- **BITFIELD `#` 偏移全矩阵**：u8/u16/u4/i8 × #0/#1/#2/#3、SET/INCRBY `#`、错误（`#-1`/`#abc`）。
- **OVERFLOW 三模式**：WRAP（INCRBY 300→44、SET 300→截断）、SAT（INCRBY 300→255）、FAIL（INCRBY/SET 超范围→nil）；i8 上下溢、u8 下溢（INCRBY -1→255）。
- **BITPOS**：全 0（pos1=-1、pos0=0）、全 1（pos0=24、pos0+end=-1、pos0 start 超界=-1、pos1=0）、BIT 单位、缺失键、空串。
- **BITCOUNT**：全串/range/BIT 单位/start>end=0/负索引/越界=0。
- **GETRANGE**：正常/负索引/start>end=空/越界=空/end 截断。
- **SETRANGE**：越界补零扩长/offset 0 覆盖/空 value 不扩长不创建。
- **APPEND/STRLEN/SETBIT/GETBIT**：常规与边界。
- **BITOP**：AND/OR/XOR/NOT（不同长度源、零填充）、全空源→dest 删除返回 0。
- **类型交互（ST-02）**：hash 键上 SETBIT/GETBIT/BITCOUNT/BITPOS/BITFIELD/SETRANGE/APPEND/STRLEN 全部 WRONGTYPE，不破坏容器。
- **TTL 保留（ST-04）**：SETBIT 后 TTL 保留（expire 100 → setbit → ttl>0）。
- **持久化**：SETBIT（含 100000 大偏移稀疏扩长 12501 字节）/BITFIELD/SETRANGE/APPEND 后 SAVE 重启，位值/bitfield/长度/TTL 全部恢复。
- **DUMP/RESTORE**：单字节位、大偏移位、bitfield 多字段，python 原始字节往返全部恢复（`getbit dk2 3=1`、`bf_r get u8 0=100`、strlen 12501）。

## 复制与 RESP 形态

- **复制传播**：SetBit/SetRange/BitOp/BitField 经 `retryUpdate` + `encodePropagateCommand`（SETBIT/SETRANGE/BITOP/BITFIELD 原样参数），`#` 偏移在 store 解析后解析为数值 offset 传播，从侧重放一致。
- **RESP 形态**：BITFIELD/BITFIELD_RO 恒为数组（`bitFieldReply`），元素为整数或 OVERFLOW FAIL 的 nil bulk（RESP2 `$-1`/RESP3 `_`）；单操作亦为数组（ST-07 已修）。BITPOS/BITCOUNT/SETBIT/GETBIT/BITOP/SETRANGE/APPEND/STRLEN 返回整数。

## 结论

bitmap 家族在 string 审计（ST-01~ST-09）基础上质量良好；本次增量审计新发现 **3 项 P1**（`#` 偏移缺失、OVERFLOW FAIL 未覆盖 SET、missing 键全 FAIL 不建键），均 Redis 8.2.1 差分实测驱动、pre-fix 判别测试全红 → post-fix 全绿。其余命令/边界/类型交互/TTL/持久化/DUMP/RESTORE/复制/RESP 形态与 Redis 8.2.1 完全一致。

## 回归守卫

- `internal/store/bitmap_audit_fixes_test.go`：`TestBitmapAudit_HashOffset`（BM-01）、`TestBitmapAudit_OverflowFailSet`（BM-02）、`TestBitmapAudit_MissingKeyAllFailCreatesKey`（BM-03）。
- 既有：`string_audit_fixes_test.go`（ST-*）、`mutation_kill_phase*`、`cmd/integration/string_bit_test.go`。
- 判别：pre-fix（`d418bfa`）3 守卫全红；post-fix 3 守卫全绿。
