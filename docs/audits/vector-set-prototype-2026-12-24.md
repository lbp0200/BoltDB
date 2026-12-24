# B5：Vector Set 原型（V* 命令族，O(N) 精确检索）（2026-12-24）

按方案 `docs/plans/vector-set-prototype.md` 实施阶段 1：**12 个 Vector Set 命令端到端可用 +
O(N) 精确余弦检索 + 量化真实生效 + 属性/FILTER + DUMP/RESTORE + 复制**。
**不做 HNSW，不宣称生产级向量检索**（阶段 2 后续立项）。

## Redis 语义基线（源码 `modules/vector-sets` + 本机 8.2.1 实测）

- 类型 `vectorset`；12 命令（VADD/VREM/VSIM/VDIM/VCARD/VEMB/VLINKS/VINFO/VSETATTR/
  VGETATTR/VRANDMEMBER/VISMEMBER）。
- 量化：默认 Q8（int8，scale=max_abs/127，q=floor(v/scale+0.5) clamp[-127,127]）、
  BIN（符号 ±1）、NOQUANT（原始 FP32）。
- `VALUES <dim> <v1>...<vn>`（**必须带 dim 前缀**，实测不带则报错）；
  `FP32 <binary_blob>`（dim=len/4）；`ELE <element>`。
- 距离：余弦相似度映射 [0,1]（同向=1、正交=0.5）。**查询向量也量化**——
  相同向量 VSIM score=1（实测）。
- 属性 JSON + `FILTER '.field == v'` 等表达式。

## 实现

### store 层（`internal/store/vector_set.go`）

- `KeyTypeVectorSet = "VECTORSET"`，`TYPE` → `vectorset`（base.go 映射 + del.go 清理）。
- 键空间 `VSET|<len>|<key>|meta / e|<element> / a|<element>`。
- 量化：`quantizeVector`（Q8/BIN/NOQUANT）+ `dequantize` + `rawBytes`（VEMB RAW）。
- 检索：`VSim` O(N) 全量扫描 + 余弦排序；`quantizeQuery` 对查询向量按集合量化类型做
  "量化→反量化"（对齐 Redis 相同向量 score=1）。
- 属性 + `vectorFilterMatch`（`.field ==/!=/>/</>=/<=` + AND/OR）。
- 写操作全部走 `retryUpdate`（managed DB）+ `encodePropagateCommand` 传播帧
  （初版误用 `db.Update` 致 panic，已修正）。
- RDB 辅助：`VectorSetRDBEntries`/`LoadVectorSetEntry`（FULLRESYNC 用）。

### server 层（`internal/server/vector_commands.go`）

12 命令 handler + dispatchVector + registry（command_info.go）+ ACL catalog
（`overrideBoltOnlyACLMeta` 注册 `@vectorset` 类别）+ `writeCommandSet`/`allDispatchCommands`
（复制传播必需，漏加会致 replica 收不到 + 启动一致性检查 FTL）。

### 序列化 / 复制

- `dump_restore.go` 类型 17（`dumpVectorSetValue`/`restoreVectorSetValue`，复用 B4 深度校验）。
- `write_command.go` `writeCmdVector`：VADD/VREM/VSETATTR 复制重放。
- `replication/rdb.go` `WriteVectorSetKeyValueWithTTL`（FULLRESYNC 序列化）+
  `rdb_loader.go` case 17（反序列化）。

## 验证

- **本机端到端**：12 命令全部工作；VADD/VDIM/VCARD/VISMEMBER/VEMB(量化值+RAW)/
  VSIM(WITHSCORES/COUNT/EPSILON/ELE/FILTER)/VSETATTR/VGETATTR/VINFO/VREM/VRANDMEMBER/
  VLINKS/TYPE 符合预期。
- **与 Redis 8.2.1 差分**：VSIM 相同向量 score=1 ✓、排序正确 ✓、FILTER 命中/不命中 ✓、
  VDIM/VCARD/VISMEMBER/TYPE/VGETATTR ✓。
- **复制**：live-push（REPLLOG_ 帧）与 FULLRESYNC（RDB 快照）均验证
  （master VADD→replica VCARD/VDIM/属性/VSIM 一致）。
- **测试**：server 6 测试（BasicCommands/EmbAndQuantization/Sim/AttrAndFilter/
  InfoRemRand/DumpRestore）+ 集成 `TestVectorReplication`，118 `-race` 全 PASS。

## 已声明偏差

1. **O(N) 精确检索**：无 HNSW，`VSIM` 全量扫描，不宣称生产级向量检索。
2. **VLINKS/VINFO 的 HNSW 字段为占位**：`VLINKS` 返回空数组；`VINFO` 的
   `hnsw-m/max-level/vset-uid` 为占位值，不伪造图连接。
3. **量化/距离分数的浮点细节**：Q8 量化值与距离分数与 Redis 存在浮点精度级差异
   （小数点后第 7-8 位），**排序语义一致**；相同向量 score=1 已对齐。
4. **同分元素 tie-break**：同向量同分元素的返回顺序按元素名字典序（Redis 内部顺序不同）。
5. **VEMB RAW 格式**：返回原始量化字节（scale+int8），与 Redis 的
   `[quant-type, raw, dequantized...]` 复合格式不同（原型简化）。
6. **EF/M/FILTER-EF/CAS**：接受但无索引效果（原型无 HNSW）；`TRUTH` 语义天然成立（暴力精确）。

## 交付物

- `internal/store/vector_set.go`、`base.go`、`del.go`、`dump_restore.go`、`write_command.go`
- `internal/server/vector_commands.go`、`command_info.go`、`handler_dispatch.go`、
  `acl_catalog.go`、`replication_helper.go`
- `internal/replication/rdb.go`、`rdb_loader.go`
- 测试：`internal/server/vector_commands_test.go`、`cmd/integration/vector_replication_test.go`
- 方案：`docs/plans/vector-set-prototype.md`，本报告
