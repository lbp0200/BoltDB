# B5 执行方案：Vector Set（V* 命令族）

> 登记：backlog `docs/plans/backlog-by-demand.md` B5（P2 预研/原型）。
> 本文是**执行方案**（未实施）。规划日期 2026-12-24，基线 HEAD `afff3df`。
> **核心纪律**：阶段 1 只做 **O(N) 精确检索原型**，未做 HNSW 前**不宣称生产级向量检索**。

## 1. Redis Vector Set 语义基线（源码 `modules/vector-sets` + 本机 8.2.1 实测）

### 1.1 数据类型

`TYPE <key>` → `vectorset`（Redis 8.x 新类型）。每元素 = 一个定维向量 + 可选 JSON 属性。

### 1.2 命令集（12 个）

| 命令 | arity | 语义 |
|---|---|---|
| `VADD` | -1 | 添加/更新元素向量；`[REDUCE dim] {FP32\|VALUES} v element [CAS] [NOQUANT\|BIN\|Q8] [EF n] [SETATTR json] [M n]` |
| `VREM` | -2 | 删除元素（可多元素） |
| `VSIM` | -3 | 相似度检索；`{ELE\|FP32\|VALUES} v_or_elem [WITHSCORES] [WITHATTRIBS] [COUNT n] [EPSILON d] [EF n] [FILTER expr] [FILTER-EF n] [TRUTH]` |
| `VDIM` | 2 | 向量维度 |
| `VCARD` | 2 | 元素数 |
| `VEMB` | -3 | 返回元素向量（量化后值，有量化误差）；`[RAW]` 返回原始量化字节 |
| `VLINKS` | -3 | HNSW 图中该元素各层邻居 |
| `VINFO` | 2 | 元数据（quant-type/vector-dim/size/hnsw-m/max-level/attributes-count/...） |
| `VSETATTR` | 4 | 设置/清除元素 JSON 属性 |
| `VGETATTR` | 3 | 读元素 JSON 属性 |
| `VRANDMEMBER` | -2 | 随机元素（可多） |
| `VISMEMBER` | -1 | 元素是否存在（1/0） |

### 1.3 量化（quant_type）

- `Q8`（**默认**，int8 每维）：`VINFO quant-type` = `int8`；`VEMB` 返回量化后近似值
  （实测 `0.1 → 0.09921260178089142`）。
- `BIN`：二进制向量（每维 0/1）。
- `NOQUANT`：不量化（存原始 FP32）。

### 1.4 距离度量：余弦相似度

`VSIM ... WITHSCORES` 返回 `[0,1]` 分数：同向=1、正交=0.5、反向=0。
实测：`(1,0)` 对 `(1,0)`=1、`(1,0.01)`=0.99997、`(0,1)`=0.5。

### 1.5 属性与 FILTER

- `VSETATTR`/`VADD ... SETATTR` 关联 JSON 属性；`VGETATTR` 读取。
- `VSIM ... FILTER '<expr>'` 按属性过滤（实测 `.tag == "a"` 命中）。

### 1.6 HNSW 索引

`VLINKS` 返回各层邻居、`VINFO` 含 `hnsw-m`（默认 16）/`max-level` 等——**阶段 1 不做**。

## 2. BoltDB 现状

- 无 `vectorset` 类型，无 `V*` 命令；`TYPE` 无该值。
- 键空间前缀模式可复用（`KeyType*` 字符串 + 长度定界键空间）。
- 命令注册（`command_info.go` registry + dispatch）与 ACL catalog（`acl_command_metadata_generated.go`）
  均需新增 `V*` 条目。

## 3. 分阶段实施

### 阶段 1：O(N) 精确检索原型（本方案范围）

**目标**：12 命令端到端可用，检索为**全量扫描 + 余弦相似度精确排序**，O(N)。
**不做**：HNSW 索引、近似召回、召回率/延迟对标。

### 阶段 2（后续独立立项）：HNSW 索引 + 量化/召回率/延迟兼容

持久化 HNSW 图、`VLINKS`/`VINFO` 真实图字段、召回率与延迟对标。
**未立项前不宣称支持**。

## 4. 阶段 1 数据类型与存储设计

### 4.1 键空间（BadgerDB）

```
VSET|<len(key)>|<key>|meta            → 元数据（dim、quant_type、元素数、attr 计数）
VSET|<len(key)>|<key>|e|<element>     → 向量编码（按 quant_type）+ 可选原始 FP32
VSET|<len(key)>|<key>|a|<element>     → 属性 JSON（可选）
```

- `TYPEOF` 类型注册 `KeyTypeVectorSet = "VECTORSET"`（`TYPE` 返回 `vectorset`）。
- 维度一致性：同 key 所有元素维度必须等于 meta.dim（首次 VADD 确定）。
- 量化：默认 Q8（int8/维）；NOQUANT 存 FP32；BIN 存位打包。
- `VEMB` 按存储的量化值返回（对齐 Redis 量化误差）；`VEMB RAW` 返回原始量化字节。

### 4.2 检索（O(N)）

`VSIM`：遍历该 key 全部元素 → 计算余弦相似度 → 可选 `FILTER` 过滤 → 按分数降序
取 `COUNT`（默认全量）；`WITHSCORES` 附分数、`WITHATTRIBS` 附属性、`EPSILON` 阈值过滤。
**O(N)**，单 key 元素规模上限需在文档声明（建议原型 ≤ 数万元素）。

## 5. 序列化 / 复制 / DUMP-RESTORE

- 新增 RDB 扩展类型码（如 `17` = VECTORSET）：meta（dim、quant_type、attr 计数）+
  逐元素（名字 + 量化向量字节 + 可选属性 JSON）。
- `Dump`/`Restore` 自回环；复制经既有 `REPLLOG_` 写路径（VADD/VREM/VSETATTR 为写命令，
  按命令帧复制，复制侧重放等价于客户端执行——**无需传 HNSW 状态**，因为原型无图）。
- `restoreValueByType` 增加 `case 17`，复用 B4 的深度校验（集合声明长度 ≤ 剩余字节）。

## 6. 命令实现要点（阶段 1）

| 命令 | 原型实现 | 备注 |
|---|---|---|
| VADD | 全语法（REDUCE/CAS/EF/M 接受；量化 NOQUANT/BIN/Q8 真实生效；SETATTR 内联） | EF/M 接受但无图可忽略（声明） |
| VSIM | O(N) 余弦 + WITHSCORES/WITHATTRIBS/COUNT/EPSILON/FILTER | EF/FILTER-EF/TRUTH 接受（TRUTH=精确本就成立） |
| VEMB | 返回量化值；RAW 返回量化字节 | 对齐量化误差 |
| VCARD/VDIM/VISMEMBER/VREM/VRANDMEMBER | 直接读 meta/元素 | VRANDMEMBER 用 math/rand/v2 |
| VSETATTR/VGETATTR | 属性 JSON 读写 | FILTER 依赖属性 |
| VINFO | 返回 quant-type/vector-dim/size/attributes-count；HNSW 字段（hnsw-m/max-level/vset-uid 等）返回**占位**并声明 | 原型无图 |
| VLINKS | **占位**：返回空/简化结构并声明（无 HNSW 图） | 不伪造图连接 |

- 错误语义对齐实测：不存在 key 的 `VCARD`=0、`VDIM`/`VEMB` 报 `ERR key does not exist`、
  非法 vector specification 报 `ERR invalid vector specification`、维度不符报错。
- RESP shape：`VSIM` 返回数组（WITHSCORES 为扁平 [elem,score,...]）、`VINFO` 为扁平键值数组、
  `VGETATTR` 为 JSON bulk/nil——需进 RESP Shape Contract Suite。

## 7. 测试与差分

- **pre-fix**：V* 命令报 unknown command。
- **post-fix**：12 命令各自语义测试（添加/维度/基数/成员/删除/属性/检索/量化误差/RAW）。
- **本机 Redis 8.2.1 差分**：VADD/VSIM(WITHSCORES/COUNT/EPSILON/FILTER)/VEMB(含 RAW)/
  VSETATTR/VGETATTR/VCARD/VDIM/VISMEMBER/VRANDMEMBER/VINFO/VREM 的输出与错误文案逐场景对齐
  （VLINKS/VINFO 的 HNSW 字段为声明偏差）。
- 复制：VADD→VSIM 在 replica 可见（传播一致）。
- 全量 118 `-race -p=1` + 静态门禁 + RESP Shape。

## 8. 边界声明（必须写入文档与 compatibility.md）

1. **O(N) 精确检索**：阶段 1 无 HNSW，`VSIM` 为全量扫描，**不宣称生产级向量检索**；
   单 key 元素规模上限需声明。
2. **VLINKS/VINFO 的 HNSW 字段为占位**：原型无图，不伪造连接；`EF`/`M`/`FILTER-EF`
   接受但不产生索引效果。
3. **量化真实生效**（Q8/BIN/NOQUANT），`VEMB` 量化误差对齐 Redis。
4. **FILTER 为表达式子集**（`.field` 比较 + 逻辑组合），不宣称完整 Redis 表达式语法。
5. **TRUTH 选项**：原型检索本就精确（O(N) 暴力），TRUTH 语义天然成立。

## 9. 交付物（实施时）

- `internal/store/vector_set.go`：类型、量化、余弦检索、属性、序列化。
- `internal/server/vector_commands.go`：12 命令 handler + dispatch + registry + ACL catalog。
- RDB：`dump_restore.go` 类型 17 + B4 深度校验复用。
- 测试：`internal/server/vector_commands_test.go`、复制测试、RESP shape、差分脚本。
- 报告：`docs/audits/vector-set-prototype-2026-12-24.md`；更新 TODO/backlog/compatibility。

## 10. 验收标准

- 12 命令端到端可用，语义与 Redis 8.2.1 差分对齐（除声明的 HNSW 占位字段）。
- `VSIM` 精确检索正确（余弦相似度排序、WITHSCORES/COUNT/EPSILON/FILTER）。
- 量化（Q8/BIN/NOQUANT）与 `VEMB` 量化误差对齐。
- DUMP/RESTORE 自回环 + 复制传播一致。
- 全量 118 + 静态门禁全绿；文档明确 O(N) 边界，**不宣称生产级向量检索**。
