# ACL 命令元数据差分审计（2026-12-23）

> 第三波「元数据差分」收口。基线：本机 Redis 8.2.1（无模块）vs BoltDB（`/tmp/boltDB-probe`，
> 本机运行探针，非 2.16 测试）。方法：`COMMAND GETKEYS` 语料差分 + `ACL CAT` 类别差分 +
> 关键命令 `ACL DRYRUN` 语义探针。守卫：`TestHandleCommandGetKeysACLCatalog`（server）。

## 1. 根因与修复

**根因**：`COMMAND GETKEYS` 原走遗留 `cmdInfo`（`firstKey/lastKey/step`），与 ACL 鉴权所用的
唯一命令目录（`acl_catalog.go` 的 `keyRequirements` + 动态提取器）**脱节**——违背设计 §4.4
「唯一命令目录」原则。导致 GETKEYS 漏报 STORE 目标、多源键、STREAMS 键、子命令 key。

**修复**（`internal/server/command_info.go`）：`COMMAND GETKEYS` 改用
`getACLCatalog().resolveACLLeaf` + `keyRequirements`，与 ACL 鉴权共用同一 key 提取路径
（含 `extractSortKeys`/`extractXReadKeys`/`extractMigrateKeys`/`extractSetKeys`/
`extractBitfieldKeys`/`extractJSONMGetKeys` 与 KeyNum/Keyword 规格）。无 key 返回
`ERR The command has no key arguments`，未知命令返回 `ERR Invalid command specified`（与 Redis 一致）。

## 2. 修复前后差分（85 命令语料）

| 指标 | 修复前 | 修复后 |
|---|---|---|
| GETKEYS 匹配 | 65 | 77 |
| 真实差异 | 11 | 0（剩余 6 为声明差异，见 §3） |
| BoltDB 误报 no-key | 11 | 0（剩余 4 双方一致报错） |

**修复的真实缺陷**（GETKEYS 漏 key，旧实现下回归测试变红）：

| 命令 | 修复前 BoltDB | Redis / 修复后 |
|---|---|---|
| `ZINTERSTORE d 2 a b` | `[d]` | `[d,a,b]` |
| `ZUNIONSTORE d 2 a b` | `[d]` | `[d,a,b]` |
| `GEORADIUS g 1 2 1 km STORE d` | `[g]` | `[g,d]` |
| `GEORADIUS ... STOREDIST d` | `[g]` | `[g,d]` |
| `SORT l STORE d` | `[l]` | `[l,d]` |
| `XREAD ... STREAMS a b c ...` | no-key 错误 | `[a,b,c]` |
| `XREADGROUP ... STREAMS a b c ...` | no-key 错误 | `[a,b,c]` |
| `LMPOP 2 a b LEFT` / `ZMPOP 2 a b MIN` | no-key 错误 | `[a,b]` |
| `OBJECT ENCODING k` / `MEMORY USAGE k` | no-key 错误 | `[k]` |
| `XINFO STREAM s` / `XGROUP CREATE s g 0` | no-key 错误 | `[s]` |

边界复核（修复后全部正确）：`TS.MADD t 1 v1 t2 2 v2`→`[t,t2]`（三元组 step=3）；
`XREAD` 3+ 流→全部流键；`ZINTERSTORE ... WEIGHTS`→`[d,a,b]`；`SORT BY/GET STORE`→`[l,dest]`；
`LMPOP ... COUNT`→`[a,b]`；`JSON.MGET a b c $`→`[a,b,c]`。

## 3. 声明差异（非缺陷，记入 compatibility.md）

1. **JSON/TimeSeries 内置**：Redis 8.2.1 无 RedisJSON/RedisTimeSeries 模块时对 `JSON.*`/`TS.*`
   报 `ERR Invalid command specified`；BoltDB 内置实现，GETKEYS 正常返回 key。`ACL CAT` 同理：
   BoltDB 多出 `json`/`timeseries` 两类（Redis 无模块时不存在）；Redis 的全部类别 BoltDB 均覆盖
   （redis-only 为空）。
2. **SORT BY/GET 派生 key 不做 ACL 检查**：Redis 8.2.1 实测 `COMMAND GETKEYS SORT l BY w_* GET d_*`
   仅返回 `[l]`（不含 `w_*`/`d_*` 派生键）；`ACL DRYRUN` 对 `~l` 用户执行 `SORT l BY w_* GET d_*`
   返回 OK（派生键不校验），仅 `STORE` 目标校验。BoltDB `extractSortKeys` 与之一致（源键读 +
   STORE 写，BY/GET 派生键不校验）——**这是 Redis 自身的已知限制，BoltDB 对齐而非修复**。
3. **TS.MRANGE/TS.MGET/TS.MREVRANGE/TS.QUERYINDEX 过滤派生 key**：键由 `FILTER` 运行时匹配得出，
   无位置化 key 规格，GETKEYS 返回 no-key（BoltDB `setMeta(..., nil)`）。Redis TimeSeries 同样
   无法对 FILTER 命令给出位置化 GETKEYS。
4. **variable_flags 命令**：`SET`（GET 选项决定读）、`BITFIELD`（GET/SET/INCRBY 决定读写）已由
   `extractSetKeys`/`extractBitfieldKeys` 按操作动态判定读写，与 Redis 语义一致。

## 4. 守卫与验证

- `TestHandleCommandGetKeysACLCatalog`（`internal/server/command_info_test.go`）：覆盖上述全部
  修复点 + 无 key/未知命令错误形态；遗留实现下变红（判别有效）。
- 既有 `TestHandleCommandGetKeys`（DEL/SET/PING/未知命令）保持兼容。
- 118 server 包 `-race` 全绿；全量门禁见提交记录。