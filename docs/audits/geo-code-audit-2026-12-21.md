# GEO 类型实现审核报告

- **日期**: 2026-12-21
- **审核对象**: `main` @ `221629f`（set 审核修复后）
- **方法**: 全量静态阅读（`internal/store/geospatial.go` 1275 行、`internal/server/geo_commands.go` 962 行，以及 write_command 重放/queued_commands/zset 交叉路径）+ Redis 8.2.1 差分实测（本机 16379 vs BoltDB 16388，探针 `/tmp/geo_probe.py` 74 用例 × RESP2/RESP3）
- **差分环境复现**:
  ```bash
  redis-server --port 16379 --dir /tmp/redis-probe --save '' --appendonly no --daemonize yes
  /tmp/boltdb-audit -addr 127.0.0.1:16388 -dir /tmp/bolt-audit-set -log-level error   # go build -o /tmp/boltdb-audit ./cmd/boltDB/
  python3 /tmp/geo_probe.py && python3 /tmp/geo_probe.py --resp3
  ```

## 结论摘要

共确认 **17 项**问题：**P0×5**（搜索结果不按距离排序、COUNT 取错成员集、STORE 空结果不清 dest、STORE 覆盖时 merge 而非 replace、STORE 异类型 dest 报 WRONGTYPE），**P1×10**（GEODIST 缺失成员报错而非 nil、GEOPOS 缺失成员 RESP2 形态、RESP3 坐标 Double、GEOADD 尾随参数静默忽略、NX+XX 文案、坐标错误文案、小写 arity/阈值、未知选项文案、COUNT 文案、BYBOX 负值文案），**P2×2**（FROMMEMBER 缺失文案、GEOSEARCHSTORE WITH* 文案）。

根因：geo 搜索路径（`geoRadiusInTxn`/`geoBoxInTxn`）只做半径过滤、不做排序/选数，`ASC/DESC` 在 handler 被解析后直接丢弃；STORE 变体复用 `zAddMembersInTxn`（追加语义）而非 zset 家族的 replace 语义（`zStoreReplaceFromMembers`）。

## 背景：GEO 存储

GEO 键复用 zset 存储（`TYPE_` = zset，score = 52-bit WGS84/Web-Mercator geohash），`Z*` 命令可直接操作 GEO 键（与 Redis 一致，v8.61.0 zset 审核已统一）。本报告只覆盖 GEO* 命令面。

---

## P0 — 结果正确性

### GEO-01 搜索结果不按距离排序（ASC/DESC 被丢弃）

- **位置**: `parseGeoRadiusOptions`/`parseGeoSearchArgs`（`case "ASC", "DESC": i++` 直接跳过）；`geoRadiusInTxn`/`geoBoxInTxn` 返回 geohash 扫描序
- **现象**（探针 `georadius-order`/`geosearch-fromlonlat`，6 成员 Sicily 数据集，`GEORADIUS sicily 15 37 1000 km ASC`）:
  | 命令 | Redis 8.2.1 | BoltDB（修复前） |
  |---|---|---|
  | `GEORADIUS ... ASC` | `[Catania, Siracusa-ok, Palermo, Agrigento, Napoli, Cagliari]`（距离升序） | `[Cagliari, Agrigento, Palermo, ...]`（geohash 序） |
  | `GEOSEARCH ... ASC` | 距离升序 | geohash 序 |
  | `GEOSEARCH ... BYBOX ... ASC` | 距离升序 | geohash 序 |
- **修复**: options 增加 `Asc`/`Desc`；`finalizeGeoResults`（store 层共享）：`asc || desc || (count>0 && !any)` 时按 `DistM`（原始米距）稳定排序（平手按成员名），`desc` 排序后反转。

### GEO-02 COUNT（无 ANY）取 geohash 序前 N 而非最近 N

- **位置**: 同上（in-txn 收集时按扫描序提前 break 到 count）
- **现象**: `GEORADIUS sicily 15 37 1000 km COUNT 2` → Redis `[Catania, Siracusa-ok]`（最近 2 个）；BoltDB `[Cagliari, Agrigento]`（geohash 序前 2 个）。`GEORADIUS ... STORE`/`GEOSEARCHSTORE ... COUNT n` 存入的成员集同样错误。
- **修复**: `finalizeGeoResults` 先排序再裁剪；`ANY` 保持扫描序仅裁剪（Redis 语义）。

### GEO-03 STORE/GEOSEARCHSTORE 空结果不清除已有 dest

- **位置**: `GeoSearchStore`（`len(results)==0 → return nil`，不碰 dest）
- **现象**: dest 已有 3 成员后 `GEORADIUS ... 1 m STORE dest` → Redis `EXISTS dest=0/TYPE none`；BoltDB `EXISTS=1/TYPE zset`（旧内容残留）。
- **修复**: `geoStoreReplaceInTxn`：空结果也走「清扫 dest → 整键删除」。

### GEO-04 STORE 覆盖已有 dest 时 merge 而非 replace

- **位置**: `GeoSearchStore` 用 `zAddMembersInTxn`（追加）；dst==src 时迭代读与写入交错
- **现象**: `GEOSEARCHSTORE sicily sicily ... 200 km`（6 成员、结果 3）→ Redis `ZCARD sicily=3`（覆盖）；BoltDB `ZCARD=6`（合并）。非空结果覆盖旧 dest 时旧成员也残留。
- **修复**: `geoStoreReplaceInTxn`：先读后写（badger 事务内删除缓冲不影响迭代器）——任意类型清扫 + `zSetDelInTxn` + 重写；提交后 `markZSetDirty(dst)`。

### GEO-05 STORE 到异类型 dest 报 WRONGTYPE（Redis 无条件覆盖）

- **位置**: 同上（zAddMembersInTxn 的类型检查）
- **现象**: `SET str v; GEORADIUS sicily ... STORE str` → Redis 返回 3 且 `TYPE str=zset`；BoltDB `WRONGTYPE` 且 str 不变。
- **修复**: `geoStoreReplaceInTxn` 先 `purgeContainerDataInTxn`（任意类型，活/死）再重建。

---

## P1 — 语义 / 形态

### GEO-06 GEODIST 缺失键/成员报错而非 nil

- **现象**: `GEODIST sicily nope Palermo` → Redis nil bulk；BoltDB `ERR member not found: nope`（RESP3 应为 Null）。过期键同理。
- **修复**: `GeoDist` 三态签名 `(float64, bool, error)`；handler `!found → nilBulkString(respVersion)`。

### GEO-07 GEOPOS 缺失成员 RESP2 回 nil bulk（Redis 回空数组）

- **现象**: `GEOPOS sicily nope` → Redis `[[]]`（空数组元素）；BoltDB `[nil]`。RESP3 两侧均为 Null ✓。
- **修复**: RESP2 空数组元素 `&proto.NestedArray{}`；RESP3 保持 Null。

### GEO-08 RESP3 坐标应为 Double（GEOPOS/WITHCOORD）

- **现象**: RESP3 `GEOPOS`/`GEOSEARCH WITHCOORD` → Redis 坐标为 `,` Double；BoltDB 为 bulk string（go-redis 解析为 float64 vs string，客户端类型断言失败）。
- **修复**: `geoCoordPair`（respVersion==3 → `proto.Double`）用于 GEOPOS 与两处 WITHCOORD 回复。

### GEO-09 GEOADD 尾随参数静默忽略

- **现象**: `GEOADD k 13.3 38.1 m extra` → Redis `ERR syntax error`；BoltDB 返回 1（extra 被吞）。`13.3 38.1 m 15.0 37.5`（5 个尾参）同理返回 0。
- **修复**: 选项后剩余参数必须 ≥3 且为 3 的倍数，否则 syntax error；重放侧同样防御。

### GEO-10 GEOADD NX+XX 文案

- **现象**: Redis `ERR syntax error`；BoltDB `ERR XX and NX options at the same time are not compatible`。
- **修复**: 对齐 syntax error。

### GEO-11 坐标错误文案

- **现象**:
  | 输入 | Redis | BoltDB（修复前） |
  |---|---|---|
  | `GEOADD k 181 38 m` | `ERR invalid longitude,latitude pair 181.000000,38.000000` | `... 181,38`（原样回显） |
  | `GEOADD k abc 38 m` | `ERR value is not a valid float` | `invalid longitude,latitude pair abc,38` |
- **修复**: `parseGeoCoord` 逐参数解析（解析失败 → not a valid float；越界 → `%.6f` 格式 pair 消息）。

### GEO-12 arity 文案与阈值

- 全命令小写命令名（`geoadd`/`geodist`/`geopos`/`geohash`/`georadius`/`georadiusbymember`/`geosearch`/`geosearchstore`）。
- `GEOSEARCH k FROMLONLAT 15 37`（args=4）→ Redis `wrong number of arguments`；BoltDB `syntax error`。阈值：GEOSEARCH args<6、GEOSEARCHSTORE args<7 → arity。
- `GEOHASH key`（无成员）→ Redis 空数组；BoltDB arity 错误。`GEOPOS key` 同。GEODIST >4 参数 → arity。
- **修复**: 对齐阈值与文案。

### GEO-13 未知选项文案

- **现象**: `GEORADIUS ... FOO` → Redis `ERR syntax error`；BoltDB `ERR syntax error, unknown option 'FOO'`。STORE 选项在 GEOSEARCH 上同理。
- **修复**: 统一 `ERR syntax error`。

### GEO-14 COUNT 非整数文案

- **现象**: Redis `ERR value is not an integer or out of range`；BoltDB `ERR value is not an integer`。
- **修复**: 对齐（GEORADIUS/GEOSEARCH/GEOSEARCHSTORE 三处）。

### GEO-15 BYBOX 负宽高文案

- **现象**: `BYBOX -1 400 km` → Redis `ERR height or width cannot be negative`；BoltDB `ERR radius cannot be negative`。
- **修复**: `parseGeoBoxDimension`（BYRADIUS 保持 radius 文案）。

### GEO-16 FROMMEMBER/GEORADIUSBYMEMBER 缺失成员文案

- **现象**: Redis `ERR could not decode requested zset member`；BoltDB `could not decode query zset member`。
- **修复**: 对齐（3 处：GEOSEARCH/GEOSEARCHSTORE/GEORADIUSBYMEMBER）。

---

## P2 — 文案

### GEO-17 GEOSEARCHSTORE WITH* 选项文案

- **现象**: Redis `ERR GEOSEARCHSTORE is not compatible with WITHDIST, WITHHASH and WITHCOORD options`；BoltDB `syntax error, unknown option 'WITHCOORD'`。
- **修复**: 专用文案。

---

## 已声明偏差（不修）

| 项 | Redis 8.2.1 | BoltDB | 原因 |
|---|---|---|---|
| 距离/STOREDIST 分数精度 | x87 long double 算术 | float64 | 差异在 ~1e-13 相对量级（如 56.4412578701582 vs 56.441257870158054）；`GEODIST` 回复 `%.4f` 四舍五入后完全一致 |
| `GEOADD`/重放 `GEOADD` NX+XX 错误文案（store 重放侧） | — | `XX and NX options at the same time are not compatible` | 仅内部重放防御路径，主侧已拒绝；不影响客户端可见行为 |
| 未指定排序时的返回顺序 | 未保证 | geohash 扫描序 | Redis 同为非保证顺序（探针默认序两侧一致） |

---

## 修复状态（2026-12-21 实施）

全部 17 项已修复。回归守卫：`internal/store/geo_audit_fixes_test.go`（6 项）+
`internal/server/geo_audit_fixes_test.go`（5 项）；差分探针 74 用例（RESP2+RESP3）仅剩已声明偏差。

| 项 | 状态 | 修复要点 |
|---|---|---|
| GEO-01 | ✅ | `finalizeGeoResults`（Asc/Desc/Any 贯通 5 个搜索入口 + STORE） |
| GEO-02 | ✅ | COUNT 无 ANY 先排序后裁剪 |
| GEO-03 | ✅ | `geoStoreReplaceInTxn` 空结果删 dest |
| GEO-04 | ✅ | 覆盖语义（含 dst==src）；`markZSetDirty(dst)` |
| GEO-05 | ✅ | 异类型 dest `purgeContainerDataInTxn` 后重建 |
| GEO-06 | ✅ | `GeoDist` 三态；handler nil bulk/Null |
| GEO-07 | ✅ | GEOPOS RESP2 空数组元素 |
| GEO-08 | ✅ | `geoCoordPair` RESP3 Double（GEOPOS + WITHCOORD） |
| GEO-09 | ✅ | 尾随参数 3 倍数校验（+ 重放侧防御） |
| GEO-10 | ✅ | NX+XX → syntax error |
| GEO-11 | ✅ | 逐参数解析 + `%.6f` pair 文案 |
| GEO-12 | ✅ | 小写 arity + GEOSEARCH/GEOSEARCHSTORE 阈值 + GEOHASH/GEOPOS key-only |
| GEO-13 | ✅ | 未知选项 → 纯 syntax error |
| GEO-14 | ✅ | COUNT → `value is not an integer or out of range` |
| GEO-15 | ✅ | `parseGeoBoxDimension` → `height or width cannot be negative` |
| GEO-16 | ✅ | `could not decode requested zset member`（3 处） |
| GEO-17 | ✅ | GEOSEARCHSTORE WITH* 专用文案 |

重放同步：`write_command.go` GEOSEARCHSTORE 重放路径解析 `ASC`/`DESC`/`ANY` 并透传（传播帧补 `COUNT n ANY`/`DESC`）；GEOADD 重放路径增加尾随参数防御。

## 差分汇总

| 探针 | 用例 | 修复前不一致 | 修复后不一致 |
|---|---|---|---|
| `geo_probe.py`（RESP2） | 74 | 37 | 2（STOREDIST 精度，已声明偏差） |
| `geo_probe.py --resp3` | 74 | 39+ | 2（同上） |
