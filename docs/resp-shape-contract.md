# RESP Shape Contract Suite

File: `internal/server/handler_resp_shape_test.go` + `internal/server/hash_audit_fixes_test.go` — 25+ tests guarding response structure.

Scope: validates the exact `proto.RESP` type (`NestedArray` vs `Array` vs `Integer` vs `BulkString` vs `SimpleString`) and nesting depth for every command that returns structured data. Covers:

| Family | Commands | What's guarded |
|--------|----------|----------------|
| SCAN | `SCAN`, `SSCAN`, `HSCAN`, `ZSCAN` | outer `[cursor, [data...]]` shape |
| GEO | `GEOPOS`, `GEORADIUS`, `GEOSEARCH` | `[member, [lon, lat]]` with modifiers, flat array without |
| STREAM | `XADD`/`XLEN`/`XRANGE`/`XREVRANGE`/`XREAD`/`XREADGROUP`/`XDEL`/`XACK`/`XPENDING`/`XCLAIM`/`XAUTOCLAIM`/`XGROUP`/`XTRIM`/`XINFO` | `XADD` → BulkString（ID）/`XLEN` → Integer；`XRANGE`/`XREVRANGE` → `NestedArray` of [id, NestedArray(field,value,...)]；`XREAD`/`XREADGROUP` → `NestedArray` of [key, entries]（RESP3 Map；空 → RESP2 `*0` / RESP3 Null）；`XREADGROUP` 具体ID（PEL 读）→ 流必现（可空 entries）；`XPENDING` summary → [Integer, min, max, NestedArray of [consumer, bulk-count]]（min/max/consumers 空时 RESP2 nil bulk/空数组、RESP3 Null）；extended → NestedArray of [id, consumer, Integer idle, Integer count]；`XCLAIM` → `NestedArray` of entries（JUSTID → `Array`）；`XAUTOCLAIM` → 三元素 [next-id, NestedArray, NestedArray(deleted)]；`XINFO STREAM` → 平铺 field/value（数值 Integer；RESP3 Map）；`XINFO GROUPS/CONSUMERS` → `NestedArray` of 平铺组/消费者（RESP3 Map） |
| STREAM | `XREAD`, `XRANGE`, `XREADGROUP`, `XAUTOCLAIM` (both modes), `XINFO CONSUMERS/GROUPS/STREAM`, `XPENDING` | per-entry `[id, [fields...]]` nesting |
| CLUSTER | `CLUSTER SLOTS` | `[start, end, [host, port, id]]` sub-arrays |
| PRIMITIVE | `SET`, `HSET`, `SADD`, `EXISTS`, `DEL`, `TYPE`, `GET` | return type correctness (Integer vs SimpleString vs nil BulkString) |
| HASH-TTL | `HEXPIRE`/`HPEXPIRE`/`HEXPIREAT`/`HPEXPIREAT`/`HTTL`/`HPTTL`/`HEXPIRETIME`/`HPEXPIRETIME`/`HPERSIST`/`HGETDEL`/`HSETEX`/`HGETEX`/`HRANDFIELD`/`HSCAN NOVALUES` | HEXPIRE 家族 → RESP integer 数组（`NestedArray` of `Integer`，非 bulk string）；HGETDEL/HGETEX → 值数组（缺失为 nil）；HSETEX → Integer；HRANDFIELD 无 count → bulk |
| LIST | `LPOP`/`RPOP` (with `count`), `LPOS` (`RANK`/`COUNT`/`MAXLEN`), `LMPOP`/`BLMPOP`, `LINDEX`, `LSET` | `LPOP`/`RPOP` 带 `count` → `Array` of BulkString（`count=0`/缺失 → nil array，单元素仍回数组）；`LPOS` 无 `COUNT` → `Integer`，有 `COUNT` → `NestedArray` of `Integer`（`COUNT 0` 全量，缺失键 → 空数组）；`LMPOP`/`BLMPOP` → `NestedArray[key, [vals]]`；空串元素 → 空 BulkString（非 nil）；`LSET` 缺失键 `ERR no such key`、越界 `ERR index out of range` |
| STRING | `SET` (`NX`/`XX`/`GET`/`EX..`), `MGET`, `INCR*`, `BITFIELD`/`BITFIELD_RO`, `BITCOUNT`/`BITPOS`/`BITOP`, `GETEX`/`GETDEL`, `LCS` (`IDX`) | `SET` 条件失败 → nil bulk（`NX GET` 命中回旧值 bulk）；`MGET` 逐元素 nil 或 bulk（空串为空 bulk）；`INCRBYFLOAT` → bulk 格式化串；`BITFIELD`/`BITFIELD_RO` 恒为 `NestedArray` of `Integer`（`OVERFLOW FAIL` 元素为 nil）；`BITCOUNT`/`BITPOS`/`BITOP` → `Integer`；`LCS` 默认 bulk、`LEN` → `Integer`、`IDX` → `NestedArray [bulk matches, array of [[sA,eA],[sB,eB](,matchlen)], bulk len, Integer LCS 长度]`；`GETEX`/`GETDEL` 缺失 → nil bulk |
| SET | `SADD`/`SREM`/`SCARD`/`SISMEMBER`/`SMEMBERS`/`SPOP`/`SRANDMEMBER`/`SMOVE`/`SINTER`/`SUNION`/`SDIFF`/`SINTERSTORE`/`SUNIONSTORE`/`SDIFFSTORE`/`SMISMEMBER`/`SINTERCARD`/`SSCAN` | `SADD`/`SREM`/`SCARD`/`SISMEMBER`/`SMOVE`/`SINTERSTORE`/`SUNIONSTORE`/`SDIFFSTORE`/`SINTERCARD` → `Integer`；`SMEMBERS`/`SINTER`/`SUNION`/`SDIFF`/`SPOP key count` → RESP2 `Array` of BulkString / RESP3 `Set`（`~`，空集 `~0`）；`SRANDMEMBER key count` 恒 `Array`；`SPOP`/`SRANDMEMBER` 无 count → BulkString（空串成员为空 bulk，缺失/过期 → RESP2 nil bulk / RESP3 Null）；`SMISMEMBER` → `NestedArray` of `Integer`；`SSCAN` → `NestedArray [bulk cursor, Array of BulkString]` |
| GEO | `GEOADD`/`GEOPOS`/`GEOHASH`/`GEODIST`/`GEORADIUS(_RO)`/`GEORADIUSBYMEMBER(_RO)`/`GEOSEARCH`/`GEOSEARCHSTORE` | `GEOADD`/`GEORADIUS*`(STORE)/`GEOSEARCHSTORE` → `Integer`；`GEOPOS` → `NestedArray` of (坐标对 or 空数组/Null)；坐标对 RESP2 为 bulk × 2 / RESP3 为 Double × 2；`GEOHASH` → `Array` of BulkString（缺失 nil，RESP3 Null）；`GEODIST` → bulk `%.4f`（缺失 → nil bulk/RESP3 Null）；`GEOSEARCH`/`GEORADIUS`（无 STORE）无 WITH* → `Array`，有 → `NestedArray` of [member, dist?, hash?, coord?]（`WITHHASH` 为 Integer、`WITHDIST` 为 bulk `%.4f`） |
| STREAM | `XADD`/`XLEN`/`XRANGE`/`XREVRANGE`/`XREAD`/`XREADGROUP`/`XDEL`/`XACK`/`XPENDING`/`XCLAIM`/`XAUTOCLAIM`/`XGROUP`/`XTRIM`/`XINFO` | `XADD` → BulkString（ID）/`XLEN` → Integer；`XRANGE`/`XREVRANGE` → `NestedArray` of [id, NestedArray(field,value,...)]；`XREAD`/`XREADGROUP` → `NestedArray` of [key, entries]（RESP3 Map；空 → RESP2 `*0` / RESP3 Null）；`XREADGROUP` 具体ID（PEL 读）→ 流必现（可空 entries）；`XPENDING` summary → [Integer, min, max, NestedArray of [consumer, bulk-count]]（min/max/consumers 空时 RESP2 nil bulk/空数组、RESP3 Null）；extended → NestedArray of [id, consumer, Integer idle, Integer count]；`XCLAIM` → `NestedArray` of entries（JUSTID → `Array`）；`XAUTOCLAIM` → 三元素 [next-id, NestedArray, NestedArray(deleted)]；`XINFO STREAM` → 平铺 field/value（数值 Integer；RESP3 Map）；`XINFO GROUPS/CONSUMERS` → `NestedArray` of 平铺组/消费者（RESP3 Map） |
| ERROR | WrongType errors | `*proto.Error` not wrapped in `"ERR %v"` |

## Rules

- **New commands:** if response structure is not simple integer/simple string, must add shape test.
- **Changes to** `[]interface{}` / nested array / stream / geo / cluster / scan: must pass this suite.
- redis-py/node-redis compat = external validation; RESP shape suite = internal structural contract.

## Run

```bash
bash scripts/remote-test.sh -race -timeout 30s -run TestRESPShape ./internal/server/...
```
