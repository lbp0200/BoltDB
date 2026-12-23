# COMMAND GETKEYSANDFLAGS 元数据工程（2026-12-23）

## 目标

补齐 `COMMAND GETKEYSANDFLAGS`：返回命令涉及的每个 key 及其访问模式 flags
（`RO`/`OW`/`RW`/`RM` + 行为 `access`/`update`/`insert`/`delete`），与 Redis 8.2.1
精确对齐。这是命令面差分中定位的、需要**独立 key-spec 元数据层**的缺口。

## 核心设计：与 ACL 权限模型根本分离

| 维度 | ACL 权限（`acl_catalog.go`） | 访问模式（本工程 `keyflags.go`） |
|---|---|---|
| 来源 | 命令的 `readonly`/`write` flag | Redis key-spec 元数据 |
| 语义 | 鉴权：是否需要读/写权限 | 对 key 的实际访问方式 |
| 反例 | HSET 鉴权只需 write | HSET 访问模式是 **RW** |
| 反例 | ZADD 鉴权 write-only | ZADD 访问模式 **RW update**（非 OW） |

**结论：二者不可互推。** 曾尝试从 ACL `NeedRead/NeedWrite` 直接推导访问模式，
差分即暴露错误（ZADD 被错标 OW），已回退。

### 实现：uniform + 角色索引

- **key 定位与 src/dest 角色**复用 `commandCatalog.keyRequirements`（含 SORT STORE /
  XREAD STREAMS / GEORADIUS STORE / ZINTERSTORE 源键等动态提取器，定位已与 Redis 零差异）。
- **flags 值**由独立表 `commandKeyFlagRules` 定义：
  - `uniform`：单 key 命令或多 key 同 flag 命令，所有 key 统一（**与 ACL 角色无关**——
    关键修正：很多写命令的 ACL meta 标 `Read+Write`，角色是 readWrite 而非 writeOnly，
    若按角色填表会失配；uniform 规避了该陷阱）。
  - `ro/wo/rw/any`：多角色命令（store/move/copy/bitop/pfmerge/georadius）按
    `keyRequirements` 返回的 src/dest 角色（`NeedRead/NeedWrite` 组合）区分。

## 差分方法与结果

对本机 Redis 8.2.1 与 BoltDB 各跑 `COMMAND GETKEYSANDFLAGS <cmd>` 并逐字节比对，
覆盖 String/Bitmap/Generic/Hash（含 field expiration）/List/Set/ZSet/Stream/HLL/Geo。

**205 条命令语料：205 匹配、0 差异。**

声明差异（标准 Redis 8.2.1 无对应模块/命令，无法实测，按语义声明）：
- `json.*`、`ts.*`：BoltDB 内置扩展，本机 Redis 无模块（`ERR Invalid command`）。
- `pfinfo`：BoltDB 扩展。

## 关键边界发现（实测驱动）

- **RO 无 behavior 集合**：`STRLEN`/`EXISTS`/`TYPE`/`TOUCH`/`OBJECT *`/`MEMORY USAGE`/
  `HLEN`/`HEXISTS`/`HSTRLEN`/`LLEN`/`XLEN`/`SISMEMBER`/`SCARD`/`ZCARD` 返回 `RO`（**无** `access`）。
  注意 `SISMEMBER`（单）=`RO`，而 `SMISMEMBER`（多）=`RO access`。
- **PFCOUNT** = `RW access`（HLL 缓存表示可能规范化，Redis 实测为 RW 而非 RO）。
- **XREADGROUP** = `RO access`（key-spec 只描述 key 本身，consumer group 状态不计入）。
- **XCLAIM** = `RW update`、**XAUTOCLAIM** = `RW delete`、**XGROUP CREATECONSUMER** = `RW insert`、
  **XGROUP DELCONSUMER** = `RW delete`（初版凭直觉标错，差分纠正）。
- **SET/SETEX/MSET** = `OW update`，而 **SETNX/MSETNX** = `OW insert`；**SETRANGE** = `RW update`
  （无 access），**APPEND** = `RW insert`。

## 交付物

- 元数据层：[internal/server/keyflags.go](../../internal/server/keyflags.go)
- handler：`command_info.go` 新增 `GETKEYSANDFLAGS` case + HELP 行。
- 守卫：[internal/server/keyflags_test.go](../../internal/server/keyflags_test.go)
  （端到端 RESP 断言 + 多角色/选项/ROOnly/错误路径）。
- 三语言客户端套件扩充：见本目录 `client-suites-expansion-2026-12-23.md`。

## 验证

见文末完成状态（118 全量门禁 + 三套件）。
