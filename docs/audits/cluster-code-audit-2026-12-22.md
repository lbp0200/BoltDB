# Cluster 命令面 代码审核报告（2026-12-21）

审核范围：`internal/server/cluster_commands.go` + `internal/cluster/commands.go` +
`internal/cluster/slot.go`，约 28 个 CLUSTER 子命令。

方法：全量静态阅读 + 单节点 Redis Cluster 8.2.1 差分探针（`/tmp/cluster_probe.py`，
53 用例，参考 Redis@16390 `--cluster-enabled yes` 对照 BoltDB@16391 `-cluster`）。

## 结果总览

差分探针：**47 → 4**（剩余 4 处全为声明偏差/拓扑差异）。

## 修复清单

### P0 — 响应类型错误（客户端可见）
`handleCLUSTER` 的结果类型映射此前把多类响应错误编码：
| 子命令 | 旧（错误） | 新（对齐 Redis） |
|---|---|---|
| `SETSLOT`/`ADDSLOTS`/`ADDSLOTSRANGE`/`DELSLOTS`/`FLUSHSLOTS`/`MEET`/`FORGET`/`REPLICATE`/`SAVECONFIG`/`RESET`/`MIGRATESLOT` 状态 | BulkString（`$2 OK`） | **SimpleString**（`+OK`/`+BUMPED`） |
| `GETKEYSINSLOT` / `SLAVES` | 拼接成 BulkString | **Array**（字符串数组） |
| `LINKS` | 落入 default 的 `%v` SimpleString | **嵌套数组** |
| `NODES`/`INFO`/`MYID` 文本报告 | BulkString | BulkString（保持，正确） |
| `KEYSLOT`/`COUNTKEYSINSLOT` 等计数 | Integer | Integer（保持，正确） |

### P0 — KEYSLOT 空 hashtag 哈希错误（`slot.go`）
`Slot()` 缺空 hashtag 处理：`foo{}{bar}`（第一个 `{` 后紧跟 `}`）应**哈希整个键**，
旧实现哈希空串 → 恒 0。实测 Redis `foo{}{bar}`=8363，修复后一致。
补 `Slot()` 单元向量（`foo`=12182、`foo{bar}`=5061、`{user1000}.*`=3443 等）。

### P1 — arity 统一（小写 `cluster|sub` 形式 + 精确参数个数）
- 所有子命令 arity 文案统一为 `ERR wrong number of arguments for 'cluster|<sub>' command`。
- 精确个数：`KEYSLOT` 1、`COUNTKEYSINSLOT` 1、`FORGET` 1、`FLUSHSLOTS`/`SAVECONFIG`/`MYID`/`LINKS`/`BUMPEPOCH` 0（此前忽略多余参数，如 `FLUSHSLOTS x` 误清空全部槽）、`TOTALKEYS` 0。
- `RESET` 仅接受可选 `HARD`/`SOFT`，其余报 `ERR syntax error`。
- 未知子命令 → `ERR unknown subcommand 'x'. Try CLUSTER HELP.`。

### P1 — 具体错误文案
- slot 非整数（GETKEYSINSLOT/COUNTKEYSINSLOT）→ `value is not an integer or out of range`；
  越界 → `Invalid slot`。
- SETSLOT/ADDSLOTS/DELSLOTS/ADDSLOTSRANGE/MIGRATESLOT/DELKEYSINSLOT 的 slot →
  `Invalid or out of range slot`。
- `SETSLOT` 未知 action → `Invalid CLUSTER SETSLOT action or number of arguments. Try CLUSTER HELP`。
- `MEET` 非法端口 → `Invalid base port specified: x`。
- `FORGET`/`REPLICATE`/`SLAVES`/`COUNT-FAILURE-REPORTS` 对不存在节点 → `Unknown node <id>`
  （FORGET 与 COUNT-FAILURE-REPORTS 新增存在性校验）。

## 声明偏差（剩余 4 处）

| 项 | 说明 |
|---|---|
| `ADDSLOTS`/`ADDSLOTSRANGE` 幂等 | Redis 对已分配槽报 `Slot X is already busy`；BoltDB 幂等返回 OK。源于单节点默认持有全槽的引导模型，slot 映射语义按 TODO 由集群测试/专项守卫覆盖，改动会破坏引导——记声明偏差。 |
| `CLUSTER EPOCH` | 项目自有扩展（Redis 无此子命令）。 |
| `SLOTS`/`SHARDS` 输出 | 拓扑差异（参考仅持 0-100、BoltDB 全槽）；结构（slots/nodes/id/port/role/health）已对齐。 |

## 回归守卫

`internal/cluster/cluster_audit_fixes_test.go`：8 个 `TestClusterAudit_*` 用例，
覆盖 Slot 向量（含空 hashtag）、各子命令 arity 文案、未知子命令 HELP 提示、
slot 参数解析/越界文案、未知节点报错、RESET 校验、COUNT-FAILURE-REPORTS 本节点。

## 同步更新的既有测试

- `cmd/integration/cluster_test.go`（TestClusterForget）：未知节点 FORGET → Unknown node 错误。
- `cmd/integration/new_commands_test.go`（TestClusterNewSubcommands）：COUNT-FAILURE-REPORTS 改用本节点真实 MYID 测有效路径。

## 验证

- 差分探针 47→4（剩 4 全为声明偏差/拓扑）。
- 守卫 8 项全绿；`internal/cluster` 包全绿。
- 全量门禁与远程 `--full`：见提交前检查。
