# 管理/可观测命令族 代码审核报告（2026-12-21）

审核范围：`admin_commands.go` / `admin2_commands.go` / `client_commands.go` /
`config_commands.go` / `command_info.go` / `info.go` / `slowlog.go` +
`handler_dispatch.go` 中管理族分支，约 40 个命令。

方法：全量静态阅读 + Redis 8.2.1 差分探针（`/tmp/admin_probe.py`，314 用例 ×
RESP2/RESP3 两遍，Redis@16379 对照 BoltDB@16388）。所有修复均经**实测**确认 Redis
行为，非凭记忆。

## 结果总览

| 协议 | 修复前差异 | 修复后差异 | 剩余性质 |
|---|---|---|---|
| RESP2 | 75 | **9** | 全为声明偏差 |
| RESP3 | 139（含探针解析伪差异） | **9** | 全为声明偏差 |

> 注：初版探针对 RESP3 的 verbatim（`=`）/ blob-error（`!`）只读头部、未消费
> 长度前缀 payload，导致 RESP3 全部错位（虚高）。修复解析器后 RESP2/RESP3 收敛到
> **相同的 9 处**，均为下述声明偏差。

## 修复清单（按命令分组）

### A. CLIENT 族（`client_commands.go`）
| 项 | 问题 | 修复 |
|---|---|---|
| 主命令 arity | `'CLIENT'` 大写 | `client`（小写） |
| `ID`/`GETNAME` | 多参数不校验 | 加 `client|id` / `client|getname` arity |
| `SETNAME` | 误施 128 长度上限；不校验非法字符 | 去掉长度上限；拒空格/换行/控制字符，文案 `ERR Client names cannot contain spaces, newlines or special characters.`（实测 Redis 8.2 已无 128 上限） |
| `PAUSE` | 负数/非法整数文案混用；不支持 WRITE\|ALL | 负数 → `timeout is negative`；非法 → `timeout is not an integer or out of range`；支持 WRITE\|ALL |
| `NO-EVICT` | 子命令名误为 `NOEVICT`（无连字符）→ 落到 default | 改为 `NO-EVICT`，`client|no-evict` arity |
| `REPLY`/`NO-TOUCH`/`CACHING` | arity 大写 | 小写 `client|reply` 等 |
| `CACHING` | 无 TRACKING 也返回 OK | 仅 OPTIN/OPTOUT 模式可用，否则 Redis 原文案报错 |
| `SETINFO` | 未知选项报 `syntax error` | `ERR Unrecognized option 'FOO'`（实测） |
| `UNBLOCK` | 客户端不存在报 `No such client` 错误 | 返回整数 `0`（实测） |
| `KILL <addr>` | 无匹配返回整数 0 | 报 `ERR No such client`（实测）；新增 `KILL ID <id>` 形式 |
| `GETREDIR` | 未开启 TRACKING 返回 0 | 返回 `-1`（实测） |
| 未知子命令 | `ERR syntax error` | `ERR unknown subcommand 'x'. Try CLIENT HELP.` |
| `INFO`/`LIST` | RESP3 返回 bulk string | RESP3 → **verbatim string**（`=N\r\ntxt:`），RESP2 保持 bulk |

### B. CONFIG 族（`config_commands.go`，全量重写）
| 项 | 问题 | 修复 |
|---|---|---|
| `GET` 无 pattern | 误当 `*` 处理 | `config|get` arity |
| `GET <pattern>` | 仅精确匹配单 key，不支持 glob/多 pattern/未知返回空 | 用 `store.GlobMatch`（Redis stringmatchlen 移植）做 glob，支持多 pattern 合并去重，无匹配返回空 |
| `SET maxmemory x` | 接受任意值返回 OK | 校验内存值，否则 `argument must be a memory value` |
| `SET slowlog-* x` | 通用整数文案 | `argument couldn't be parsed into an integer`（带参数名） |
| `SET` 未知参数 | `unsupported config parameter` | `Unknown option or number of arguments for CONFIG SET - 'foo'` |
| `RESETSTAT` | 不支持 | 返回 OK |
| `REWRITE` | 返回 OK | `The server is running without a config file` |
| `HELP` | 不支持 | 返回帮助行数组 |
| RESP3 | — | GET 返回 Map（沿用 `configGetRESP`） |

### C. COMMAND 族（`command_info.go`）
| 项 | 问题 | 修复 |
|---|---|---|
| `INFO` 无参 | 返回 nil array | 返回**全部**命令信息（Redis 语义） |
| `COUNT` 带参 | 忽略多余参数 | `command|count` arity |
| `GETKEYS` 无参 | 文案不统一 | `command|getkeys` arity |
| `DOCS` | RESP3 返回数组 | RESP3 → **Map**（命令名 → 文档 map） |
| 未知子命令 | 无 HELP 提示 | `Try COMMAND HELP.` |

### D. ACL 族（`admin_commands.go`，全量重写）
只读/自省面按 Redis 语义实现；变更面给形状一致的 no-op（声明的单用户模型）。
- 新增：`GENPASS [bits]`（真随机 hex）、`LOG [<count>|RESET]`、`GETUSER <name>`、
  `CAT [category]`（glob 类别校验）、`DRYRUN`、`SETUSER`/`DELUSER`（no-op）。
- `SAVE`/`LOAD` → 与 Redis 未配置 aclfile 相同的错误文案。
- 未知子命令 → `Try ACL HELP.`；`WHOAMI` 加 `acl|whoami` arity。

### E. 其他管理命令
| 命令 | 修复 |
|---|---|
| `DBSIZE`/`TIME` | 加 0 参数 arity（原忽略多余参数） |
| `SELECT` | 校验整数 + 范围（复用 `maxSupportedDBIndex`=16 既定约定）；非法整数/越界分别报错 |
| `MOVE` | `move` arity（小写） |
| `WAIT` | 区分 numreplicas（`value is not an integer`）与 timeout（`timeout is not an integer`）文案；`wait` arity |
| `WAITAOF` | `waitaof` arity + 整数校验 |
| `SLOWLOG GET <n>` | n<-1 或非法 → `count should be greater than or equal to -1`；`slowlog` arity；未知子命令 `Try SLOWLOG HELP.` |
| `MEMORY USAGE` | `memory|usage` arity；`DOCTOR` 由数组改为**文本报告**（bulk/verbatim）；`MALLOC-STATS` 同步；未知子命令 `Try MEMORY HELP.` |
| `LATENCY` | `latency` arity；`HISTORY`/`GRAPH` 加事件 arity；`DOCTOR` 改文本报告；未知子命令 `Try LATENCY HELP.` |
| `ECHO` | 精确 1 参数（原允许多参） |
| `LOLWUT VERSION` | 校验整数（原接受任意字符串） |
| `MODULE`/`MONITOR` | arity 小写 |
| `BGREWRITEAOF` | 旧返回 `disabled` 错误 → 实测 Redis 8.2.1（appendonly no）返回 `+Background append only file rewriting started`（raw socket 确认），改为一致 |
| 未知命令（非事务） | 补 `with args beginning with:` 参数预览（与入队校验一致） |
| `INFO` | RESP2 bulk / RESP3 **verbatim**（纠正既有 coverage3 测试的"bulk"误判） |

### F. 基础设施
- 新增 `admin_error_helpers.go`：`arityError`（小写命令名 + `container|sub` 形式）、
  `unknownSubcommand`（保留原始大小写 + `Try X HELP.`）、`textReportRESP`（RESP2 bulk /
  RESP3 verbatim 文本报告编码）。
- `store/scan.go` 导出 `GlobMatch` 供 CONFIG GET 复用 Redis stringmatchlen 语义。
- `connState` 新增 `trackingOptIn`/`trackingOptOut` 支撑 CACHING 门控。

## 声明偏差（剩余 9 处，两协议一致）

| 项 | 说明 |
|---|---|
| DEBUG（8 处） | 参考 Redis 8.2.1 默认 `enable-debug-command` 未开启，所有 DEBUG 子命令返回 "not allowed"。BoltDB 运维需要 DEBUG（GC/OBJECT 等），保持启用——**有意偏差**。子命令 arity 已统一为小写容器形式。 |
| FAILOVER（1 处） | 无副本时 Redis 报 `FAILOVER requires connected replicas.`；BoltDB 报 `FAILOVER without TO is not supported (no sentinel/auto-failover)`。FAILOVER 属复制族，另行审核。 |

## 同步更新的既有测试（固化旧行为）

- `command_info_test.go`：`INFO` 无参 → 全部命令；`GETKEYS` arity 文案；调用点加 state 首参。
- `handler_coverage2/3/4_test.go`、`handler_more_server_test.go`、`handler_extended_test.go`、
  `handler_mutation_kill2_test.go`：`NOEVICT`→`NO-EVICT`、SETNAME 长度/字符规则、
  KILL/UNBLOCK 无匹配语义、CACHING 需先 OPTIN、MEMORY/LATENCY DOCTOR 文本形状、
  CONFIG HELP/SET 文案、INFO RESP3 verbatim、BGREWRITEAOF started。
- `pubsub_audit_fixes_test.go` / `handler_coverage4_test.go`：`clientListRESP` 加 state 参数。

## 回归守卫

`internal/server/admin_audit_fixes_test.go`：22 个 `TestAdminAudit_*` 用例，
覆盖 arity 文案、未知子命令、CLIENT 各子命令语义、CONFIG glob/SET 校验、
COMMAND INFO 全量、ACL 子命令形状、SELECT 范围、文本报告 RESP2/RESP3 形状、
BGREWRITEAOF、SLOWLOG 边界等。

## 验证

- 差分探针：RESP2 75→9，RESP3 139→9（剩 9 全为声明偏差）。
- 守卫：22 项 `TestAdminAudit_*` 全绿；`internal/server` 全量 short 全绿。
- 本地门禁：13 包 short 全绿。
- 本地 `cmd/integration` 与远程 `--full`：见提交前检查。
