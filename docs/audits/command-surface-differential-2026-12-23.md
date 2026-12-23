# 命令面完整性差分审计（2026-12-23）

## 目的与方法

18 类数据类型审计覆盖「已实现命令的语义正确性」，本审计补齐另一维：**Redis 8.2.1 有哪些命令（含容器子命令）BoltDB 根本没有**。

方法：本机 Redis 8.2.1（unix-socket 探针）`COMMAND LIST` / `COMMAND INFO` 全命令树 vs BoltDB（独立实例 `-addr=127.0.0.1:16399`）`COMMAND LIST` + 各容器子命令逐个实测（含 `-cluster` 集群模式）。归一化顶层命令（大小写不敏感、`parent|sub` 取 parent），子命令以「是否被识别（unknown subcommand 即缺失）」实测判定。

## 顶层命令：无遗漏

| 分类 | Redis 有 BoltDB 无 | 结论 |
|---|---|---|
| Lua/脚本 | `eval`/`eval_ro`/`evalsha`/`evalsha_ro`/`fcall`/`fcall_ro`/`function`/`script` | 已声明不做（原子执行+effects replication 成本） |
| HLL 内部调试 | `pfdebug`/`pfselftest` | 已声明不做 |
| Vector Set | `vadd`/`vcard`/`vdim`/`vemb`/`vgetattr`/`vinfo`/`vismember`/`vlinks`/`vrandmember`/`vrem`/`vsetattr`/`vsim` | 按需求立项候选（P2 预研） |

BoltDB 扩展（合理，已声明）：`bitlen`/`pfinfo`/`ts.len`/`xcfgset`/`xnack`；`json.*`（RedisJSON 内置，Redis 需模块）、`ts.*`（RedisTimeSeries 内置）。

**除已声明排除项外，顶层命令面无遗漏。**

## 子命令核对

### 齐全（无需修改）

`LATENCY`(7) / `PUBSUB`(6) / `OBJECT`(5) / `SLOWLOG`(4) / `XINFO`(4) / `XGROUP`(6) / `CONFIG`(5) / `ACL`(13) / `MEMORY`(6) —— 全部与 Redis 8.2.1 一致（实测确认，含 `config rewrite/resetstat/help`、`acl dryrun/load/save/help`、`memory doctor/malloc-stats/purge/stats/usage/help`）。

### COMMAND GETKEYSANDFLAGS —— 缺失（待独立元数据）

- **现象**：`COMMAND GETKEYSANDFLAGS SET k v` Redis 返回 `[k, OW, update]`，BoltDB 报 `unknown subcommand 'getkeysandflags'`。
- **Redis 语义**：每个 key 后跟访问模式（`RO` 只读 / `OW` 覆盖写 / `RW` 读写 / `RM` read-modify）+ 操作类型（`access`/`update`/`insert`/`delete`，可组合，如 LPOP=`RW access delete`、INCR=`RW access update`、APPEND=`RW insert`、DEL=`RM delete`）。
- **关键架构发现**：BoltDB 的 `KeyRequirement.NeedRead/NeedWrite` 是 **ACL 权限模型**（决定命令需要什么权限），与 Redis key spec 的**访问模式**（描述命令如何访问键）**不等价**——ZADD 的 ACL 只需写权限（推导为 OW），但访问模式是 RW（读改写）。且操作类型 `insert`/`delete`/`access` 在 BoltDB commandFlag（write/readonly/admin/noscript/denyoom）中无对应元数据。
- **结论**：不能用 ACL 权限推导访问模式（会把大量 RW 命令错标为 OW）。精确实现 GETKEYSANDFLAGS 需要一套**独立的 key spec 访问模式元数据**（为每个写命令标注 RO/OW/RW/RM + access/update/insert/delete），属独立工程，本次仅记录缺口，未提交基于错误前提的近似实现（已回退）。

### CLUSTER —— 7 个子命令缺失，4 个已修

集群模式（`-cluster`）实测确认 7 个子命令缺失：

| 子命令 | 说明 | 处理 |
|---|---|---|
| `CLUSTER REPLICAS <node-id>` | SLAVES 的别名（Redis 7.0 起） | **已修**（`case "SLAVES","REPLICAS"`） |
| `CLUSTER HELP` | 子命令清单 | **已修**（`clusterHelpLines`） |
| `CLUSTER DELSLOTSRANGE <start> <end>` | 删除槽位范围（与 ADDSLOTSRANGE 对称） | **已修**（新增 `RemoveSlotRange` 批量删除、单次 SaveConfig） |
| `CLUSTER SET-CONFIG-EPOCH <epoch>` | 设置配置纪元 | **已修**（新增 `SetConfigEpoch`） |
| `CLUSTER MYSHARDID` | 返回节点 shard ID（Redis 8.0 新增） | 候选（需 shard 分组概念） |
| `CLUSTER SLOT-STATS` | 槽位统计（Redis 8.0 新增） | 候选（较复杂） |
| `CLUSTER FAILOVER` | 集群故障转移子命令 | 候选（BoltDB 有独立顶层 `FAILOVER`，集群子命令较复杂） |

守卫：`TestHandleDelSlotsRange`/`TestHandleSetConfigEpoch`/`TestClusterReplicasAlias`/`TestClusterHelpSubcommand`。

### HELP 输出格式（声明小偏差）

部分容器（`MEMORY`/`COMMAND`/`CLUSTER`）的 `HELP` 子命令返回简版说明，非 Redis 标准的 `X <subcommand> ... Subcommands are:` 列表格式。语义等价、形式差异，记录为声明偏差，不阻塞。

## 结论

命令面完整性差分补齐了 18 类语义审计的另一维：
- **顶层命令面无遗漏**（除已声明排除的 Lua/Vector Set/PFDEBUG）。
- **CLUSTER 4 个子命令已补**（REPLICAS/HELP/DELSLOTSRANGE/SET-CONFIG-EPOCH），回归守卫 pre-fix 缺失 → post-fix 生效。
- **COMMAND GETKEYSANDFLAGS** 缺失已定位，但其精确实现需要独立的 key spec 访问模式元数据（≠ACL 权限模型），列为独立工程候选。
- **CLUSTER MYSHARDID/SLOT-STATS/FAILOVER** 为集群功能深度候选，按需立项。
