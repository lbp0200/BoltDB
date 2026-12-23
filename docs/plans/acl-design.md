# 完整 ACL 设计规划

> 状态：**规划中（待评审立项，未实现）** —— 2026-12-22
> 归属：`docs/plans/TODO.md` §「后续功能候选 — 完整 ACL（P2）」
> 参考基线：Redis 8.2.1（本机 Redis 8.2.1 实测探针 + 官方 ACL 文档）
> 关联：`docs/audits/admin-code-audit-2026-12-21.md` §D、`docs/audits/resp-code-audit-2026-12-22.md`、`docs/dev/compatibility.md`

## 0. 结论摘要

- **目标**：把当前「单隐式 default 用户 + `BOLTDB_PASSWORD` 认证」升级为可用的完整 ACL：
  多用户、SHA-256 口令与 `nopass`、`on/off`、命令/子命令/类别/首参规则、selectors、
  key 读/写模式（`~`/`%R~`/`%W~`/`%RW~`）、Pub/Sub channel 模式、ACL 自省与管理命令、
  `ACL LOG`/`DRYRUN`、`aclfile` 持久化、认证与权限统一门禁、复制握手认证、敏感参数脱敏。
- **核心架构决定**：
  1. 新增纯策略包 `internal/acl`（用户/规则/权限评估/持久化编解码/ACL LOG），
     服务端通过不可变快照在热路径读取权限；变更走 copy-on-write + 原子切换。
  2. 建立**唯一命令目录**（含子命令、类别、key/channel 规格与动态提取器），同时供
     ACL 评估、`ACL CAT/DRYRUN`、`COMMAND INFO/DOCS/GETKEYS` 与启动一致性校验使用。
  3. 鉴权不是散落在各 handler：在**统一请求入口**做「命令解析/arity → 认证 → ACL」
     门禁，并覆盖 RESP2 Pub/Sub 受限路径、事务队列/EXEC、阻塞命令、复制 `PSYNC/SYNC`
     特殊路径。
  4. 持久化支持两种 Redis 兼容模式：外部 `aclfile`（`ACL SAVE/LOAD` 原子替换）或 inline
     `[acl].users`（`CONFIG REWRITE` 回写，保留配置文件其它内容与注释）。ACL 状态不进
     Badger/RDB、不参与复制（与 Redis 一致，各节点分别配置）。
- **非目标/边界**：Lua/FUNCTION 不实现（无 `lua` context）、不引入第三方持久化 ACL 存储、
  不改变默认 `default` 用户 `on nopass ~* &* +@all` 的向后兼容行为；`CONFIG REWRITE`
  按 Redis 8.2.1 尽量兼容（ACL 用户 + 现有 TOML 字段保持；完整运行时可写配置回写见 §4.8 边界）。
- **实施切分**：M0 契约与命令目录 → M1 ACL 策略引擎/持久化/管理命令 → M2 认证会话与
  统一鉴权门禁 → M3 复制/迁移/运维集成与脱敏 → M4 全量验证、性能与收口。
  M0–M2 是功能闭环，M3 是生产部署闭环，M4 是发布门禁。

## 1. 现状与缺口（证据）

| 领域 | 现状 | 缺口 | 证据 |
|------|------|------|------|
| ACL 数据模型 | 仅单隐式 default 用户；无用户表、无规则编译、无 selector | 完整模型/规则解析/评估引擎 | `internal/server/admin_commands.go` `handleACL` 中 `SETUSER`/`DELUSER` 为 no-op，`DRYRUN` 恒 `OK`，`LOG` 恒空，`LIST`/`USERS`/`GETUSER`/`WHOAMI` 硬编码 `default` |
| 认证状态 | `connState.authenticated bool` + `Handler.authPassword`（`BOLTDB_PASSWORD`） | 连接需绑定真实用户；支持 `AUTH user pass`、`HELLO AUTH`、`RESET` 重置认证；用户变更即时生效 | `internal/server/handler_core.go`、`admin2_commands.go` 的 `handleAUTH`/`handleHELLO`、`handler_dispatch.go` `prepareCommandExecution` |
| 认证前门禁顺序 | 有密码时在 `prepareCommandExecution` 放行 `AUTH/PING/QUIT/COMMAND/HELLO`；未知命令/arity 错误在认证之后 | 与 Redis 8.2.1 对齐：命令解析/arity 先于 NOAUTH；`no_auth` 仅 `AUTH/HELLO/QUIT/RESET`；`HELLO` 未认证且无 AUTH 时有专用文案 | `handler_dispatch.go`、`admin2_commands.go`；本机 Redis 8.2.1 探针 |
| 权限门禁 | 完全没有命令/key/channel 权限检查 | 统一授权管线 + 错误优先级 + `NOPERM`/ACL LOG | `handler_dispatch.go` `executeCommand` 无授权调用 |
| 命令元数据 | `cmdInfo` 只有 flags 与 `firstKey/lastKey/step`；无子命令、类别、key 读写语义、channel 规格；`ACL CAT` 只推导 4 类 | 唯一命令目录、完整类别、动态 key/channel 提取、覆盖校验 | `internal/server/command_info.go`、`admin_commands.go` `aclCategoryHas` |
| 特殊路径 | `PSYNC`/`SYNC` 在 `processRequest` 中先于 `executeCommand`/认证门禁直接分发；RESP2 Pub/Sub 受限路径绕过 `executeCommand`；事务队列只校验未知/arity | 所有路径统一认证/ACL；事务队列期与 EXEC 期权限语义；订阅权限与撤销联动 | `internal/server/handler_core.go` `processRequest`、`pubsub_lifecycle.go`、`transaction_commands.go` |
| 复制认证 | 从节点握手不含 `AUTH`；`PSYNC/REPLCONF` 无 ACL 门禁；无 `masteruser/masterauth` 配置 | 主节点 ACL 保护复制命令；从节点支持认证；失败不泄漏口令 | `internal/replication/reconnect.go` `sendHandshake`、`cmd/boltDB/config.go` |
| 持久化与配置 | `ACL SAVE/LOAD` 恒报无 aclfile；TOML 无 ACL 配置节；`CONFIG REWRITE` 恒报无配置文件 | `[acl] users/file`、启动加载、`ACL SAVE/LOAD` 原子校验、`CONFIG REWRITE` 回写 inline ACL 用户 | `admin_commands.go`、`cmd/boltDB/config.go`、`config_commands.go` |
| 可观测与敏感信息 | `ACL LOG` 空；`SLOWLOG` 记完整参数；`MONITOR` 广播完整参数（含 `AUTH`/`HELLO AUTH`/`MIGRATE AUTH`/`ACL SETUSER >pass`） | 真实 ACL LOG；`MONITOR`/`SLOWLOG`/日志统一脱敏；`CLIENT INFO/LIST` 输出 `user=`；支持 `CLIENT KILL USER` | `admin_commands.go`、`slowlog.go`、`pubsub_lifecycle.go` `formatMonitorMessage`、`handler_utils.go` |

**现状可被利用的旁路**：有密码配置时复制握手路径不受 `prepareCommandExecution` 约束；
`ACL SETUSER` 当前是 no-op；`HELLO` 不解析 `AUTH`/`SETNAME`；`RESET` 不清认证状态；
`ACL CAT` 类别与权限判断没有单源元数据。这些必须在 M2/M3 一并封堵，不能只实现命令表面。

## 2. 目标与范围

### 2.1 范围内

1. **用户模型**：`on/off`、`nopass`、`>`/`<`/`#`/`!` 口令规则、`resetpass`、多口令轮换、
   `sanitize-payload` 标志兼容输出、`reset`、`ACL USERS/LIST/GETUSER/DELUSER/SETUSER/WHOAMI/GENPASS`。
2. **命令权限**：`+/- command`、`+/- command|subcommand`、`+/- @category`、`allcommands/nocommands`、
   已废弃但仍被 Redis 8.2.1 支持的 `+command|first-arg`；规则严格按从左到右应用；
   `ACL SETUSER` 失败必须原子回滚。
3. **selectors**：`(rule list)` 新增不可变 selector、`clearselectors`；每个 ruleset 独立、
   完整评估命令 + key + channel，任一 ruleset 全部通过即允许（不与其它 selector 交叉组合）。
4. **key 权限**：`~pattern`、`%R~pattern`、`%W~pattern`、`%RW~pattern`、`allkeys`、`resetkeys`；
   依据**每个 key 的读写操作需求**而非命令是否 readonly；支持 `RW`/仅读/仅写/任一（如 EXISTS）。
5. **channel 权限**：`&pattern`、`allchannels`、`resetchannels`；覆盖 `PUBLISH/SPUBLISH`、
   `SUBSCRIBE/SSUBSCRIBE`、`PSUBSCRIBE`（请求 pattern 与允许 pattern 的**字面匹配**）、
   `PUBSUB CHANNELS/SHARDCHANNELS`（结果按用户允许 channel 过滤）、
   `PUBSUB NUMSUB/SHARDNUMSUB`（未允许 channel 视作 0）、`PUBSUB NUMPAT`（仅命令权限）。
6. **认证与会话**：`AUTH` 1/2 参、`HELLO [proto [AUTH user pass] [SETNAME name]]`、`RESET`；
   初始连接按 default 用户状态自动登录；`off` 不影响既有连接、影响新认证；`DELUSER` 断开
   该用户既有连接；规则变更对既有连接即时生效；`BOLTDB_PASSWORD` 向后兼容映射 default 口令。
7. **ACL 管理命令**：`ACL SETUSER/DELUSER/GETUSER/LIST/USERS/WHOAMI/CAT/GENPASS/DRYRUN/LOG/SAVE/LOAD/HELP`
   的 RESP2/RESP3 形状与主要错误文案对齐 Redis 8.2.1；`ACL DRYRUN` 与运行时共用权限引擎。
8. **权限审计**：`ACL LOG` 记录 `auth`/`command`/`key`/`channel` 拒绝，含 `count`/`reason`/`context`/
   `object`/`username`/`age-seconds`/`client-info`/`entry-id`/`timestamp-created`/`timestamp-last-updated`；
   `RESET` 清空；默认/上限行为按 M0 契约冻结。`context` 仅 `toplevel`/`multi`（无 Lua/module）。
9. **持久化与配置**：TOML `[acl]` 的 `users`（inline 用户，`CONFIG REWRITE` 可回写）或 `file`
   （外部 aclfile，互斥）；启动加载失败 fail-fast；`ACL SAVE` 原子落盘（临时文件 + fsync +
   rename，权限 0600）；`ACL LOAD` 全量校验后原子切换，失败保持旧状态；无 aclfile 时沿用
   Redis 的无 aclfile 报错。`CONFIG REWRITE` 按 Redis 8.2.1 语义：仅启动带 `-config` 时成功；
   inline 模式把当前用户 canonical `user ...` 行回写 `[acl].users`（重启生效）；配置了
   `aclfile` 时只保留/重写配置、不回写也不修改 aclfile（详见 §4.8）。
10. **客户端与运维**：`CLIENT INFO/LIST` 增加 `user=<username>`；`CLIENT KILL USER <name>`；
    敏感参数脱敏（`MONITOR`、`SLOWLOG`、错误/调试日志）；文档更新 `docs/dev/compatibility.md`
    与部署配置说明（`server-connections` 仅在需要部署时更新）。
11. **复制与迁移**：主节点对 `PSYNC/SYNC/REPLCONF` 执行认证与 ACL（复制用户需相应命令权限）；
    从节点支持 `masteruser`/`masterauth` 配置并在握手发 `AUTH`；`MIGRATE` 源键按 key 权限检查、
    目标端继续用 `AUTH/AUTH2` 走目标节点 ACL；ACL 状态不复制、不进 RDB。

### 2.2 范围外/明确边界

- **不做 Lua/FUNCTION**：无 `lua` ACL context；`scripting` 类别保留为空或按现有命令目录；
  不模拟 Redis 脚本执行上下文。
- **不做模块**：`ACL CAT` 仅暴露本目录存在的类别与命令；JSON/TimeSeries 命令按实际命令
  元数据纳入 `json`/`timeseries` 类别；不引入模块加载语义。
- **`CONFIG REWRITE` 支持范围（尽量对齐 Redis 8.2.1）**：启动带 `-config` 时支持，无配置
  文件时保持 Redis 同款错误；inline 模式回写 ACL 用户，aclfile 模式不碰 aclfile/不把用户
  写入配置（与 Redis 探针一致）。保留现有配置与注释；BoltDB 目前没有 TOML 字段映射的
  运行时可写参数（如 `slowlog-*`/`maxmemory`）不在本期回写范围；若要求全配置项 rewrite
  需先建立 effective-config 快照/字段映射层（见 §4.8 难点）。
- **不做 `acl-pubsub-default` 等 Redis 调优项**：新用户默认 `resetchannels`（Redis 7+ 默认），
  不把 `acl-pubsub-default=allchannels` 作为首期配置面；如需兼容可后续加入。
- **口令算法保持共享秘密模型**：按 Redis 语义存 SHA-256 十六进制哈希（非慢 KDF）；
  文档需明确这是高熵共享密钥存储，不是用户密码保险库。
- **key 模式不是全库隔离**：与 Redis 一致，`KEYS`/`SCAN`/`RANDOMKEY`/`DBSIZE`/`FLUSHDB`/
  `FLUSHALL` 等无 key 参数的全局命令只受**命令权限**约束，不被 `~pattern` 自动过滤。
  文档与验收 guard 必须写清：强多租户隔离必须同时 `-keys -scan -randomkey -flushdb ...`。
- **集群内部总线不纳入 ACL**：客户端命令在每个节点分别鉴权；跨节点重定向/MIGRATE 目标
  用目标节点 ACL 校验。ACL 规则变更不自动同步到集群其它节点（运维/配置负责）。
- **不改变数据面存储格式**：不新增 Badger key/前缀；ACL 仅存配置/文件；回滚二进制时
  数据目录无需迁移。

## 3. Redis 8.2.1 契约基线（首批测试 fixtures）

以下为 2026-12-22 本机 Redis 8.2.1 探针已确认的行为，M0 必须把它们固化为对照用例；
其余边缘语义（错误优先级组合、事务多命令混合、订阅撤销方式等）在 M0 补齐矩阵后再编码。

| 主题 | 基线行为 |
|------|----------|
| `no_auth` 命令 | `AUTH`/`HELLO`/`QUIT`/`RESET` 无需认证；有密码时 `PING`/`COMMAND`/`GET` 返回 `NOAUTH`；未知命令/arity 错误在 `NOAUTH` 之前返回；未认证 `HELLO` 无 `AUTH` 时返回专用 NOAUTH 文案（提示用 `HELLO <proto> AUTH <user> <pass>`） |
| AUTH | 1 参等价 default；2 参按用户名校验；失败 `WRONGPASS invalid username-password pair or user is disabled.`，且**不改变**已认证连接的用户；`RESET` 在有密码配置时清认证，之后 `PING` 为 NOAUTH；default `nopass` 时 1 参 AUTH 与 2 参 AUTH 行为不同（1 参有专用错误，2 参 `AUTH default <任意>` 成功）；`nopass` 非 default 用户任意口令可登录 |
| 用户默认值 | 新建用户：`off`、无口令、无命令（`-@all`）、无 key、`resetchannels`；GETUSER flags 含 `sanitize-payload`，有口令时不含 `nopass`；未在 aclfile 声明的 `default` 保持内置 `on nopass sanitize-payload ~* &* +@all` |
| 规则应用 | 规则从左到右；`ACL SETUSER` 任一 rule 非法则整体不生效/不创建用户，错误格式 `ERR Error in ACL SETUSER modifier '<rule>': ...`；`DELUSER default` 报 `ERR The 'default' user cannot be removed`；`DELUSER` 返回删除数并断开该用户已认证连接；`off` 只阻止新认证、既有连接继续 |
| selectors | GETUSER/LIST 展示 `selectors` 列表；root 与每个 selector 都是独立完整规则集；root 某维度不满足时可继续尝试 selector（例：root `+@all ~app1:*` + selector `+@read ~app2:*` 允许 `GET app2:x` 但拒 `SET app2:x`）；selector 不可修改，只能 `clearselectors` |
| key 权限 | `%R~`/`%W~`/`~` 分离；`COPY app2→app1` 需要读 app2 + 写 app1；`EXISTS key` 只需 R 或 W 任一；`KEYS`/`SCAN` 不被 key pattern 过滤（仅命令权限）；`ACL DRYRUN` 明确返回命令/key/channel 拒绝原因 |
| channel | 订阅/发布需匹配 `&pattern`；`PSUBSCRIBE chan:*` 允许当且仅当请求 pattern 与允许 pattern **字面相等**，`PSUBSCRIBE *` 在 `&chan:*` 下拒绝；`PUBSUB CHANNELS` 只返回用户允许的活跃频道，`PUBSUB NUMSUB` 未允许频道返回 0；拒消息 `NOPERM No permissions to access a channel` |
| 错误优先级/文案 | 运行时命令拒绝：`NOPERM User <u> has no permissions to run the '<leaf>' command`（子命令为 `acl|whoami` 形式）；key/channel 拒绝分别为 `NOPERM No permissions to access a key` / `...channel`；未知子命令先于 ACL 返回；`ACL DRYRUN` 成功 `OK`，失败返回 `User <u> has no permissions to run the '<leaf>' command` / `User <u> has no permissions to access the '<key>' key` 等（未知用户 `ERR User '<u>' not found`） |
| 事务 | 队列期对每条命令做 ACL 校验：拒绝则立即 NOPERM 且置事务错误，`EXEC` 回 `EXECABORT Transaction discarded because of previous errors.`；若排队时允许、EXEC 前规则变化导致不允许，`EXEC` 在对应位置返回 `NOPERM ACLs rules changed between the moment the transaction was accumulated and the EXEC call. This command is no longer allowed for the following reason: ...` |
| ACL LOG | 字段与顺序见 §2.1；默认显示最近记录、`ACL LOG <n>` 限制条数、`RESET` 清空；同一 entry 在窗口内聚合更新 `count`/`timestamp-last-updated`；`auth` 与 `command`/`key`/`channel` 分别记录 |
| 敏感信息 | Redis 8.2.1 的 `MONITOR` 对 `AUTH`、`HELLO AUTH` 参数显示 `(redacted)`；BoltDB 需同样覆盖 `ACL SETUSER` 口令规则、`MIGRATE AUTH/AUTH2`、`CONFIG SET masterauth/masteruser`，且 `SLOWLOG` 不落明文口令 |
| 持久化 | `ACL SAVE` 序列化 canonical 规则（含 `sanitize-payload`、`resetchannels`、哈希 `#...`、selector `(...)`）；`ACL GETUSER`/`LIST`/`SAVE` 的哈希一致；未配置 aclfile 时 `SAVE/LOAD` 返回既有 `aclNoACLFileErr` |
| CONFIG REWRITE | 仅启动带配置文件时成功（无配置文件报运行无配置文件）；保留原注释、更新已有指令并附加生成段；inline 用户模式写所有 `user ...` 行（含 default、`#hash`）且重启后认证/权限生效；配置 `aclfile` 时只重写配置文件，**不修改** aclfile 也不把用户写进配置。BoltDB 映射：inline 用户写入 `[acl].users` 的 canonical `user ...` 字符串数组；aclfile 模式不写 `users` |

> M0 产出物：把上述条目扩展成可执行契约矩阵（BoltDB 支持的命令集合 × RESP2/3），以
> `TestACLContract_*` / 差分探针夹具固化。探针只作开发期对照，不在 2.16 运行测试。

## 4. 架构设计

### 4.1 分层与数据流

```text
启动配置/env/aclfile ──► acl.Registry（用户表 + 不可变 Snapshot + ACL Log）
                                    ▲
请求 (RESP)                          │ atomic load（热路径无写锁）
  │                                 │
  ▼                                 │
processRequest
  ├─ 解析命令/子命令（command catalog）──► 未知命令/arity 错误（认证前）
  ├─ PSYNC/SYNC 特殊路径 ──► 同样先过认证+ACL
  └─ executeCommand
       ├─ 认证门禁：connState.principal（NOAUTH / no_auth 命令）
       ├─ ACL 授权：user snapshot → RuleSet(root/selectors)
       │    ├─ 命令/子命令/首参允许位
       │    └─ catalog 提取 key(读写需求) / channel → 模式匹配
       ├─ 事务队列校验 / EXEC 重校验
       └─ dispatch → handler → 传播/MONITOR（敏感参数脱敏）
拒绝 ──► ACL LOG(reason=auth/command/key/channel) + 精确错误回复（不执行、不传播）
RESP2 Pub/Sub 受限路径 ──► 订阅权限检查复用同一 authorization helper
```

### 4.2 包与文件边界

| 组件 | 位置（拟） | 职责 |
|------|-----------|------|
| ACL 纯策略 | `internal/acl/`（新包） | User/RuleSet/KeyPattern/ChannelPattern、规则解析与原子 apply、SHA-256 校验、权限评估、canonical 序列化、aclfile 解析/写入、ACL Log 环形缓冲；**不依赖 server/proto/store**（glob 匹配抽 `internal/glob` 或注入匹配接口，复用 Redis 语义） |
| 命令目录 | `internal/server/command_catalog.go`（扩展/替代 `cmdInfo` 的 ACL 元数据） | 叶子命令（含子命令）、arity、flags、categories、key specs/动态提取器、channel specs、`no_auth`；启动一致性校验；驱动 `ACL CAT`/`DRYRUN`/`COMMAND GETKEYS/INFO/DOCS` |
| 鉴权管线 | `internal/server/authz.go` | `authorize(state, leaf, args, ctx)`、拒绝原因与 ACL Log、事务权限快照、错误构造；认证门禁复用 |
| 会话 | `handler_core.go`/`handler_dispatch.go` | `connState` 存 `principal`（用户名）替代 `authenticated`；连接注册表按用户索引用于 DELUSER/KILL USER/订阅撤销；初始 auto-login；`AUTH/HELLO/RESET` |
| ACL 命令 | `admin_commands.go`/`admin2_commands.go`（拆分 `acl_commands.go`） | 全部 ACL 子命令与 RESP2/3 形状；`AUTH/HELLO/RESET` 重写 |
| 配置/持久化 | `cmd/boltDB/config.go`、`main.go`、`internal/configfile`、`internal/acl` | `[acl] users/file`、`masteruser/masterauth`、启动加载、`BOLTDB_PASSWORD` 兼容桥；`-config` 路径捕获、`CONFIG REWRITE` 回写回调；`internal/configfile` 封装保留注释的 TOML 编辑库 |
| 复制 | `internal/replication/reconnect.go`、`config.go` | 从节点握手 `AUTH`；错误日志不打印口令；主节点沿用统一 ACL 门禁 |
| 脱敏 | `internal/server/monitor/slowlog` 共享 helper | 按命令与选项识别敏感参数并替换为 `(redacted)` |
| 测试 | `internal/acl/*_test.go`、`internal/server/*acl*_test.go`、`cmd/integration/`、`cmd/integration/migrate*`、`cmd/integration/repl*` | 契约、预修复判别、集成、并发/race、持久化重启、脱敏扫描 |

### 4.3 数据模型（草案）

```go
type Registry struct {
    mu      sync.Mutex               // SETUSER/DELUSER/LOAD/SAVE 串行化
    snap    atomic.Pointer[Snapshot] // 热路径读取
    aclfile string
    log     *Log
}

type Snapshot struct {
    Users      map[string]*User // 不可变；变更时 copy-on-write
    Generation uint64
}

type User struct {
    Name            string
    Enabled         bool
    NoPass          bool
    SanitizePayload bool
    PasswordHashes  [][32]byte  // SHA-256(raw password)
    Root            RuleSet
    Selectors       []RuleSet   // 追加顺序；不可修改，只能整体清除
}

type RuleSet struct {
    AllowedLeaves  bitset               // 叶子命令允许位（覆盖所有 cmd / cmd|sub / first-arg 命令）
    FirstArgs      map[LeafID][]string  // 仅 +cmd|first-arg；有序去重
    KeyPatterns    []KeyPattern         // 保序；可同时含 RW/R/W
    ChannelPatterns []string            // 保序 glob
}

type KeyPattern struct {
    Glob        string
    Read, Write bool // ~ 为 RW；%R~ 为 R；%W~ 为 W；%RW~ 为 RW
}
```

- **不可变快照**：`ACL SETUSER`/`DELUSER`/`ACL LOAD` 先克隆当前状态、在副本上应用并编译，
  验证成功后原子替换 `snap`；失败不改变任何状态。热路径只取快照、不持 Registry 锁。
- **叶子模型**：目录在启动时给每个 `cmd` 与 `cmd|sub` 分配稳定的 `LeafID`；`+cmd` 应用于
  该命令及其全部子命令叶子，`+cmd|sub` 只作用于对应叶子；`+cmd|first-arg` 仅对无子命令
  命令记录首参允许表（按 Redis 规则：只允许加法形式、位于 `-cmd` 之后重新添加才有效）。
  规则应用直接改 `AllowedLeaves`/`FirstArgs`，天然保留顺序语义；canonical 描述从编译后
  状态生成（与 Redis GETUSER/LIST/SAVE 输出对照）。
- **评估顺序**：
  1. `authorize` 取当前快照中的用户；无认证用户由调用点处理 NOAUTH；已绑定用户即便 `off`
     仍可继续使用（Redis 语义），但规则按当前快照即时生效。
  2. 目录解析得到**叶子命令**及抽取出的 key 需求与 channel 需求（只抽取一次，跨 selector 复用）。
  3. 依次尝试 `Root` 和每个 selector：单个 `RuleSet` 必须同时满足
     「命令/子命令允许（及首参」→「所有 key 的读写需求」→「所有 channel 规则」；
     任一 ruleset 全部通过即允许。root 某维度失败不妨碍尝试 selector（探针已验证）。
  4. 拒绝时按最先失败维度映射 `reason=command|key|channel`，写 ACL LOG（不含参数明文/口令），
     返回 Redis 对齐文案。
- **规则/序列化**：保存编译态与规范化描述所需的模式序列；`ACL LIST/SAVE/GETUSER` 的
  `commands`/`keys`/`channels`/`selectors` 字段由统一 canonicalizer 生成并做 round-trip
  测试（`ACL SAVE → 重启加载 → ACL LIST` 稳定）。`sanitize-payload` 作为兼容 flag 保留
  在 flags/序列化中，具体数据行为按 §3 契约矩阵核对后决定是否 no-op 并文档声明。
- **口令**：只存 SHA-256 哈希；校验遍历哈希集合且 `subtle.ConstantTimeCompare`；不落明文
  到日志/快照文件；`nopass` 与有口令互斥语义按规则顺序处理（`>` 清 `nopass`，`nopass` 清
  口令表，`resetpass` 清两者）。
- **资源上限**（防 `ACL SETUSER`/aclfile 放大，具体数值在 M0 决策并写入文档）：用户名/
  模式/规则长度、每用户规则/口令/selector 数量、用户总数、aclfile 大小上限、ACL Log 条数
  （参考 Redis `acllog-max-len` 默认 128）。超限返回明确错误，不截断。

### 4.4 唯一命令目录与提取器

`cmdInfo` 扩展或替换为 `commandSpec`（保留 `COMMAND INFO/DOCS` 现有字段投影）：

- **覆盖范围**：所有 `handler_dispatch.go` 分支 + 特殊路径（`PSYNC/SYNC/REPLCONF/FAILOVER/
  RESTORE-ASKING` 等，含当前目录与 dispatch 集合的不一致项）；所有带子命令族
  （`ACL/CLIENT/CONFIG/CLUSTER/XINFO/XGROUP/OBJECT/MEMORY/LATENCY/SLOWLOG/PUBSUB/DEBUG/MODULE` 等）。
  启动校验：每个可分发叶子必须有 spec 与 handler；每个 spec 必须有 dispatcher；缺失/重复
  直接测试失败（可参考现有 `ValidateWriteCommandConsistency` 模式）。
- **元数据字段**：`Name`（含 `cmd|sub`）、`Arity`、`Flags`、`Categories`（`@read/@write/
  @admin/@dangerous/@fast/@slow/@blocking/@connection/@transaction/@pubsub/@keyspace/
  @string/@list/@hash/@set/@sortedset/@geo/@stream/@bitmap/@hyperloglog/@json/@timeseries`
  等实际类别）、`NoAuth`、`KeySpecs`/`KeyExtractor`、`ChannelSpec`。
- **key 提取与读写需求**：每个命令/子命令按 Redis 8.2.1 key specs 定义提取器，返回每个 key
  的 `NeedRead`/`NeedWrite`/`Any`。静态参数类由目录表描述；复杂动态形式用小型专用提取器：
  `DEL/UNLINK/EXISTS/TOUCH/MGET/MSET/MSETNX` 多 key、`BITOP`/`BITFIELD`、`RENAME`/`RENAMENX`/
  `COPY`/`MOVE`、`SORT`/`SORT_RO`（含 `STORE`/`BY`/`GET` 外部 key 引用）、`MIGRATE`（`KEYS`
  与 `COPY`/`REPLACE` 语义）、`GEOSEARCHSTORE`、`ZUNIONSTORE/ZINTERSTORE/ZDIFFSTORE/ZRANGESTORE`、
  `LMPOP/BLMPOP/ZMPOP/BZMPOP`、`XREAD/XREADGROUP/XACKDEL/XDELEX`、`JSON.MGET`、`TS.MGET/
  TS.MRANGE/TS.MREVRANGE/TS.MADD/TS.QUERYINDEX`、`PFMERGE/PFCOUNT`、`EVAL` 不适用等。
  对每条命令的 key 需求以契约为准（例如 `GETDEL` 同时读+写；`EXISTS` 任一；`LPOP` 读+写）。
- **channel 抽取**：`PUBLISH/SPUBLISH` 单 channel、`SUBSCRIBE/SSUBSCRIBE` 多 channel、
  `PSUBSCRIBE` 多 pattern（字面匹配模式）；`PUBSUB` 各子命令单独标记过滤行为；
  `UNSUBSCRIBE/PUNSUBSCRIBE/SUNSUBSCRIBE` 不做 channel 拒绝（清理路径不应受阻，边界由
  M0 探针确认）。
- **复用**：`COMMAND GETKEYS` 改走同一提取器（修复当前只用 firstKey/lastKey 无法处理动态
  命令的问题；响应形状由 RESP 契约守卫确认）。`ACL CAT` 返回叶子命令名（`acl|whoami` 形式）
  与 Redis 8.2.1 一致，类别集合按实际目录生成；`ACL DRYRUN` 复用评估但返回文档化描述文本。
- **错误优先级**：目录解析/arity 预检在认证前；提取器遇到 malformed 选项时返回与 handler
  一致的语法/参数错误而非误报 NOPERM；具体顺序（unknown → arity → NOAUTH → syntax/NOPERM）
  由 M0 契约矩阵锁定。

### 4.5 认证/会话与客户端集成

- `connState` 用 `principal string`（空=未认证）替换 `authenticated bool`；`ClientInfo.User`
  同步；连接生命周期内不缓存权限位，全部按当前快照评估（除事务排队快照，见下）。
- 初始连接：default 用户 `Enabled && NoPass` 时自动绑定 `default`，否则未认证。
- `AUTH`：1 参默认 default，2 参按用户名；校验 `Enabled`、`NoPass` 或任一哈希匹配；
  失败不改已有 principal、写 ACL LOG `reason=auth`；成功更新 principal。`no_auth` 命令在
  ACL 评估上的精确边界（是否豁免命令权限）按 M0 探针确定并测试（`ACL` 命令自身受 ACL
  权限约束，探针已确认无 `+acl` 的用户不能执行 `ACL WHOAMI`）。
- `HELLO`：完整解析 `proto [AUTH user pass] [SETNAME name]`，支持原子认证+协议切换
  （失败不改变状态，具体以探针为准）；保留现有 RESP2/3 响应形状并加入 `RESP` 契约测试。
- `RESET`：按 Redis 语义恢复连接初始态（清事务/WATCH/订阅/tracking/reply 等既有行为之外，
  清 principal 到初始 auto-login 结果，即 requirepass 下未认证、default nopass 下默认用户；
  清客户端名等按契约矩阵）。
- `DELUSER`/规则变更/`RESET`/`AUTH` 后的连接状态与并发：使用 `conns` 注册表按 principal
  反查；`DELUSER` 取消连接 context 并关闭 socket；channel 权限收紧/`resetchannels` 后重新
  验证该用户所有订阅连接，不再允许则断开（在 ACL 锁外执行取消，避免死锁）。`off` 不杀旧连接。
- `CLIENT`：`CLIENT INFO/LIST` 输出 `user=<name>`（未认证用户按 Redis 文案，探针确认）；
  新增 `CLIENT KILL USER <name>`（保留现有 `ID/TYPE/ADDR` 行为，参数解析按 M0 契约）；
  `CLIENT LIST` 等现有文本报告 RESP2 bulk / RESP3 verbatim 契约不变。
- 兼容桥：`BOLTDB_PASSWORD` 非空且 ACL 配置未显式定义 default 用户口令时，启动时将 default
  设为 `>password`（哈希存储、清 `nopass`）；显式 ACL 配置优先（冲突策略 M0 固化并在
  文档写明）。已有 `SetAuthPassword` 测试辅助 API 保留为薄封装并更新旧测试。

### 4.6 事务、Pub/Sub 与特殊路径

- **事务**：
  - 队列期：在 `prepareCommandExecution` 入队前执行与普通命令一致的认证/ACL 检查；被拒
    返回 NOPERM 并置 `txError`（沿用/扩展当前队列期 arity/unknown 校验），`EXEC` 返回
    `EXECABORT Transaction discarded because of previous errors.`。
  - 入队快照：`TransactionCommand` 记录入队时的 ACL 用户版本/权限摘要；`EXEC` 时按当前
    规则重评估。若规则变化导致原本允许的命令不再允许，按 Redis 文案在结果数组对应位置
    返回 `NOPERM ACLs rules changed...`；多条命令混合（部分被撤销、部分仍允许）的逐项
    行为以 M0 契约矩阵锁定。`AUTH`/`HELLO` 等连接命令入队与执行边界一并覆盖。
  - `WATCH` key 同样需 key 权限（读写需求按目录/探针），避免无权限侧信道探测。
- **Pub/Sub**：
  - `SUBSCRIBE/PSUBSCRIBE/SSUBSCRIBE` 在进入订阅之前做 channel 权限检查（RESP2/3 同一
    helper）；`PUBLISH/SPUBLISH` 检查 channel；`PUBLISH` 在 RESP2 已订阅受限模式下也要
    保持与 Redis 一致的优先级（探针显示 denied channel 先报 NOPERM 再报上下文限制，
    allowed 时返回 pubsub-context 错误）。
  - RESP2 受限循环中的命令（subscribe/unsubscribe/ping/quit/reset）必须走同一认证/ACL
    校验路径，不能绕过；退订命令不做 channel 拒绝（防止用户无法清理订阅）。
  - `PUBSUB CHANNELS/SHARDCHANNELS` 结果按用户允许 channel glob 过滤；`NUMSUB/SHARDNUMSUB`
    未允许的 channel 返回 0；`NUMPAT` 仅命令权限（M0 逐项差分验证）。
  - 订阅撤销：ACL 规则变化后校验该用户已订阅 channel/pattern 是否仍被允许，不允许则
    断开连接；确保 `pubsub_lifecycle` 的 goroutine/订阅计数清理无泄漏。
- **特殊路径**：
  - `PSYNC/SYNC` 在 `processRequest` 提前处理前先走认证+ACL；复制用户需要对应命令权限
    （默认 `+@all` 不受影响；受限用户可配置 `+psync +replconf +ping`）。`REPLCONF` 走常规
    分发门禁；`FAILOVER`/`RESTORE-ASKING` 等特殊命令纳入目录与门禁。
  - `MIGRATE` 源端按源键读写需求检查并检查命令权限；目标端通过 `AUTH/AUTH2` 使用普通
    ACL 认证，无额外后门；`MIGRATE` 参数中的 AUTH 口令脱敏。
  - `MONITOR` 输出与 `SLOWLOG` 条目对敏感参数做统一 redaction；`ACL LOG` 的 `client-info`
    字段中的 `user=` 可见但不得含口令；错误回复不回显口令。
  - 阻塞命令在进入阻塞前完成认证/ACL 与 key 提取；阻塞期间用户被删除/连接被取消时按
    现有 context 取消路径退出，不产生未鉴权写入或传播。

### 4.7 持久化与配置

```toml
[acl]
# 二选一；同时配置启动报错。
file = "/etc/boltdb/users.acl"    # 外部 ACL 文件；支持 ACL SAVE/LOAD
# users = [                      # inline ACL 用户（与 file 互斥）；CONFIG REWRITE 会回写
#   "user default on nopass ~* &* +@all",
#   "user app on >secret ~app:* +@read +@string",
# ]

[replication]
# masteruser = "replica-user"    # 可选；从节点向主节点 AUTH
# masterauth = "secret"
```

- 启动：内置 default 用户 → 应用 `[acl].users` 或 `file` 内容（语义：用户定义增量应用到
  默认状态；文件未声明 `user default` 时保留内置 default，符合 Redis 实测）→ 应用
  `BOLTDB_PASSWORD` 兼容桥（仅在未显式配置 default 口令时）→ 校验至少一个可认证用户，
  但允许 `default off` 全禁用配置（启动仍成功，新连接 NOAUTH）。解析/校验失败 **启动失败**，
  不监听端口。
- `ACL SAVE`：仅 aclfile 配置时可用；在目标文件同目录创建临时文件、写入 canonical
  `user ...` 行（哈希/规则/selector），fsync 文件与目录后 rename；新文件权限 0600，拒绝
  写失败时保持内存状态不变；并发 SETUSER/SAVE 由 Registry 锁串行。`ACL LOAD`：完整解析
  到临时状态，全部成功才原子替换；文件缺失/语法错/未知规则/重复非法定义返回错误且旧状态
  保留。
- `ACL LIST/GETUSER/SAVE` 输出必须一致且可 round-trip（含 selectors、`sanitize-payload`、
  `resetchannels`/`~*`/`&*`、`#hash`），并与 Redis 8.2.1 对照夹具校验。
- `CONFIG GET` 可暴露 `aclfile`（若有；值按配置/空）；`CONFIG REWRITE` 行为见 §4.8。
- ACL 文件内容与配置不写入 Badger、不参与 RDB/复制；重启后以文件/配置为准。

### 4.8 `CONFIG REWRITE` 与 inline 用户持久化（尽量对齐 Redis 8.2.1）

本机 Redis 8.2.1 实测基线：

- 仅启动带配置文件时可 `CONFIG REWRITE`；无配置文件报错。原注释保留，已有指令按当前值
  更新，并在生成段写入全部 inline `user ...` 行（含 default，口令以 `#hash` 写入）；重启后
  用户/认证/权限恢复。
- 配置了 `aclfile` 时，`CONFIG REWRITE` 仍可重写配置文件，但**不会**修改 aclfile，也不会
  把用户写进主配置（用户持久化只能走 `ACL SAVE`）。
- 不是所有运行态配置都会自动回写；Redis 会写当前生效配置/命令行覆盖，BoltDB 需按下述
  范围实现并显式说明边界。

BoltDB 设计：

1. **配置路径与回调**：`cmd/boltDB/main.go` 在 `-config` 加载时记录绝对路径与 inline/`aclfile`
   模式，注入 Handler（回调接口，避免 `internal/server` import `main`）；未通过 `-config`
   启动时 `CONFIG REWRITE` 保持现有错误 `ERR The server is running without a config file`。
2. **inline 模式（无 `[acl].file`）**：取 ACL Registry 的不可变快照，按 canonical order 生成
   全部 `user ...` 行（含 `default`、哈希、selector），写入 `[acl].users` TOML 字符串数组；
   重启后 `loadConfigFile` + ACL parser 还原等价状态。`BOLTDB_PASSWORD` 兼容桥产生的口令
   哈希同样进入快照被回写（明文不落盘）；显式 ACL 配置优先规则不变。
3. **aclfile 模式**：`CONFIG REWRITE` 保留配置文件现有内容与 `[acl].file`（只做校验与
   原子回写/版本化重写），绝不添加 `users`、不写/不改 `aclfile`；ACL 持久化仍由
   `ACL SAVE` 负责。
4. **TOML 重写策略（保留注释/其它内容）**：BurntSushi/toml 只有 Decode/Encode，没有保留
   注释的 AST，因此不用于改写。2026-12-22 调研后的首选方案：新增 `internal/configfile`
   适配层，引入 `github.com/pelletier/go-toml/v2/unstable/edit`（固定 pseudo-version
   `v2.4.4-0.20260718201843-686c980c4758`，MIT，Go ≥1.21，无运行时依赖）：
   `edit.Parse(existingBytes)` → `doc.Set([]string{"acl", "users"}, users)`（已存在则只替换
   value 字节，缺失时自动创建 `[acl]` 表；保留其余注释/空白/节顺序）→ `doc.Bytes()` → 重新
   `loadConfigFile`+ACL 解析校验 → 同目录临时文件 + fsync + rename 原子替换；保持原文件权限
   （新文件回退 0600）。已知限制：被替换的 `users` 数组内嵌注释不保留（与 Redis 重写整行
   一致）；库为 `unstable` 且尚未进入 tag release，需锁 pseudo-version 并通过适配层隔离，
   待上游发版后切回正式版本。候选对比：`github.com/stricttools/go-toml-edit` v0.8.0 功能可用
   但预 1.0 频繁破坏性变更且仓库当前无法访问（供应链风险）；`GuanceCloud/toml` v1.2.5 整文件
   重编码会改缩进/清零未填字段且停留 2023 年；`pelletier/go-toml` v1 已弃用；若项目
   政策不接受 unreleased 依赖，则退回自写限定范围更新器（仅需单测扫描 TOML 结构），不采用
   丢注释的整文件重编码。
5. **并发与失败**：`CONFIG REWRITE` 与 `ACL SETUSER/DELUSER/SAVE/LOAD` 共用持久化互斥（或
   在快照/写盘边界串行化），写入失败保持原配置与内存状态不变；`CONFIG REWRITE` 成功回 `OK`。
6. **非 ACL 配置项范围与难点**：Redis `CONFIG REWRITE` 会回写所有运行时可改配置及 CLI 覆盖；
   BoltDB 当前 `Config` 仅有 `server/memory/replication/tls` 启动字段，`slowlog-*`/`maxmemory`
   等 `CONFIG SET` 参数没有 TOML 字段映射，且 CLI > config 覆盖值未统一快照。本期承诺
   **ACL inline 用户 + 保留现有 TOML 配置内容**的 Redis 兼容；若 reviewer 要求 `slowlog-*`、
   `maxmemory`、运行时 `REPLICAOF` 等也持久化，需要先补 effective-config 快照与字段映射，
   难度/改动面更大，作为可单独评估的扩展（实现中若发现必须一并做才能通过真实客户端
   验证会及时提出）。
7. **安全**：写入内容只有 `#hash` 无明文口令；配置文件含凭据哈希，文档建议 0600；错误信息
   不打印配置内容/口令。

## 5. 分阶段实施计划

> 每阶段独立提交、可回滚；M1/M2 为同一功能闭环，不建议单独部署 M1 到生产。
> 所有 Go 测试按 AGENTS.md 在 **118 编译容器**执行；2.16 只部署不跑测试。

### M0 契约冻结 + 唯一命令目录（规模：M）

**交付物**

1. 契约矩阵文档/测试夹具：`docs/audits/acl-contract-matrix-*.md`（或并入本计划附录），
   覆盖 §3 条目 + 未决边缘（错误优先级、事务混合、订阅撤销、`no_auth` 与命令 ACL 边界、
   `RESET` 完整状态、`CLIENT KILL USER`、脱敏规则、ACL SAVE 格式/重启、`CONFIG REWRITE`
   的 inline/aclfile 两模式与 TOML 保留注释/转义/并发写入夹具）。
2. `internal/acl` 的基础类型接口草案（不接运行路径）+ 命令目录 `command_catalog.go`
   （所有 dispatch 命令/子命令、类别、key spec/动态提取器、channel spec、`no_auth`）。
3. `COMMAND GETKEYS` 切换目录提取器；`ACL CAT` 类别/成员来源切到目录；启动/测试覆盖守卫。
4. 现有 `commandRegistry`/`cmdInfo` 迁移策略（保留 `COMMAND INFO/DOCS` 输出字段兼容）。

**验证门槛**：目录覆盖率测试 100%（dispatch ↔ catalog 双向无遗漏/重复）；命令元数据
差分矩阵（类别、arity、GETKEYS 样本、无 key 命令显式声明）通过；现有 RESP/COMMAND 测试
按新目录更新且全绿；M0 不改变正常鉴权行为（除已声明的文档/契约对齐测试准备）。

### M1 ACL 策略引擎 + 持久化 + 管理命令（规模：L）

**交付物**

1. `internal/acl` 完整实现：规则解析/原子 SETUSER、用户/口令/SHA-256/nopass、命令/类别/
   子命令/首参位图、key 模式、channel 模式、selector、canonical 序列化、limits、ACL Log
   （含聚合/环形/清空/计数语义）、aclfile 解析与原子写、`GlobMatch` 共享。
2. `[acl]` 配置加载、`BOLTDB_PASSWORD` 兼容桥、启动 fail-fast；`main.go`/`config.go` 接线。
3. ACL 管理命令全量重写：`SETUSER/DELUSER/GETUSER/LIST/USERS/WHOAMI/CAT/GENPASS/DRYRUN/
   LOG/SAVE/LOAD/HELP` 的 RESP2/RESP3 形状、错误文案、原子性与审计；
   `ACL DRYRUN` 共用策略评估。
4. 旧 `handleACL`/`aclGetUser` 硬编码行为移除；`docs/dev/compatibility.md` 声明边界更新。

**验证门槛**：纯包单元测试（规则表/顺序/失败回滚/规范序列化 round-trip/口令恒定时间/
并发快照）+ 管理命令 RESP/差分夹具（Redis 8.2.1 探针）；保存→重启→加载集成测试；
无 aclfile 错误文案兼容；pre-fix 判别测试先红后绿（SETUSER 原子、selector、`%R/%W`、
canonical 输出等）。此阶段不改变默认连接鉴权（等待 M2 网关一次性启用）。

### M2 认证会话 + 统一鉴权门禁（规模：L）

**交付物**

1. `connState` principal 模型、auto-login、`AUTH/HELLO/RESET` 完整语义、`BOLTDB_PASSWORD`
   兼容行为；移除 `authenticated bool`。
2. `authz.go`：认证前解析/arity 优先级、命令/子命令/首参/selectors/key/channel 评估、
   NOPERM 文案、ACL Log 四类拒绝事件；`no_auth` 命令与认证门禁。
3. 路径接线：`executeCommand`、RESP2 Pub/Sub 受限路径、事务队列/EXEC 快照与重校验、
   阻塞命令、`PSYNC/SYNC/REPLCONF` 特殊路径、`MONITOR/SLOWLOG` 脱敏、`CLIENT INFO/LIST`
   `user=`、`CLIENT KILL USER`、`DELUSER`/channel 撤销连接处理。
4. 并发与锁审计：ACL Registry 快照、连接注册表交互、订阅撤销无死锁/无 goroutine 泄漏。

**验证门槛**：契约矩阵（认证/错误优先级/事务/通道/PUBSUB/selectors/key 读写模式）差分
0 未声明差异；`TestACLAudit_*` 与 pre-fix 判别守卫全绿；server 包 short/race 全绿；新增
集成测试覆盖多用户认证、ACL 变更即时生效、DELUSER 断连、Pub/Sub 权限与撤销、事务撤销。

### M3 复制/迁移/运维集成 + 脱敏收口（规模：M）

**交付物**

1. 复制：`masteruser/masterauth` TOML 配置；从节点握手先 `AUTH`（顺序/错误处理/重连退避
   与不记录口令）；主节点 `PSYNC/SYNC` 经统一认证/ACL；复制所需权限文档与示例。
2. 迁移/集群：`MIGRATE` 源键 key 权限与 `AUTH/AUTH2` 脱敏；跨节点目标 ACL 集成测试；
   `CLIENT KILL USER` 与集群/重定向顺序核对。
3. 运维与持久化：`CONFIG REWRITE`（捕获 `-config` 路径/模式；inline 模式回写 `[acl].users`、
   aclfile 模式不写用户且不触碰 aclfile；TOML 保留注释/其它内容 + 重新解析校验 + 原子替换）；
   启动/`ACL SAVE/LOAD` 文件权限与失败路径、`CONFIG GET aclfile`、旧环境 `BOLTDB_PASSWORD`
   兼容回归、部署文档/配置示例、兼容性文档完整更新。
4. 日志/监控敏感信息扫描：全路径脱敏（MONITOR/SLOWLOG/启动日志/错误日志/ACL LOG）。

**验证门槛**：118 上复制认证集成（isolated 实例/不依赖 2.16）、重启持久化集成、
`CONFIG REWRITE` 集成（带注释/多行数组的配置文件；inline 模式重写后重启认证/权限/selector
保持；aclfile 模式不改 aclfile/不增 users；无 `-config` 仍报原错；只读/非法 TOML 不改原文件）；
`MIGRATE` 既有回归与 key 权限新增用例；全仓日志/响应扫描断言不含测试口令；
`cmd/integration` 相关共享/隔离服务器测试通过；文档静态检查通过。

### M4 全量验证、性能与发布收口（规模：M）

**交付物**

1. 118 全量门禁：`go test -race -timeout 3600s -p=1 ./internal/... ./cmd/integration/...`
   （测试前后按 AGENTS 清理 118 工作区残留），增加 ACL 回归到合适 tier（CI 不跑重测试的
   现状下明确由 118 门禁覆盖）。
2. 静态门禁：`gofmt -l .`、`go fix -diff ./...`、`go vet`、生产/测试双 `golangci-lint`、
   `govulncheck`；`go test` 自身退出码判绿（不经管道伪装）。
3. 性能：默认 `default on nopass +@all ~* &*` 热路径基准（有/无 ACL 门禁；目标不出现
   可测量的吞吐/分配退化，需给出数据而非口头承诺）；多用户受限路径基准；高并发
   SETUSER+读写+订阅 race/soak。
4. Fuzz：ACL 规则解析 + aclfile 解析 + 权限评估输入 + `CONFIG REWRITE` TOML 变更夹具
   （无 panic/死循环/无界内存，输出始终可被 `toml.Decode` 与 ACL parser 接受）。
5. 文档收口：`docs/dev/compatibility.md` 标注支持面/差异（`CONFIG REWRITE` 的 inline ACL
   回写与配置字段边界、无 `scripting`、`sanitize-payload`、`ACL LOG` context 等），TODO
   候选改为已收口索引；发布说明与回滚步骤（配置/aclfile 恢复 + 二进制回滚，数据面无迁移）。

**验证门槛**：上述全部门禁绿、性能报告留档、pre-fix 守卫在修复前可复现变红（判别测试
纪律）；两次部署（118/2.16）后才算生产验证（部署动作按用户批准执行，2.16 不跑测试）。

## 6. 验证与守卫策略

1. **差分基线**：以 Redis 8.2.1 为参考，对 BoltDB 支持的命令集合生成契约矩阵；差异必须
   显式列入 `compatibility.md`（如无 Lua、无 `search`/模块类别、`CONFIG REWRITE` 只回写
   inline ACL 用户而不覆盖无 TOML 字段的运行参数、BoltDB 专有命令的 key spec 由等价类
   定义）。差分探针不在 2.16 运行。
2. **pre-fix 判别测试**：每个修复点先写能变红的测试再修（规则原子性、认证优先级、
   `%R/%W` 分配、PSUBSCRIBE 字面、DELUSER 断连、事务重校验、脱敏、PSYNC 认证等）；
   纪律沿用仓库现有 lost/audit 守卫方法。
3. **形状守卫**：ACL 全部子命令在 RESP2/RESP3 的返回 shape 加入 RESP Shape Contract
   Suite（`docs/resp-shape-contract.md`）；`ACL GETUSER` Map/Set、SELECT 范围、HELLO 响应、
   CLIENT INFO/LIST 文本报告、错误文案均覆盖。
4. **并发/资源守卫**：`-race`；并发 AUTH/SETUSER/DELUSER/SAVE/LOAD/PUBSUB 订阅与普通命令；
   goroutine 泄漏检查（沿用 goleak/现有 shutdown 守卫）；ACL parser fuzz。
5. **集成矩阵**：多用户 default/nopass/口令轮换/off/删除；selectors；key 读写混合命令族
   （string/list/hash/set/zset/bitmap/HLL/geo/stream/json/ts）；Pub/Sub 全命令；事务队列/
   EXEC 规则变化；MIGRATE 源/目标；主从认证；aclfile 重启/损坏/权限；`CONFIG REWRITE`
   inline/aclfile 两模式与 TOML 注释/多行数组/转义往返；Monitor/Slowlog 脱敏。
6. **测试执行位置**：全部 Go 测试在 118 编译容器执行（AGENTS.md 强制），使用独立工作区
   `/root/agent-workspaces/BoltDB` 与 `/root/tmp/BoltDB`、`GOTOOLCHAIN=go1.27.5`、
   `GOGC=100 GOMEMLIMIT=4GiB`；全量 `-race -p=1`。2.16 仅最终部署验证，绝不跑测试。

## 7. 风险与缓解

| 风险 | 影响 | 缓解 |
|------|------|------|
| 命令目录/提取器遗漏或语义错误 | 权限绕过或误拒（误报 NOPERM） | 双向覆盖启动校验 + 每族 key spec 审计 + 差分矩阵 + 针对动态命令的专用提取器单测 |
| 鉴权门禁顺序改变现有错误行为 | 兼容性回归（测试/客户端依赖旧错误顺序） | M0 先冻结优先级矩阵；保留现有 handler arity 防御；对现有测试的变更有逐项说明 |
| 事务 queue/EXEC 竞态 | 规则变化期间越权执行 | 入队快照 + EXEC 重评估；失败返回对齐 Redis；并发 race 测试 |
| Pub/Sub/连接撤销死锁或泄漏 | 连接挂起、goroutine/订阅计数泄漏 | ACL 锁外执行取消；快照读无锁；复用现有 shutdown/context 取消；订阅撤销集成 + goleak |
| 敏感参数泄漏 | 口令进 MONITOR/SLOWLOG/日志 | 统一 redaction helper + 全路径测试；ACL SETUSER/HELLO/AUTH/MIGRATE/CONFIG 口令覆盖 |
| 持久化写坏 aclfile | 重启无法认证/配置丢失 | 原子临时文件+fsync+rename；LOAD 全量验证后切换；失败保留旧状态；文件权限 0600 |
| TOML `CONFIG REWRITE` 破坏配置/注释 | 重启失败或丢配置 | `internal/configfile` 封装 pelletier `unstable/edit`：仅重写 `acl.users` value；输出由现有 `loadConfigFile`+ACL 解析重校验；全量夹具 + fuzz；锁 pseudo-version，上游发版后升级 |
| pelletier `unstable/edit` 为未发版 API / 变更 | 升级时编译/行为变化 | 固定 pseudo-version（现有行为可复现）+ 单点适配层隔离 + round-trip/回归守卫；若项目不接受 unreleased 依赖，M0 决策改自写限定更新器 |
| 复制握手认证影响重连 | 从节点无法同步/反复 FULLRESYNC | 握手顺序与重连退避集成测试；认证失败不计入疯狂重试；可回退配置 |
| 热路径性能退化 | 默认用户吞吐下降 | 快照指针 + 编译位图；默认 unrestricted 快路径；M4 前后基准数据门槛 |
| 范围膨胀 | 工期不可控 | 明确 §2.2 边界；Lua/模块不做；`CONFIG REWRITE` 先完成 ACL inline 回写，全量运行参数回写作为可评估扩展；M0–M2 先闭环核心，M3 运维补齐 |

## 8. 验收标准（Definition of Done）

- [ ] 多用户规则、口令、selectors、`%R/%W`、channel、ACL 管理命令全部通过 Redis 8.2.1
      契约矩阵与 RESP2/3 形状守卫；`ACL SETUSER` 原子失败、规则顺序语义正确。
- [ ] `AUTH`/`HELLO AUTH`/`RESET`、初始 auto-login、`BOLTDB_PASSWORD` 兼容、
      `off`/`DELUSER`/规则变更即时生效与连接清理全部通过。
- [ ] 所有命令路径（含 RESP2 Pub/Sub 受限、事务、阻塞、`PSYNC/SYNC`）无 ACL/认证旁路；
      未知命令/arity/NOAUTH/NOPERM 优先级与 Redis 基线一致。
- [ ] `ACL LOG` 四类事件、聚合/限制/RESET、脱敏和 `CLIENT INFO/LIST user=`、`CLIENT KILL
      USER` 通过；日志/监控/慢日志不含测试口令。
- [ ] `[acl] users/file`、`aclfile` 原子 SAVE/LOAD、重启恢复与失败保留旧状态通过；
      无 aclfile 报错与 Redis 文案一致；`CONFIG REWRITE` 在带 `-config` 的 inline 模式正确
      回写 `[acl].users`（保注释/其它配置、重启恢复），aclfile 模式不触碰 aclfile/不写
      users，无配置文件保持原错；ACL 不进数据/RDB/复制。
- [ ] 从节点 `masterauth/masteruser` 握手、主节点复制命令 ACL 门禁、`MIGRATE` 源键权限与
      AUTH2 脱敏通过集成测试。
- [ ] 118 全量 `-race -p=1` 门禁 + 静态门禁全绿；默认用户热路径基准无退化；fuzz 无 panic/
      内存放大；`docs/dev/compatibility.md` 与 `TODO.md` 收口完成。
- [ ] 发布前经用户批准后部署 118 与 2.16（默认配置行为不变；仅在配置 ACL 后启用多用户
      能力），并按流程记录部署结果。

## 9. 待决项（M0 开始前/内锁定）

> 已决策：inline `[acl].users` 持久化按 Redis 8.2.1 兼容实现 `CONFIG REWRITE`（见 §4.8）；
> inline 模式回写全部用户，aclfile 模式不触碰 aclfile/不写 users；无配置文件的既有错误保留。

1. **资源上限具体数值**（已决策并实现，2026-12-23，见 `internal/acl/limits.go`）：
   用户总数 ≤1024、用户名 ≤256 字节、单次 SETUSER 规则 ≤16384、selector ≤256、
   单规则集 key/channel 模式各 ≤4096、单模式 ≤512 字节、口令哈希 ≤64、命令规则展示
   条目 ≤8192、aclfile ≤10 MiB；ACL LOG 上限 128（已有）。超限返回明确错误，跨调用
   累计同样受限；判别测试 `internal/acl/limits_test.go`（pre-limit 全红）+ fuzz 守卫。
2. **`sanitize-payload` 行为**：保留 flag 兼容输出；是否需要实现 Redis 的 payload 清理
   语义（BoltDB 无 Lua/module）由 M0 差分结论决定并在文档声明。
3. **脱敏清单细节**：`CONFIG SET masterauth/masteruser` 配置项需先决定是否暴露；`MIGRATE`
   之外管理命令中的口令参数按 M0 扫描清单固化，默认全部替换 `(redacted)`。
4. **`CONFIG REWRITE` 非 ACL 字段范围确认**：本期按 §4.8 只承诺 inline ACL 回写 + 保留
   其余配置；是否需要 `slowlog-*`/`maxmemory`/运行时 `REPLICAOF` 等全量 effective-config
   回写，M0 评审时确认（若需要则先补字段映射层，单独评估工作量）。

## 10. A/B 收尾实施记录（2026-12-23）

按 TODO「同意建议」推进 A（ACL 收尾三小项）+ B（channel 逐订阅复核），均已实现并在 118 验证。

### A1 解析 fuzz（`internal/acl/fuzz_test.go`）

`FuzzSetUserRules` / `FuzzUserLines` / `FuzzGlobMatch` 三目标，118 各 `-fuzztime=20s`：
分别约 239 万 / 176 万 / 170 万次执行，**0 panic / 0 失败**。输入超 4096 字节跳过以保迭代率。

### A2 默认用户热路径基准（`internal/server/bench_acl_test.go`）

新增 `BenchmarkACLGate_DefaultUser/CheckAuth/RestrictedUser`。为消除门禁开销，`authorizeCommand`
改为连接级快路径：按 `(principal, ACL generation)` 缓存「全放行」判定，命中即跳过目录解析与
规则评估（AUTH/HELLO/RESET 改 principal、SETUSER/DELUSER/LOAD/SetDefaultPassword 递增
generation 均使缓存失效；回归 `TestACLFastPathCacheInvalidation`）。

118 实测（`-benchtime=2s`，对比基线 = pre-ACL `9fb0027` 同机同参数）：

| 基准 | pre-ACL | 优化前 ACL | 优化后 ACL | 分配变化 |
|---|---|---|---|---|
| `ACLGate_DefaultUser` | — | 134.2 ns / 1 alloc | **14.05 ns / 0 alloc** | 门禁本身零分配 |
| `ACLGate_CheckAuth` | — | 30.16 ns / 0 | 29.38 ns / 0 | — |
| `ExecuteCommand_SET` | 16002 ns / 104 alloc / 3064 B | 15592 ns / 105 | 16087 ns / **104 / 3064 B** | **与基线完全一致** |
| `ExecuteCommand_GET` | 3097 ns / 36 alloc / 1144 B | 3561 ns / 37 | 3320 ns / **36 / 1144 B** | **零额外分配** |
| `ExecuteCommand_PING` | 256.4 ns / 2 alloc / 32 B | 498.6 ns / 3 | 332.0 ns / **2 / 32 B** | **零额外分配** |

结论：默认全放行用户**无分配回归**，SET 吞吐与基线持平（ns 在噪声内）；GET/PING 仅余
~43 ns 认证门禁 CPU 开销（CheckAuth 29 + 快路径 14）与测量方差。受限用户路径 ~274 ns / 4 alloc
（key 提取 + 模式匹配，非快路径，符合预期）。

### A3 运行时 `CONFIG SET/GET masteruser/masterauth`

`configGetAll` 暴露 `masteruser`/`masterauth`；`CONFIG SET` 单参更新保留另一参数当前值，
写入 `ReplicationManager`（权威源，后续 REPLICAOF 握手 AUTH 即时生效）；无复制实例退回
Handler 回退字段。`MONITOR`/`SLOWLOG` 对 `CONFIG SET masterauth/masteruser` 脱敏。
回归 `TestACLConfigSetGetMasterAuth`。

### B channel 规则变更逐订阅复核

Redis 8.2.1 raw-RESP 探针定论：channel 权限变化时，**只要该用户任一现有订阅不再被允许即断开
整个连接**（不做部分退订）；全部订阅仍被允许的连接存活。据此把原「一律断开该用户所有订阅连接」
改为逐订阅复核：`Subscriber.SubscriptionSnapshot()`（store，内部锁快照）+ `User.AllowsChannel`
（glob）/ `User.AllowsPatternLiteral`（PSUBSCRIBE 字面匹配）；仅断开存在失权订阅的连接。
回归 `TestACLChannelRuleChangePerSubscriptionRecheck`（存活/断开/字面模式/未订阅连接四类）。

## 11. 发布前硬化（2026-12-23，第一波）

按排期推进发布前硬化，一次提交收口 #1–#4：

1. **资源上限（DoS 硬化）**：`internal/acl/limits.go` 定义并强制——用户总数 ≤1024、
   用户名 ≤256B、单次 SETUSER 规则 ≤16384、selector ≤256、单规则集 key/channel 模式各 ≤4096、
   单模式 ≤512B、口令哈希 ≤64、命令规则展示条目 ≤8192、aclfile ≤10MiB（ACL LOG 128 已有）。
   超限返回明确错误（`Too many ...`/`Pattern too long`/`Username too long`/`maximum number of
   ACL users (1024) reached`/`acl file too large`），跨调用累计同样受限。判别测试
   `limits_test.go` 在 pre-limit worktree 全红、主树全绿。
2. **RESP Shape Contract Suite**：ACL 全子命令纳入 `TestRESPShape_ACL_*`（GETUSER RESP2
   NestedArray/RESP3 Map+Set、不存在用户 nil/Null、LOG 20 字段条目、SETUSER/DELUSER/USERS/
   GENPASS/DRYRUN、NOPERM/NOAUTH 错误形态）。
3. **并发 race/soak**：`TestACLConcurrentMutationAndAccess` 8 goroutine×150 迭代混合
   SETUSER/DELUSER/GETUSER/LIST/WHOAMI/AUTH/SET/GET/SUBSCRIBE/PUBLISH/UNSUBSCRIBE/SAVE/LOAD，
   -race 无竞争，风暴后 default 完整、稳定用户权限确定性可评估。
4. **序列化往返 fuzz**：`FuzzUserLineRoundTrip`（118 20s 163 万次）与
   `FuzzConfigRewriteACLRoundTrip`（20s 24 万次）均 PASS。fuzz 暴露并修复两个真实缺陷：
   - **二进制模式破坏**：`splitACLLine`/`aclQuoteIfNeeded` 原用 rune 迭代 + `WriteRune`，
     非法 UTF-8 字节被展开为 U+FFFD（3 字节），破坏模式内容与长度 → 改字节级处理。
   - **selector 引号剥离**：顶层 `splitACLLine` tokenize 剥引号，含空格/二进制模式的 selector
     丢失内部引号无法重解析 → parenDepth>0 时保留引号/转义字符，交内层 splitACLLine 处理。
   - 含空格/引号/反斜杠/二进制的 key/channel/命令 token 现按双引号包裹并转义 `\` 与 `"`，
     canonical `user ...` 行可被 ACL parser 无损重解析（`TestACLQuotedPatternRoundTrip` 守卫）。

验证：118 定向（acl race + 双 fuzz 20s + server race）全绿；静态门禁 gofmt/双 lint/go fix/vet/
govulncheck 全绿；118 全量 `-race -p=1` 门禁见提交记录。
