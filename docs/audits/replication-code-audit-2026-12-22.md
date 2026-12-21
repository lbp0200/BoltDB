# 复制协议命令面 代码审核报告（2026-12-22）

审核范围：`REPLICAOF`/`SLAVEOF`、`ROLE`、`WAIT`、`REPLCONF`、`PSYNC`、`SYNC`、`FAILOVER`，
涉及 `handler_dispatch.go`、`admin2_commands.go`、`replconf_commands.go`、
`replication_handler.go`、`replication_helper.go` 与 `internal/replication/replication.go`。

方法：全量静态阅读 + Redis 8.2.1 raw-RESP 差分探针（`/tmp/replication_probe_final2.py`，
80 用例，参考 Redis@16379，BoltDB@16398）；另对有效 `SYNC`、`REPLICAOF host 0`、
`MULTI` 内 `REPLCONF ACK` 做独立原始字节探针，避免改变基线实例拓扑。

## 结果总览

- 初轮 57 用例暴露 6 类客户端可见偏差：ROLE 形状、REPLICAOF 校验、WAIT 负超时、
  REPLCONF 语法/无响应语义、FAILOVER 语法/前置条件、PSYNC/SYNC 入口。
- 最终 80 用例在归一化动态 replid/offset 后，仅剩探针有意跳过的
  `REPLICAOF 127.0.0.1 0`；该项由独立集成测试覆盖。其余全部一致。
- 有效 `SYNC` 两侧均以 `$<len>\r\nREDIS...` 开头；`REPLICAOF host 0` 返回 OK、
  ROLE 显示 slave/connect（或瞬时 connecting），`NO ONE` 可恢复 master。
- `MULTI` + `REPLCONF ACK 0` + `EXEC` 的原始字节两侧一致（均为 `*1\r\n` 后无元素字节）。

## 修复清单

### P0 — ROLE 响应形状与类型

旧实现 master 只返回两元素 `[master, <bulk-offset>]`，缺副本数组；slave 固定
`connected`，offset 也误用 BulkString。现对齐 Redis：

- master：`[master, <integer-offset>, [[ip, port, integer-ack], ...]]`；
- slave：`[slave, master-ip, master-port, link-state, integer-offset]`；
- link-state 由真实重连状态映射为 `connect`/`connecting`/`sync`/`connected`；
  尚未同步且水位为 0 时 offset 为 -1；
- `ROLE` 多余参数统一报小写 `role` arity。

BoltDB 的 offset 继续使用既有 ts 域水位。主侧副本端口目前取复制 TCP 对端端口，
未把 `REPLCONF LISTENING-PORT` 持久到副本元数据（见声明偏差）。

### P0 — REPLICAOF/SLAVEOF 非法输入会污染拓扑

旧实现只检查参数不足，多余参数仍执行；非数字端口也会进入
`StartSlaveReplication` 并返回 OK。现：

- 精确两个参数，REPLICAOF/SLAVEOF 分别使用自己的小写 arity 文案；
- `NO ONE` 大小写不敏感；端口必须为严格 Redis 整数且范围 0..65535；
- 非法端口统一 `ERR Invalid master port`，且不再改变角色/启动重连；
- `COMMAND INFO FAILOVER` arity 同步由 -2 修为 Redis 的 -1。

### P0 — SYNC 旧式全量同步 wire

旧实现对有效 SYNC 只回 `ERR PSYNC is handled by the replication layer`。
现主节点将 SYNC 等价接入 `PSYNC ? -1` 的全量同步路径，但按 Redis 旧协议
**直接发送 RDB bulk，不写 `+FULLRESYNC` 状态行**。PSYNC 的 BoltDB ts 扩展保持不变。

PSYNC 参数不足改为小写 `psync` arity，非法 offset 统一
`ERR value is not an integer or out of range`。

### P1 — REPLCONF 语法与无响应语义

- 无参数返回 `+OK`；未知子命令及缺值/多值统一 `ERR syntax error`；
- `LISTENING-PORT` 校验严格整数；`CAPA` 支持 `CAPA eof CAPA psync2` 重复对；
- 普通客户端的 `ACK <offset>` 与 `GETACK <arg>` 不产生响应；
- 新增 `NoReplySignal`，与 CLIENT REPLY SKIP 分离，不吞 pipeline 下一条响应；
- 真正的主从连接仍由 `handleSlaveReplicationConnection` 专用循环处理，
  BoltDB `REPLCONF ACK <offset> <ts>` 双轨扩展不变。

### P1 — FAILOVER 语法与副本前置条件

- 无连接副本时统一 `ERR FAILOVER requires connected replicas.`；
- `ABORT` 必须独占命令；无进行中故障转移时报 `ERR No failover in progress.`；
- 补 `TIMEOUT ms` 解析与正数校验；TO 端口严格校验；
- FORCE/TIMEOUT 被接受但不改变 BoltDB 的简化故障转移模型；
- 有副本但无 TO 仍保留项目“不支持自动故障转移”的声明错误。

### P1 — WAIT 与严格整数解析

- 负超时由静默钳为 0 改为 `ERR timeout is negative`；负 numreplicas 仍按 Redis 返回 0；
- WAIT、REPLICAOF、FAILOVER、PSYNC、REPLCONF 的整数入口统一复用
  `store.ParseRedisInt64`，拒绝 `+1`、`01`、`-0`、空格及非数字尾缀。

## 声明偏差 / 协议边界

| 项 | 说明 |
|---|---|
| FULLRESYNC ts 字段 | BoltDB PSYNC 返回 `+FULLRESYNC <id> 0 <ts>`，第四 token 为既有 ts 域扩展；SYNC 不带该状态行。 |
| ACK-ts 双轨 | 真实主从连接保留 `REPLCONF ACK <offset> <ts>`；普通客户端表面行为对齐 Redis。 |
| ROLE 副本端口 | 当前取复制 TCP 对端端口，未持久化 LISTENING-PORT 宣告端口。 |
| FAILOVER 自动协调 | 无哨兵/自动故障转移；TO 简化为 REPLICAOF 目标节点，FORCE/TIMEOUT 仅解析。 |
| 从节点收到 PSYNC/SYNC | 非 master 的级联复制入口仍返回项目复制层错误，未实现 Redis 级联副本拓扑。 |

## 回归守卫

- `internal/server/replication_audit_fixes_test.go`：10 项，覆盖 ROLE master/slave 形状、
  副本行、REPLICAOF 校验与拓扑不污染、WAIT、REPLCONF 无响应及 pipeline、FAILOVER、
  PSYNC/COMMAND INFO、严格整数边界。
- `cmd/integration/replication_audit_fixes_test.go`：3 项线上 wire 守卫，覆盖
  旧式 SYNC RDB framing、ROLE 实际客户端形状、REPLICAOF port 0 与 NO ONE 恢复。
- 更新既有 ROLE 两元素断言、GETACK 旧扩展断言与 FAILOVER 无副本旧错误断言。

## 验证

- 相关包 `go test -short ./internal/server/ ./internal/replication/` 全绿。
- 聚焦新守卫与线上 wire 测试全绿。
- 最终 80 用例差分收敛；有效 SYNC/port 0 独立探针通过。
- 全量本地/远程门禁结果见提交前记录。
