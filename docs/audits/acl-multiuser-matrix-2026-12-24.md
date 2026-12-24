# B3：ACL 多用户全场景集成矩阵（2026-12-24）

按 backlog `docs/plans/backlog-by-demand.md` B3 实施：多用户共存、selector 组合、
channel/key 模式交叉、事务/PubSub/复制混合权限矩阵。过程中发现并修复 3 个真实缺陷。

## 矩阵覆盖

| 测试 | 覆盖场景 |
|---|---|
| `TestACLMatrixMultiUserCoexistence` | 多用户同时在线、规则互不影响、同连接 AUTH 切换身份、RESET 回落 default、DELUSER 断开连接 |
| `TestACLMatrixSelectors` | 多 selector 并集、按命令与 key 分别判定、追加 selector、其他用户不受影响 |
| `TestACLMatrixChannelKeyCross` | key/channel 权限隔离、Pub/Sub 投递、PUBSUB CHANNELS/NUMSUB 自省过滤、PSUBSCRIBE 字面匹配 |
| `TestACLMatrixTransactionACL` | 队列期 NOPERM → EXECABORT、MULTI 中 WATCH 越权置 dirty、规则变化 → 逐命令 NOPERM、arity 先于 ACL |
| `TestACLMatrixReplicationMultiUser` | 多副本共享受限复制用户、受限应用用户写入传播、缺 +psync 的 impostor 副本拒绝 |

单元测试：`TestACLSyntaxPrecedenceBeforeAuthAndACL`、`TestACLTransactionRejectionSemantics`。

## 发现并修复的 3 个真实缺陷

### 1. 语法（未知命令/arity）先于认证与 ACL（Redis processCommand 顺序）

- **现象**：`DEL`（无参数）对无权限用户返回 NOPERM，Redis 返回 `ERR wrong number of arguments`；
  未认证连接 `BOGUSCMD` 返回 NOAUTH，Redis 返回 `ERR unknown command`。
- **根因**：`prepareCommandExecution` 先 `checkAuthentication`/`authorizeCommand`，后（仅 MULTI 入队时）
  `validateQueueCommand` 做 arity 校验。
- **修复**：新增 `validateCommandSyntax`（顶层命令用 `commandMap` arity；容器子命令用新生成的
  `aclLeafArity` 表——109 个 leaf 从 Redis 8.2.1 `COMMAND INFO` 提取），在认证/ACL 之前执行。
  `acl_leaf_arity_generated.go` 为生成文件。
- **参考**：Redis `processCommand` 先 `commandCheckExistence`/`commandCheckArity`（含子命令），
  后 `ACLCheckAllPerm`。

### 2. 事务期 ACL 拒绝不置 dirty / EXEC 被拒不丢弃事务（rejectCommand/execCommandAbort）

- **现象**：`MULTI` 中 `WATCH other`（NOPERM）后 `EXEC` 返回空数组，Redis 返回 `EXECABORT`；
  `EXEC` 被 ACL 拒绝时返回裸 NOPERM 且事务悬挂（后续 MULTI 报嵌套），Redis 返回
  `EXECABORT Transaction discarded because of: NOPERM ...` 并丢弃事务。
- **根因**：`authorizeCommand` 拒绝路径对事务控制命令（WATCH/DISCARD/EXEC）跳过 `txError` 标记；
  `EXEC` 被拒时无 `execCommandAbort` 等价物。
- **修复**：新增 `rejectCommandForTransaction`——事务期内任何预执行拒绝（语法/认证/ACL）都置
  `txError`（`inExec` 阶段除外，此时作为数组元素返回）；`EXEC` 被拒时 `resetTransaction` 并返回
  `EXECABORT ... because of: <原错误>`（剥离 `ERR ` 前缀对齐 Redis）。
- **参考**：Redis `rejectCommand` 对 `EXEC` 调 `execCommandAbort`，其他命令 `flagTransaction` 置 dirty。

### 3. `tc.ACLVersion == 0` 提前返回跳过 rules-changed 检查

- **现象**：inline 用户（启动加载后 `Generation=0`）入队的命令，在 ACL 规则变化后 EXEC 返回普通
  NOPERM 而非 `NOPERM ACLs rules changed between ...`。
- **根因**：`transactionACLChangedDenial` 开头 `if tc.ACLVersion == 0 { return nil }` 误把
  初始 generation=0 当作"未捕获版本"。
- **修复**：删除该提前返回（`prepareCommandExecution` 总是捕获 version，0 是合法的初始值）。
  由 `TestACLMatrixTransactionACL` 暴露（单元测试先用 SETUSER 建用户 generation≥1，从未触发）。

### 4.（附带）registry arity 与 handler 实际语法不一致

arity 前置后暴露出 BoltDB registry 中部分命令的 arity 与 handler 实际解析不一致
（此前 arity 仅在 MULTI 入队时校验，非事务路径从未触发，故长期未暴露）。
按 **handler 实际语法**修正 registry（TS.* 为 BoltDB 扩展，XDELEX 为 BoltDB 简化实现无 REF 参数）：

| 命令 | 旧 arity | 新 arity | handler 实际 |
|---|---|---|---|
| TS.CREATE | -4 | -2 | `len(args) >= 1`（key） |
| TS.DEL | 3 | 4 | `len(args) != 3` |
| TS.DELETERULE | 6 | 3 | `len(args) != 2` |
| TS.RANGE / TS.REVRANGE | -5 | -4 | `len(args) >= 3` |
| TS.MRANGE / TS.MREVRANGE | -5 | -4 | `len(args) >= 3` |
| XDELEX | -5 | -3 | `len(args) >= 2`（key+id，BoltDB 简化无 REF） |
| XACKDEL | -6 | -5 | `len(args) >= 4` |
| XNACK | -4 | -5 | `len(args) >= 4` |
| XCFGSET | -3 | -2 | `len(args) >= 1` |

`TestXREADGROUP_NoArgs` 期望由 "syntax error" 改为 "wrong number"——Redis 对 XREADGROUP
无参数同样报 wrong number（arity -7），原测试期望不符合 Redis 行为。

## 验证

- pre-fix 判别测试先红（`TestACLSyntaxPrecedenceBeforeAuthAndACL`、
  `TestACLTransactionRejectionSemantics`、`TestACLMatrixTransactionACL` 等）。
- post-fix：2 单元测试 + 5 集成矩阵 118 `-race` 全 PASS（`TestACLMatrix*` INTEG_EXIT:0）。
- 本机 Redis 8.2.1 与 BoltDB 差分脚本（`/tmp/diff_probes.py` 30 场景）逐场景对齐。
- 全量门禁与静态门禁：见提交记录。

## 交付物

- `internal/server/transaction_commands.go`：`validateCommandSyntax`、`checkCommandArity`、
  `unknownCommandError`、`rejectCommandForTransaction`；`validateQueueCommand` 简化；
  `transactionACLChangedDenial` 去掉 `ACLVersion==0` 提前返回。
- `internal/server/handler_dispatch.go`：`prepareCommandExecution` 在认证/ACL 前做语法校验；
  移除 `isTransactionControlCommand`（不再需要）。
- `internal/server/acl_leaf_arity_generated.go`：109 个容器子命令 leaf arity（生成）。
- `internal/server/acl_rejection_test.go`、`cmd/integration/acl_multiuser_matrix_test.go`。
