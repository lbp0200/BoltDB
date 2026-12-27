# R3 Lua 阶段 4：脚本安全与复制语义（2026-12-27）

## 1. 范围与结论

完成 Lua 阶段 4 的可验证子集：脚本管理命令限制、脚本内 ACL、以及
`redis.set_repl`/`redis.replicate_commands` 的 effects-replication 支持。
`REPL_ALL` 与 `REPL_REPLICA` 可用；`REPL_NONE` 与 `REPL_AOF` 明确返回不支持，
未将 BoltDB 的 commit-time `REPLLOG_` 伪装成可关闭的 AOF/本地写模式。

本工作包未发版、未部署；线上仍为 v8.65.0。

## 2. Redis 8.2.1 探针结论

- 脚本内 `CONFIG`、`CLIENT`、`REPLICAOF`/`SLAVEOF`、`SCRIPT`、`FUNCTION`、`EVAL`、
  `EVALSHA`、`SHUTDOWN`、`ACL`、`SAVE`、`BGSAVE`、`MONITOR`、`SUBSCRIBE`、`MULTI`、
  `WATCH`、`DEBUG`、`MODULE`、`AUTH`、`HELLO` 等返回
  `ERR This Redis command is not allowed from script`。
- `FLUSHDB`/`FLUSHALL`、`PUBLISH`、`SET`、`GET`、`SELECT`、`MIGRATE`、`PUBSUB` 等并非一律禁止。
- 脚本内 key/channel ACL 拒绝为 `ERR ACL failure in script: No permissions to access a key/channel`；
  命令 ACL 拒绝为 `ERR ACL failure in script: User <u> has no permissions to run the '<cmd>' command`。
- `REPL_ALL=3`、`REPL_AOF=1`、`REPL_REPLICA=2`、`REPL_NONE=0`；`set_repl` 返回 nil，
  `replicate_commands()` 返回 1；非法 flags 使用指定错误文案。
- 主从 + AOF=off 探针：NONE/AOF 不到副本，REPLICA/ALL 到副本。

## 3. Pre-fix 判别证据

新增 `internal/server/lua_security_test.go` 与 `lua_replication_test.go`：

- 管理命令用例旧实现返回实际命令结果/普通错误，未统一拒绝；嵌套 EVAL 还在 `scriptMu`
  上自死锁（测试超时栈证实）。
- ACL 用例旧实现返回普通 `NOPERM`，与 Redis 脚本专用错误不符。
- 复制 API 旧实现无常量/`set_repl`，模式传播测试失败。

## 4. 实现

- `luaScriptCommandAllowed`：拒绝管理、复制拓扑、连接状态、事务控制与嵌套脚本命令；
  保留数据命令、FLUSHDB/FLUSHALL、PUBLISH 等允许路径。
- `connState.inScript`：脚本内部连接继承调用者 principal，同时把 ACL 拒绝映射为
  `aclScriptDenyError` 的脚本专用文案；不改变顶层 NOPERM。
- `redis.REPL_*`、`redis.set_repl`、`redis.replicate_commands`：实现常量、返回值和非法 flags 校验。
- `luaSandbox.replicationEffectsEnabled`：未设置时默认 effects；ALL/REPLICA 走原有传播。
- `REPL_NONE`/`REPL_AOF`：明确返回 `ERR REPL_NONE and REPL_AOF are not supported by BoltDB`，
  不写本地数据、不改变复制日志、不影响其它连接。

### 架构边界

曾评估用脚本作用域锁把 local-only 提交改为 NOOP，但该方案会让脚本自身 commit 与
RWMutex 写锁重入死锁，已撤回，未保留全局关闭复制或删除 REPLLOG 的危险 workaround。
当前 commit-time REPLLOG 与 feed 复制绑定，若未来要支持 NONE/AOF，需要独立的按请求
提交上下文/日志策略设计与专门回归，不可用全局开关代替。

## 5. 验证（118 编译容器，全部 `-race`）

| 门禁 | 结果 |
|---|---|
| 管理/嵌套/允许命令/ACL 定向 | PASS，1.119s |
| `internal/server` 全包（安全阶段） | PASS，35.054s |
| Lua/ACL 相关集成 | PASS，9.295s |
| 复制 API/模式定向 | PASS，1.111s |
| `internal/server` 全包（最终第三次） | PASS，35.668s |
| `internal/store` 全包 | PASS，97.476s |
| `internal/replication` 全包 | PASS，56.372s |
| gofmt / 生产 lint / 测试 lint | 无格式输出；均 0 issues |
| `go fix -diff` / `go vet` | 无 diff / PASS |
| govulncheck | No vulnerabilities found |

前两次最终 server 全包仅出现既有 `TestMaxmemoryEvictionVolatileOnly` 条件失败；该用例定向
连续 3 次通过，第三次标准全包通过，未修改淘汰断言或将其忽略。

## 6. 后续边界

- 本阶段不声明支持 `REPL_NONE`/`REPL_AOF` 的本地-only 语义；调用方会收到明确错误。
- 未扩展 Lua function flags（如 `no-writes`）或三语言客户端新用例；若生产脚本需要这些能力，
  另立小工作包。
- 未做发版全量门禁/soak；进入发版时按 R1 清单重新执行。
