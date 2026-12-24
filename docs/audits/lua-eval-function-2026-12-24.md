# B6 阶段 1：Lua / EVAL / EVALSHA（纯 Go 沙箱 + 原子执行 + effects replication）（2026-12-24）

按方案 `docs/plans/lua-eval-function-design.md` 实施阶段 1：
**EVAL/EVALSHA/EVAL_RO/EVALSHA_RO + SCRIPT 管理 + redis.call/pcall + 原子执行 +
effects replication + 完整类型转换**，基于 gopher-lua 纯 Go 沙箱。

## 实现

### 沙箱（`internal/server/lua_sandbox.go`）

- `github.com/yuin/gopher-lua` v1.1.2（纯 Go 无 CGO，Lua 5.1 与 Redis 内嵌一致）。
- `redis.call` / `redis.pcall`：经 `executeCommand` 走**真实写路径**，内部
  `connState.inExec=true` 直接分发（不入事务队），继承调用者 principal/RESP 版本。
- 类型转换 `respToLua` / `luaToRESP`（**逐项实测 Redis 对齐**）：

| RESP | Lua | 实测依据 |
|---|---|---|
| SimpleString（status） | `{ok=...}` 表 | `type(redis.call SET)==table`、`r.ok=="OK"` |
| Error | `{err=...}` 表 | redis.pcall 返回 `{err=}` |
| BulkString | string | `type(GET)==string` |
| nil bulk / Null | `false` | `GET 不存在` 时 `v==false` 生效 |
| Integer | number | `type(INCR)==number` |
| Array / NestedArray | table（1-based） | LRANGE/HGETALL 转换 |
| Lua `return true` | Integer 1 | — |
| Lua `return false`/`nil` | Null | — |
| Lua number（整数/浮点） | Integer / Double | — |

- **错误格式对齐 Redis**：清理 gopher-lua 错误的 `\nstack traceback`（RESP 错误不能含换行），
  区分 redis.call 命令错误（`ERR <msg> script:...`）与 `error()`（`ERR user_script:<line>: x script:...`）。

### EVAL handler（`internal/server/lua_commands.go`）

- EVAL/EVALSHA/EVAL_RO/EVALSHA_RO + SCRIPT LOAD/EXISTS/FLUSH。
- **原子执行**：`Handler.scriptMu` 脚本全局互斥锁（对齐 Redis 单线程语义）。
- **effects replication**：redis.call 的写命令经 `propagateCommandResult` 传播
  （processRequest 在 executeCommand 外层做传播，redis.call 绕过需自行传播）。
- **Cluster 约束**：EVAL 前 `checkAndHandleMultiKeyRedirect` 对 KEYS 同槽校验。
- **EVALSHA**：SHA1 缓存（EVAL 也写入缓存），NOSCRIPT 错误。
- **EVAL_RO**：写命令拒绝 `ERR Write commands are not allowed from read-only scripts.`。

### 注册

dispatch（`dispatchLua`）+ registry（5 命令）+ ACL `@scripting` 类别 + 命令数 289→294。

## 验证

- **本机端到端 + raw socket 对照 Redis 8.2.1**：
  - 类型转换全对齐（1/{1,2,x}/{ok}/{err}/true/false/nil/1.5）。
  - `return redis.call(SET)` → `+OK`（SimpleString）、`type==table`、`r.ok=="OK"`。
  - 复杂脚本（for RPUSH + LRANGE）→ `1,2,3,4,5` 与 Redis 一致；HGETALL → 4 元素。
  - 错误格式：INCR 非整数 / error() / 只读拒绝 / NOSCRIPT 全部对齐。
- **effects replication**：master EVAL SET/RPUSH → replica GET/LLEN 可见（本机主从 + 集成测试）。
- **测试**：server 6 测试（EvalTypes/KeysArgv/RedisCall/ScriptCache/EvalReadOnly/Errors）+
  集成 `TestLuaEvalReplication`，118 `-race` 全 PASS。

## 五个设计点落实

| 设计点 | 状态 |
|---|---|
| 原子执行 | ✅ scriptMu 全局互斥锁 |
| effects replication | ✅ redis.call 真实写路径 + propagateCommandResult |
| SCRIPT KILL | ⏳ 阶段 2（当前无超时中断，依赖连接 ctx） |
| 类型转换 | ✅ 全面对齐实测 |
| Cluster 约束 | ✅ checkAndHandleMultiKeyRedirect 同槽校验 |

## 已声明偏差 / 后续阶段

1. **SCRIPT KILL / lua-time-limit**：阶段 2（当前脚本超时依赖连接 context，无独立 5000ms 限制与
   SCRIPT KILL 中断）。
2. **FUNCTION / FCALL / FCALL_RO**：阶段 3。
3. **redis.* API 子集**：当前实现 call/pcall + KEYS/ARGV；`redis.log`/`redis.sha1hex`/
   `redis.error_reply`/`redis.status_reply` 待补。
4. **原子执行性能**：scriptMu 串行化所有脚本执行（对齐 Redis 单线程，但脚本执行期间
   其他脚本排队——与 Redis 一致；非脚本命令不受影响）。

## 交付物

- `internal/server/lua_sandbox.go`（沙箱 + 类型转换 + redis.call/pcall）
- `internal/server/lua_commands.go`（EVAL/EVALSHA/RO + SCRIPT）
- `handler_core.go`（scriptMu/scriptCache）、`handler_dispatch.go`、`command_info.go`、`acl_catalog.go`
- `go.mod`/`go.sum`（gopher-lua v1.1.2）
- 测试：`internal/server/lua_commands_test.go`、`cmd/integration/lua_replication_test.go`
- 方案：`docs/plans/lua-eval-function-design.md`，本报告
