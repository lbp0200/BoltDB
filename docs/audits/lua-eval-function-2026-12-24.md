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
| SCRIPT KILL | ✅ 阶段 2（runningScript + cancel + dirty 判定） |
| 类型转换 | ✅ 全面对齐实测 |
| Cluster 约束 | ✅ checkAndHandleMultiKeyRedirect 同槽校验 |

---

# 阶段 2 + 阶段 3 + redis.* API（2026-12-24 补齐）

## 阶段 2：SCRIPT KILL / 超时中断

**实测 Redis 语义**：无写脚本**随时可杀**（未超时/超时均 OK + `ERR Script killed by user...`）；
有写脚本**永远 UNKILLABLE**（只能等结束或 SHUTDOWN NOSAVE）；无运行 **NOTBUSY**；
脚本超时（>lua-time-limit=5000ms）后其他命令 **BUSY**（白名单 SCRIPT KILL/SHUTDOWN/连接管理）。

实现：
- `runningScriptState{cancel, dirty, startTime}` + `Handler.runningScript`（`scriptRunMu` 保护）。
- EVAL/FCALL 执行注册 `context.WithCancel` ctx（gopher-lua `SetContext`），执行后清除。
- redis.call 写命令置 `dirty=true`（SCRIPT KILL 据此 UNKILLABLE）。
- `handleScriptKill`：无运行 NOTBUSY / dirty UNKILLABLE / 否则 cancel + OK；
  context 取消映射为 `ERR Script killed by user with SCRIPT KILL... script: <sha>...`。
- **超时 BUSY**：`scriptTimedOut()`（startTime > luaTimeLimitMs），在 **executeCommand** 检查
  （非 processRequest——测试 aclTestExec 与真实客户端都覆盖），`!state.inExec` 守卫
  （EXEC 内 / 脚本内 redis.call 跳过，由外层判定），白名单 SCRIPT KILL/SHUTDOWN/AUTH/HELLO/QUIT/RESET。
- `luaTimeLimitMs` 原子配置（默认 5000ms）。

## 阶段 3：FUNCTION / FCALL

**实测**：FUNCTION LOAD 需 `#!lua name=<lib>` 头（缺则 `ERR Missing library metadata`）；
重复 LOAD 报 `ERR Library '<name>' already exists`（REPLACE 覆盖）；FUNCTION LIST 返回
library_name/engine/functions(name/description/flags)；FCALL 函数签名 `function(keys,args)`
（参数传递，非 EVAL 的全局 KEYS/ARGV）；FCALL 不存在 `ERR Function not found`；
FCALL_RO 写函数 `ERR Can not execute a script with write flag using *_ro command.`。

实现（`internal/server/lua_function.go`）：
- `luaFunctionLibrary{name, script, functions}` + `Handler.functionLibs`。
- FUNCTION LOAD：解析 `#!lua name=` 头，隔离 LState 执行库体，`redis.register_function`
  经 `__fn_registry` 表收集函数。
- FCALL：重建 LState 执行库体注册函数，取目标函数 `PCall(keys, args)`；
  复用 scriptMu + runningScript（原子执行 + SCRIPT KILL + effects replication）。
- FUNCTION LIST/DELETE/FLUSH。
- FCALL_RO 写函数拒绝（消息对齐 `write flag using *_ro`，区别于 EVAL_RO）。

## redis.* API 补全

`redis.sha1hex`（SHA1 hex）、`redis.error_reply`（`{err="ERR "+msg}`，自动加 ERR 前缀）、
`redis.status_reply`（`{ok=msg}`）、`redis.log(level,msg)` + `LOG_DEBUG/VERBOSE/NOTICE/WARNING=0/1/2/3`。

## 验证（阶段 2+3+API）

- **本机端到端**：redis.sha1hex/error_reply/status_reply/log/LOG_* 全对；
  FUNCTION LOAD/FCALL/LIST/DELETE/FLUSH/FCALL_RO 全对（与 Redis 逐条一致）；
  SCRIPT KILL（NOTBUSY/无写 OK+Script killed/有写 UNKILLABLE）+ 超时 BUSY（>5s 后 GET BUSY、
  SCRIPT KILL 放行、kill 后恢复）。
- **测试**：server 新增 4 测试（RedisAPI/Function/ScriptKill/ScriptTimeoutBusy）+
  集成 `TestLuaFunctionReplication`，118 `-race` 全 PASS（共 10 个 Lua 测试）。

## 已声明偏差 / 边界

1. **原子执行性能**：scriptMu 串行化所有脚本执行（对齐 Redis 单线程，其他脚本排队——与 Redis 一致；
   非脚本命令不受影响，除非脚本超时后 BUSY）。
2. **超时 BUSY 的"未超时阻塞"**：Redis 未超时时其他命令因单线程**阻塞**；BoltDB 并发架构下
   未超时时普通命令正常并发执行（仅超时后 BUSY），属架构差异声明。
3. **FUNCTION 库的 LState**：gopher-lua LState 非线程安全，每次 FCALL 重建 LState 执行库体
   （与 Redis 持久 Lua 环境的实现差异，语义一致）。

## 交付物

- `internal/server/lua_sandbox.go`（沙箱 + 类型转换 + redis.call/pcall）
- `internal/server/lua_commands.go`（EVAL/EVALSHA/RO + SCRIPT）
- `handler_core.go`（scriptMu/scriptCache）、`handler_dispatch.go`、`command_info.go`、`acl_catalog.go`
- `go.mod`/`go.sum`（gopher-lua v1.1.2）
- 测试：`internal/server/lua_commands_test.go`、`cmd/integration/lua_replication_test.go`
- 方案：`docs/plans/lua-eval-function-design.md`，本报告
