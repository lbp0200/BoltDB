# 三语言客户端兼容套件扩充（2026-12-23）

## 目标

把近期已验证成果（ACL 第三波、bitmap 审计修复、CONFIG REWRITE、命令面 GETKEYSANDFLAGS）
固化进 redis-py / node-redis / redis-cli 三套客户端兼容套件，形成**客户端库 + wire 协议**
视角的持续回归防线（与 Go 测试互补：RESP 形态、类型转换、客户端库特定行为）。

核查发现的空白：三套件在 ACL / CONFIG / GETKEYS 领域用例均为 0，node/cli 的 bitmap 为 0。

## 扩充内容（三套件对齐）

| 领域 | 用例 |
|---|---|
| **BITMAP EDGE** | BITFIELD `#N` 类型宽度偏移（BM-01）、OVERFLOW FAIL 应用于 SET（BM-02）、missing 键全 FAIL 仍建零串（BM-03） |
| **COMMAND GETKEYSANDFLAGS** | GETKEYS（SINTERSTORE 源/目的）、SET=`OW update`、SET GET=`RW access update`、LMOVE src=`RW access delete`/dest=`RW insert`、STRLEN=`RO`（无 behavior） |
| **CONFIG / CLUSTER edges** | CONFIG SET/GET 运行态、CONFIG REWRITE 无 config 文件报错、CLUSTER standalone 报 cluster disabled |
| **ACL** | WHOAMI/SETUSER/USERS/GETUSER/DELUSER、受限用户连接级权限强制（SET 无权限拒绝、越界 key 拒绝、pattern 内 GET 允许） |

CLUSTER 子命令功能（REPLICAS/DELSLOTSRANGE/SET-CONFIG-EPOCH）需集群模式实例，standalone
套件无法覆盖，由 Go 集群测试承担；此处仅断言 standalone 下的错误路径与 Redis 一致。

## 结果

| 套件 | Total | Pass | Fail |
|---|---|---|---|
| redis_py_compat.py | 270 | 270 | 0 |
| redis_node_compat.mjs | 144 | 144 | 0 |
| redis_cli_compat.sh | 118 | 118 | 0 |

## 踩坑记录（客户端库特有，Go 测试覆盖不到）

1. **redis-py 的 `COMMAND` 内置 `parse_command` 回调**：对任何 `COMMAND` 子命令都假定
   COMMAND INFO 结构，误解析 GETKEYS/GETKEYSANDFLAGS 的 key 列表（IndexError）。
   → 用原始 connection（`conn.send_command`/`read_response`）绕过回调。
2. **连接池下显式 `AUTH` 是 per-connection 状态**：`rb.execute_command("AUTH")` 后，
   后续命令换连接即失效（以 default 执行，权限强制看似失效）。
   → 用 `username`/`password` 构造参数，让每个连接自动认证。
3. **redis-py 把 NOPERM 映射为 `NoPermissionError`，`str(e)` 不含字面 "NOPERM"**（前缀剥离）。
   → 断言异常**类型**（`isinstance(e, NoPermissionError)`）而非消息子串。
   （redis-cli 与 node-redis 保留 NOPERM 文本，不受此影响。）
4. **node 套件 `check()` 不接受 null actual**（`actual !== null` 恒 false）。
   → nil 断言用专用 `checkNil()`。
5. **bgrun 的 `... | tail`/`; tail` 会把失败伪装成 exit 0**：套件结果必须取 `cmd >log; ec=$?`
   的真实退出码，不能看序列最后一个命令的 exit code。

## 交付物

- [scripts/redis_py_compat.py](../../scripts/redis_py_compat.py)：+4 测试函数（bitmap_edge /
  command_keyflags / config_cluster / acl），注册进 `run_all`。
- [scripts/redis_node_compat.mjs](../../scripts/redis_node_compat.mjs)：同 4 函数。
- [scripts/redis_cli_compat.sh](../../scripts/redis_cli_compat.sh)：section 15–18。
