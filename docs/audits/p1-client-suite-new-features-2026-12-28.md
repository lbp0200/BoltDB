# P1 三语言客户端套件新能力覆盖（2026-12-28）

## 1. 范围与结论

在 R2 客户端套件基础上补齐未发版新能力的端到端覆盖：
R3 Lua 阶段 4（管理命令/嵌套拒绝、脚本 ACL、复制 API 边界）、
R5 RDB 保留与启动恢复配置（含保留清理计数）、R4b RSS 观测字段与来源标记。
仅修改三套兼容性脚本，不改产品代码。

## 2. 新增覆盖

- `scripts/redis_py_compat.py`
- `scripts/redis_node_compat.mjs`
- `scripts/redis_cli_compat.sh`

覆盖点：

- **R3 Lua**：脚本内 `pcall(CONFIG/EVAL)` 拒绝文案、`PUBLISH` 允许；
  `REPL_*` 常量、`set_repl(REPL_ALL)` nil、`replicate_commands()`、`REPL_NONE`/`REPL_AOF`
  明确不支持、非法 flags 错误；ACL 脚本内 allowed key 与 key/channel/command 拒绝的
  `ERR ACL failure in script: ...` 文案。
- **R5 RDB**：`max-rdb-snapshots` 默认/规范化/非法值拒绝/不变式；`load-latest-rdb`
  默认/大小写规范化/非法值拒绝/不变式；INFO persistence 的
  `rdb_snapshots_pruned` / `rdb_snapshot_prune_errors`；`max-rdb-snapshots=1` 下连续两次
  SAVE 触发旧快照清理计数增长。
- **R4b RSS**：INFO memory 的 `used_memory_rss` / `_human` / `mem_fragmentation_ratio` /
  `used_memory_rss_source`；合法来源值校验，Linux `proc_statm` 要求 RSS > 0，
  非 Linux 明确不支持时 RSS = 0。

## 3. 验证结果

| 环境 | 套件 | 结果 |
|---|---|---|
| 本机 macOS 临时实例 | redis-py 6.x | **389 PASS / 0 FAIL** |
| 本机 macOS 临时实例 | node-redis | **256 PASS / 0 FAIL** |
| 本机 macOS 临时实例 | redis-cli | **188 PASS / 0 FAIL** |
| 118 Linux 临时实例（SSH 隧道客户端） | redis-py | **389 PASS / 0 FAIL** |
| 118 Linux 临时实例（SSH 隧道客户端） | node-redis | **256 PASS / 0 FAIL** |

118 Linux 实例确认 `used_memory_rss_source:proc_statm`、`used_memory_rss > 0`。
静态检查：`bash -n`、`python3 -m py_compile`、`node --check`、`git diff --check` 均通过。

## 4. 边界

- 118 容器未安装 node / redis-py / redis-cli，因此 118 上启动 Linux BoltDB 临时实例，
  由本机已安装真实客户端通过 SSH 隧道执行 python/node 套件；redis-cli 套件在
  本机临时实例上完成全量回归（含新断言）。
- 不改变任何运行时代码或兼容性声明；未发版、未部署。
