# R4b RSS 硬上限方案（2026-12-29）

> 状态：已实现并完成验收（未发版）；验收记录见
> `docs/audits/r4b-resident-hard-cap-2026-12-29.md`。

## 1. 背景与目标

R4b 已完成 RSS 真实观测：`INFO memory.used_memory_rss` 使用 Linux `/proc/self/statm`
resident pages，并暴露 `used_memory_rss_source`。但 `maxmemory` 仍只按 Go
`MemStats.Alloc` 判定，不包含 Badger mmap/页缓存/Go runtime 保留；本工作包补齐
**驻留内存（RSS）硬上限**能力，不改变默认行为。

明确不做：逐 key 精确内存记账、与 Redis `zmalloc` 逐字节对齐、AOF、LFU。
本功能是 BoltDB 扩展，不是 Redis 8.2.1 既有配置语义。

## 2. 配置契约

| 配置 | 类型 / 默认 | 语义 |
|---|---|---|
| `maxmemory-resident` | 内存值（非负整数 + k/m/g/t 可选 b），默认 `0` | RSS 上限（字节）；`0` 禁用。规范化后以字节字符串出现在 CONFIG GET/REWRITE/TOML |
| `maxmemory-strict` | `no` / `yes`，默认 `no` | `maxmemory-resident > 0` 且 RSS 观测不可用时的策略：`no` = 忽略驻留分量（仅 Alloc maxmemory 继续生效）并告警；`yes` = fail-closed，按超限处理 |

- `CONFIG SET maxmemory-resident` 非法值返回：
  `ERR CONFIG SET failed (possibly related to argument 'maxmemory-resident') - argument must be a memory value`
- `CONFIG SET maxmemory-strict` 非法值返回：
  `ERR CONFIG SET failed (possibly related to argument 'maxmemory-strict') - argument(s) must be one of the following: no, yes`
- 启动 TOML 非法值：告警并回退 `0` / `no`；合法值规范化写入运行态配置。
- 配置链路：`[server]` TOML 字段、`--dump-config` 注释、`main` runtimeVals、
  `CONFIG GET`/`SET`/`REWRITE`、`InitRuntimeConfig` 启动校验全部一致。
- `maxmemory-clients` 百分比分母仍为 `maxmemory`（Alloc），不使用 resident 上限。

## 3. 判定与淘汰语义

定义：
- `allocOver = maxmemory > 0 && used_memory > maxmemory`（原语义不变）
- resident 启用且观测源为 `proc_statm`：`residentOver = used_memory_rss > maxmemory-resident`
- resident 启用但源不可用（`unsupported`/`error`）：`maxmemory-strict=no` 时忽略；
  `maxmemory-strict=yes` 时按超限处理（fail-closed）
- 任一上限超限即 `memoryOverLimit() == true`

行为：
1. **noeviction**：非豁免写命令返回原 OOM 文案
   `OOM command not allowed when used memory > 'maxmemory'.`（兼容现有客户端判断）；
   读命令与 `oomExemptWriteCommands`（DEL/EXPIRE/PUBLISH 等）仍放行。
2. **淘汰策略**：同一 `maxmemory-policy` 同时适用于两个上限；写/EXEC/Lua 入口在取
   `SnapshotMuRLock` 前完成准入与同步淘汰，直到两个上限都满足或达到单次上限/无候选。
   - 删除批次后，如 resident 上限启用且源可用，用 `debug.FreeOSMemory()` 尝试把堆页
     归还 OS；否则保持原 `runtime.GC()`。
   - resident 源不可用且 `maxmemory-strict=yes` 时：若仅 resident 不可判定，**不删除
     key**，直接以 `resident_measure_unavailable` 结束淘汰并按超限拒绝 denyoom 命令；
     若 Alloc 也超限，则仍先按 Alloc 淘汰，Alloc 满足后停止。
3. **读取模型**：`maxmemory-resident` 未启用时零额外 RSS 读取；启用时按需读
   `/proc/self/statm`，不新增后台 ticker/goroutine（避免生命周期与采样成本问题）。
   生产默认用 `readProcessRSS()`；新增测试注入点 `memoryRSSFn`（nil 时走生产实现）。
4. **INFO memory 观测**：新增
   `maxmemory_resident:<bytes>`、`maxmemory_resident_human:<human>`、
   `maxmemory_strict:<yes|no>`；`used_memory_rss`/`used_memory_rss_source` 保持原字段。

## 4. 实现切分与文件边界

- **Worker A（核心 Go）**：
  - `internal/server/handler_core.go`：Handler 字段（resident 上限、strict、RSS 注入点）
  - `internal/server/maxmemory.go`：内存读数/超限判定/OOM 判定 helper
  - `internal/server/maxmemory_eviction.go`：淘汰触发条件、resident 不可用不抖动、回收策略
  - `internal/server/config_commands.go` / `config_rewrite.go`：默认值、GET/SET/REWRITE、启动校验
  - `internal/server/info.go`：INFO memory 字段
  - `cmd/boltDB/config.go` / `main.go`：TOML 字段、模板、runtimeVals
  - Go 测试：`internal/server/maxmemory_resident_test.go`、`cmd/boltDB/config_test.go`
- **Worker B（三语言客户端套件）**：
  - `scripts/redis_py_compat.py`、`scripts/redis_node_compat.mjs`、`scripts/redis_cli_compat.sh`
  - 增加默认值、单位规范化、非法值拒绝、INFO memory 新字段断言；使用大限额
    （如 `1gb`）避免在测试机上触发真实淘汰，结束时恢复 `0` / `no`。
- **主 Agent**：本方案、集成、118 测试/静态门禁、兼容性文档/审计报告、最终验收。
- 两个 Worker 不修改同一文件；未经主 Agent 不 commit/push，不启动长后台任务。

## 5. 验收矩阵

1. 配置：默认 `0`/`no`；`maxmemory-resident` 单位规范化；非法值拒绝且不变更生效值；
   `maxmemory-strict` 大小写规范化/非法值拒绝；CONFIG REWRITE + TOML 往返；启动非法回退。
2. 观测：INFO memory 新字段与 `used_memory_rss_source` 一致。
3. 准入：resident-only（maxmemory=0）noeviction 写 OOM、读/DEL 放行；Alloc+resident 任一超限均生效；
   未启用 resident 时不读 RSS（注入计数断言）。
4. 淘汰：resident 超限触发淘汰、evicted_keys 增长、写成功；两个上限同时超限都能收敛；
   resident 源不可用 + strict=no 忽略；strict=yes fail-closed 且不删除 key。
5. 回归：118 `go test -race` 定向 + `internal/server` / `cmd/boltDB` 全包 + 相关集成 +
   三语言套件 + 静态门禁（gofmt/go fix/vet/生产与测试 lint/govulncheck）。
6. 文档：`docs/dev/compatibility.md`、`docs/plans/TODO.md`、`docs/plans/remaining-roadmap.md`、
   `CHANGELOG.md` 与审计报告同步；不自动发版。
