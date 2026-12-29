# R4b RSS 硬上限实现与验收（2026-12-29）

## 1. 范围与契约

按 `docs/plans/rss-hard-cap.md` 实现 BoltDB 扩展配置（非 Redis 8.2.1 既有语义）：

- `maxmemory-resident <memory>`：RSS 硬上限，默认 `0` 禁用；支持 k/m/g/t 单位并规范化为字节。
- `maxmemory-strict <no|yes>`：默认 `no`。当 `maxmemory-resident > 0` 且 RSS 观测源不可用
  （`unsupported`/`error`）时：`no` 忽略驻留分量并告警一次（Alloc maxmemory 仍生效）；
  `yes` fail-closed 按超限处理。
- 任一上限超限即触发既有淘汰/准入路径；noeviction 下非豁免写返回原有 OOM 文案，读取与
  `oomExemptWriteCommands` 放行。
- resident 观测不可用且 strict=yes 时，淘汰路径不因不可判定分量删除 key
  （`resident_measure_unavailable`）；若 Alloc 同时超限仍先按 Alloc 淘汰。
- resident 未启用时不读取 RSS（零额外读取）；启用时按需读 `/proc/self/statm`，无后台 ticker。
- 淘汰批次后，resident 可用时调用 `debug.FreeOSMemory()` 尝试归还堆页，否则保持 `runtime.GC()`。
- 配置全链路：`CONFIG GET/SET/REWRITE`、`InitRuntimeConfig` 启动校验（非法值告警回退 0/no）、
  `[server]` TOML、`--dump-config` 模板、`main` runtimeVals；INFO memory 新增
  `maxmemory_resident` / `maxmemory_resident_human` / `maxmemory_strict`。

## 2. 实现文件

- `internal/server/handler_core.go`：resident/strict/RSS 注入字段
- `internal/server/maxmemory.go`：`evaluateMemoryLimits`、`memoryOverLimit`、OOM 判定
- `internal/server/maxmemory_eviction.go`：双上限淘汰、resident 不可用不删除 key、回收策略
- `internal/server/config_commands.go` / `config_rewrite.go` / `info.go`
- `cmd/boltDB/config.go` / `main.go`
- `internal/server/maxmemory_resident_test.go`（新增）
- `internal/server/admin_audit_fixes_test.go`、`internal/server/maxmemory_eviction_test.go`（既有测试适配）
- `cmd/boltDB/config_test.go`
- 三语言套件：`scripts/redis_py_compat.py` / `redis_node_compat.mjs` / `redis_cli_compat.sh`

## 3. 验证（118 编译容器，`-race`）

| 门禁 | 结果 |
|---|---|
| R4b 定向 `TestMaxmemoryResident*` + 配置测试（server/cmd） | PASS，exit 0 |
| `internal/server` + `cmd/boltDB` 全包（`-p=1 -count=1`） | PASS，exit 0 |
| `TestMaxmemory` 定向连续 3 轮（`-count=3`） | PASS，exit 0 |
| `cmd/integration` 目标 `TestMaxmemory*` / `TestConfig*` / `TestSave*` / `TestCompatKeyEvictionAfterEXPIRE` / `TestCompatSummary` | PASS，exit 0 |
| gofmt / `go fix -diff` / `go vet` | 0 / 无 diff / 0 |
| golangci-lint 生产 / 测试配置 | 0 issues / 0 issues |
| `go tool govulncheck ./...` | No vulnerabilities found |
| 三语言客户端套件（本机临时实例） | redis-py 402 / node-redis 269 / redis-cli 201，全部 0 FAIL |

覆盖用例：

- 配置默认值、单位规范化、非法值拒绝且不变更生效值、CONFIG REWRITE+TOML 往返、启动非法回退；
- INFO memory 新字段；
- resident-only（maxmemory=0）noeviction 写 OOM、GET/DEL 放行；
- resident-only 淘汰（allkeys-random）触发、计数增长、写成功；
- Alloc 与 RSS 均可用且同时超限的收敛（两项都满足、写不误拒）；
- strict=no 源不可用忽略驻留分量；strict=yes fail-closed 且不删除 key；Alloc 同时超限先按 Alloc 淘汰；
- 未启用 resident 时注入 RSS 读取计数为 0。

## 4. 验证中修正的测试问题

- `TestAdminAudit_ConfigGetGlob`：`CONFIG GET maxmemory*` 新增两个匹配项，断言 8→12 元素。
- `TestMaxmemoryEvictionAdmissionIgnoresConcurrentAlloc`：旧用例依赖真实 MemStats/GC 时机，全包下
  32MiB ballast 触发 GC 导致 `memoryOverLimit` 偶发失败；改为 `memoryBytesFn` 确定性曲线，保留
  「准入通过后并发分配推高内存仍执行」断言。

独立 reviewer 审查无阻塞问题；仅指出缺少双上限同时可用收敛用例，已补
`TestMaxmemoryEvictionBothLimitsConverge` 并在全包/复跑中通过。

## 5. 边界

- 不引入逐 key 精确内存记账；RSS 包含 Badger mmap/页缓存/Go runtime 保留，硬上限是准入
  fail-closed + 淘汰，不是 OS 级 cgroup 限制；进程级约束仍建议配合 cgroup/GOMEMLIMIT。
- 未发版、未部署；线上仍为 v8.66.0。
