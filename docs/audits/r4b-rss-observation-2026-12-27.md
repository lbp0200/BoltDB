# R4b RSS 观测口径修正（2026-12-27）

## 1. 范围

修正 `INFO memory` 的 `used_memory_rss`：旧实现使用 `runtime.MemStats.Sys`，它表示 Go
runtime 从 OS 取得的地址空间/内存保留，不是进程当前 RSS。此次只改观测，不改变
`maxmemory` 的 `Alloc` 判定、淘汰策略或客户端驱逐。

未实现 `maxmemory-resident` / `maxmemory-strict` 硬上限；R4a LFU 仍按项目边界不做。

## 2. 实现

- Linux 通过 `/proc/self/statm` 第二列 resident pages × 系统 page size 读取当前 RSS。
- `INFO memory` 新增 `used_memory_rss_source`：
  - `proc_statm`：成功读取 Linux 真实 RSS；
  - `unsupported`：非 Linux 平台没有替代为 `Sys`；
  - `error`：proc 读取或解析失败，RSS 数值为 0。
- `used_memory_rss_human` 与 RSS 数值一致；`mem_fragmentation_ratio` 在 RSS 可用时使用
  RSS / `MemStats.Alloc`，不可用时为 0。
- `used_memory` 仍保持 `MemStats.Alloc`，因此 maxmemory/noeviction 的既有口径不变。
- 每次 INFO 读取一次 proc 文件；INFO 非命令热路径，本次未引入常驻 ticker 或采样 goroutine。

## 3. Pre-fix → post-fix

新增 `internal/server/memory_rss_test.go`：

- pre-fix：测试在 118 失败，旧 INFO 没有 `used_memory_rss_source:proc_statm`，且使用
  `MemStats.Sys` 作为 RSS。
- post-fix：真实 RSS 来源标记存在，数值为正的 resident bytes，并与测试进程
  `/proc/self/statm` 读数在允许并发分配变化的 64MiB 容差内一致。

## 4. 验证（118 编译容器）

| 项目 | 结果 |
|---|---|
| RSS + Memory INFO 定向，`-race -count=5` | PASS，2.087s |
| server INFO/memory 相关测试 | PASS，1.836s |
| integration INFO/NewCommands 定向 | PASS，3.301s |
| `internal/server` 全包 `-race` | PASS，36.679s |
| 超时测试 `TestSentinelConcurrent_InfoReplicationRace` / `TestCompatSummary` 单独复验 | PASS，1.172s |
| `cmd/integration` 全包（早期 360s 诊断） | 测试超时，日志显示当时在 Sentinel 并发测试中触发时间预算；不是最终结论 |
| **最终 `cmd/integration` 全包（1800s）** | **PASS，1089.226s，exit 0**；日志仅一行 `ok`，无 FAIL/DATA RACE |
| 最终 RSS 定向 `-race -count=3` | PASS，1.630s |
| gofmt / 生产 lint / 测试 lint | 无格式输出；均 0 issues |
| `go fix -diff` / `go vet` | 无 diff / PASS |
| govulncheck | No vulnerabilities found |

首次静态门禁仅指出测试辅助函数可用 `strings.CutPrefix` 现代化；已修正并重跑，最终
`RSS_FINAL_STATIC_EXIT:0`。

早期 360s 超时保留为诊断历史，相关超时测试当时单独通过；随后以 1800s 预算完成完整
集成并取得 1089.226s PASS，未将早期超时改写为 PASS。发版仍需按 R1 重新执行包含
`./internal/... ./cmd/integration/...` 的全量门禁。

## 5. 运维解释

`used_memory_rss` 可用于观察 Badger mmap、页缓存和 Go runtime 保留对进程驻留内存的综合影响；
它不等于 maxmemory 的分配上限，也不用于本次写命令准入。cgroup OOM 与 `GOMEMLIMIT` 仍是
独立的进程内存约束手段。
