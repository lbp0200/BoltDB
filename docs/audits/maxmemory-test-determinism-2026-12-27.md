# maxmemory 淘汰测试确定性修复（2026-12-27）

## 1. 问题与证据

`TestMaxmemoryEvictionVolatileOnly` 多次在 server 全包失败、单独运行通过。失败行是
`evicted_keys > 0`，不是 volatile 存活断言。连续 3 轮全包还暴露了
`TestMaxmemoryEvictionAllkeysLRU`、`TestMaxmemoryEvictionWriteTrigger` 和
`TestMaxmemoryEvictionTrackingInvalidation` 的同类失败。

根因分两层：

1. 多个测试先读进程全局 `MemStats.Alloc`，再设置略低的 maxmemory；全包其它 goroutine
   的 GC 可在两次操作之间释放数百 KiB 以上，使 CONFIG SET 时根本不超限，产品按设计不淘汰，
   测试却期待 evicted_keys 增加。
2. LRU 用例默认只有 5 个候选样本，批淘汰可能把热 key 采入候选；同时 batch=8 会越过目标。
   诊断中 20 个 key 删除 15 个、热 key 0–2 消失，证明即使消除 GC 波动，原“热 key 全保留”
   断言仍受采样随机性影响。

## 2. 修复方式

- `Handler.memoryBytesFn` 提供 Handler 级内存读数注入点；生产 nil 时仍读取
  `runtime.MemStats.Alloc`，默认 maxmemory/淘汰行为完全不变。
- `INFO memory.used_memory` 与 `memoryOverLimit` 统一通过 `usedMemoryBytes()`，生产数值不变，
  同时避免 INFO 重复调用 ReadMemStats；RSS 仍来自独立 proc statm 观测。
- 淘汰测试使用 `base + DBSize×perKey` 的确定性内存曲线；写触发用例额外模拟大 value 写入。
- 恢复 volatile 原来的 `used-500KiB` 部分淘汰阈值，保留 persistent/volatile/OOM 全部断言。
- LRU 用例设置 `maxmemory-samples=64` 覆盖全部 20 个候选，并使用 `used-500KiB`，确保
  batch=4 后达到限额，保留“热 key 全保留、冷 key 至少淘汰一个”的原断言。
- 未放宽断言、未删除用例、未通过增大余量掩盖产品失败。

## 3. 验证（118，`-race`）

| 项目 | 结果 |
|---|---|
| 修复前全包 | volatile/AllkeysLRU/WriteTrigger/TrackingInvalidation 多次条件失败 |
| 全部 `TestMaxmemoryEviction*`，连续 10 轮 | PASS，7.778s |
| `internal/server` 全包，连续 3 轮 | PASS，105.916s |
| 最终 `cmd/integration` 全包（1800s） | PASS，1089.226s，exit 0 |
| gofmt / 生产 lint / 测试 lint | 无格式输出；均 0 issues |
| `go fix -diff` / `go vet` | 无 diff / PASS |
| govulncheck | No vulnerabilities found |

最终静态汇总：`EVICTION_STATIC_EXIT:0`。

本项属于测试基建与 INFO 内存读数统一，不改变线上默认内存口径；未发版、未部署。
