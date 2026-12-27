# REPLLOG 当前水位缓存与 ROLE 退化修复（2026-12-27）

## 1. 问题

共享集成套件反复写删后，`TestReplicationConcurrent_RoleRace` 在高频 ROLE 请求下耗时异常，
导致全包在 360s/180s 诊断预算内超时。单独运行该测试通过，不能据此认为没有生产风险。

`-v` 超时栈明确显示多条请求位于：

```text
handleROLE
  → ReplicationManager.GetMasterReplOffset
  → BotreonStore.ReplLogCurrentTS
  → Badger reverse iterator Seek(REPLLOG_ + MaxUint64)
```

反复清库留下大量已删除 REPLLOG 历史，ROLE/INFO 每次都重新打开反向迭代器，造成不必要的
存储路径开销。 Sentinel INFO 也使用同一水位读取路径。

## 2. 修复

- `BotreonStore` 增加受互斥锁保护的 REPLLOG 当前 ts 缓存。
- 首次读取、缓存失效后通过原 Badger reverse Seek 初始化；后续读取直接返回内存水位。
- 只有实际 REPLLOG 帧提交成功才推进缓存：普通无日志 commit 不推进；失败提交只有 NOOP
  墓碑真正提交成功才推进。
- `commitTS` 与 `commitTSLazy` 共用同一水位语义；延迟日志函数仍只求值一次。
- `ClearAllData` 开始和结束使缓存失效，避免物理删除日志后返回旧水位；`FlushDB` 随后的
  FLUSHDB 日志提交重新建立水位。
- 重开库时缓存未初始化，从持久化 REPLLOG 重新读取，不伪造复制游标。

FULLRESYNC 的 snapshotMu、RDB 字节格式、feed ts 连续性和 `[]byte` API 均未改变。

## 3. Pre-fix → post-fix 证据

| 项目 | pre-fix | post-fix |
|---|---|---|
| 全包 `-v` ROLE | `TestReplicationConcurrent_RoleRace` 运行 1m55s 后触发 180s 超时 | **0.49s PASS** |
| 全包 `-v` Sentinel INFO | 此前在同一水位路径超时 | **0.49s PASS** |
| store 缓存/日志定向 | 无缓存 | PASS，连续 3 轮 2.062s；相关日志包 1.363s |
| 后续 `-v` 全包 | ROLE 阻塞掩盖后续进度 | 越过 ROLE，180s 时在既有 `TestFuzzServerSubscriberChaos`（前两个 fuzz 已 PASS） |

历史发版日志显示 `cmd/integration` 全包正常耗时约 **1478.976s**，所以 180/360/600s
诊断预算不能作为全包通过门槛；这些超时不被改写成产品测试 PASS。

## 4. 新增回归

`internal/store/repl_log_current_cache_test.go` 覆盖：

- 空库水位为 0，SET 后重复读取保持同一水位；
- `ClearAllData` 后水位重新从存储确认并为 0，再写入后 ts 单调增大；
- 失败提交的 NOOP 墓碑推进水位；
- 关闭并重开同一 Badger 目录后，水位与重开前一致。

## 5. 验证记录

- store 定向与复制日志相关测试：PASS（上表）。
- 600s 非 verbose 全包：在既有 `TestClusterSoak`（已运行 2m10s）触发预算超时，未称为 PASS；
  ROLE/Sentinel 已在前序 `-v` 运行中通过。历史完整套件预算约 25 分钟。
- **最终 1800s 完整 `cmd/integration`：PASS，1089.226s，exit 0**；远端 detach 日志
  `/root/soak/BoltDB-integration-full-1800-1798377129/test.log` 仅一行 `ok`，无 FAIL/DATA RACE。
- `internal/store` 全包：PASS，102.256s。
- `internal/replication` 全包：PASS，55.802s。
- `internal/server` 全包：首次仅既有 volatile 淘汰条件波动；定向 5 次通过后重跑 PASS，35.404s。
- 复制关键回归（duplicate window / FULLRESYNC offset / PSYNC reconnect）：PASS，87.698s。
- gofmt、生产/测试 lint、`go fix -diff`、`go vet`：全绿；govulncheck：No vulnerabilities found。
- 最终汇总：`REPL_CACHE_FINAL_EXIT:0`。

本项未发版、未部署。
