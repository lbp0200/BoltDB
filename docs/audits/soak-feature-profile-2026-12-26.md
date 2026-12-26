# Feature Soak Profile 实现与验证报告

> 日期：2026-12-26　分支：`feature/soak-profile`（基于 main `6029023`）
> 范围：P0-A 基础清理/严格判据、P0-B C1/C2/C3 feature profile、P0-C 独立脚本/报告；
> 以及 smoke 暴露的 RDB 内存峰值与 maxmemory 并发准入修复。
> 结论：**实现与正式 feature smoke 已完成；发版长时 feature soak 尚未执行，不能据此宣称发版完成。**

## 1. 实现摘要

### P0-A：基础判据与清理

- `setupSoakReplication.cleanup` 幂等，按复制停止 → listener/client → `Handler.Shutdown` →
  `backup.Wait` → DB Close 收束；`IsolatedServer` 清理同样幂等。
- 固定 `SOAK_REPL_SEED`，记录 chaos 事件序号、UTC 时间与延迟；区分 missing key、GET error、
  value mismatch 和收敛超时。
- `SOAK_REPL_STRICT_CONVERGENCE/FULL_COMPARE/STRICT_LIFECYCLE/STRICT_EQUALITY` 控制严格判据；
  short-strict 与 feature 脚本强制严格模式。全量比较 key 集、type、value；读取错误计入差异。
- 完整清理后再判 goroutine 泄漏；报告新增 `cluster_scope`，未采集时为 `not-collected`。

### P0-B：真实特性触发

- standalone：RESP3 TRACKING 默认/OPTIN/BCAST/REDIRECT、TTL 自然过期、FLUSHDB null 失效；
  allkeys-lru 持续淘汰、maxmemory-clients 驱逐与 NO-EVICT 豁免、自动 BGSAVE/RDB 文件、
  服务可用性与清理检查。
- replication：主节点淘汰 DEL 传播、副本 `evicted_keys=0`、副本 apply tracking invalidation、
  自动 BGSAVE、真实 `CLIENT KILL TYPE slave` 后重同步、全量数据一致。
- 特性计数为硬判据，不允许“配置开启但从未触发”的 PASS；任何负载 OOM 都判失败。

### P0-C：独立入口

`scripts/run_feature_soak.sh` 依次运行 standalone、short-strict、replication feature；
每阶段独立日志/数据/report/jsonl，记录真实退出码、版本、seed、配置、触发证据与清理状态。
失败保留全部产物；成功保留 summary/report/jsonl，仅删除测试二进制与临时 Badger 数据。

## 2. Smoke 暴露的问题与修复

### 2.1 高频 BGSAVE 的 RDB 内存峰值

**现象**：3m standalone、`save="1 1"`、10 clients 时出现负载 OOM；16MiB headroom 仍复现。

**根因**：普通 `RDBBackupManager.Backup` 先构造完整 RDB `[]byte`，并按 LSM 大小预分配，
随后才写文件；高频 BGSAVE 的瞬时分配计入 `MemStats.Alloc` 口径。

**修复**：

- `GenerateRDBToWriter` 与既有 buffer 编码共用遍历/编码逻辑，增量 CRC、检查 writer 错误与
  short write；线格式不变。
- 普通备份写同目录临时文件，成功关闭后 rename，失败清理临时文件。
- FULLRESYNC 的 `GenerateRDB`/`GenerateRDBWithOffset` `[]byte` API 保持不变。
- `rdb_stream_test.go` 先以旧代码编译失败（`undefined: GenerateRDBToWriter`）确认判别，
  再验证流式输出与 `GenerateRDB` 逐字节一致、可 `LoadRDB`、writer 错误向上传播。

### 2.2 淘汰与 OOM 准入之间的并发竞态

**判别过程**：流式化后仍有间歇 OOM。现场显示库中仍有大量 key、BGSAVE 已结束、仅轻微超限；
增加淘汰退出原因后，1MiB 放大复现出现 8 次 OOM但无淘汰失败日志，证明不是采样/删除失败，
而是初次淘汰返回后其他写者分配，在持锁后的实时 OOM 检查时才超限。

**修复**：

- `admitCommandMemory` 在 `SnapshotMuRLock` 前统一完成准入：超限时在 `keyEvictMu` 内同步淘汰，
  淘汰后仍超限且命令受 denyoom 约束才拒绝。
- 淘汰策略下不在持锁后按实时 MemStats 复判；noeviction 保持原有实时 OOM 语义。
- 拒绝仍在认证/ACL 后生效；EXEC 内命令与 Lua `redis.call` 复用外层准入，不嵌套淘汰。
- 淘汰退出原因与删除错误保留诊断，不再静默折叠。
- `TestMaxmemoryEvictionAdmissionIgnoresConcurrentAlloc` 确定性模拟准入后并发分配，
  验证命令不被误拒。

## 2.3 CLIENT LIST 订阅计数 DATA RACE

**现象**：全量 `-race` 中 `TestFuzzServerConcurrentStateChaos` 报 DATA RACE——
`clientListRESP` 无锁读取 `state.subscriber.Channels/Patterns`，与并发 `UNSUBSCRIBE`
的 map delete 竞争。

**修复**：store 层新增 `Subscriber.SubscriptionCounts()` 在单次读锁内返回 total/
channels/patterns；`CLIENT LIST` 改用它。定向 `-race` 验证 chaos 用例、`internal/store`、
`internal/server` 全绿。

## 2.4 FULLRESYNC 响应头提前提交 applied 水位

**现象**：全量门禁一次间歇失败（`TestRegressionSlaveConnectionOwnership`，0.05s）：
`slave GET key1 failed: redis: nil`，单独重复 20 次均 PASS。

**根因**：`sendPSYNC` 解析 `+FULLRESYNC ... <ts>` 后立即写入 `lastAppliedTS`（以及
replId/offset），但 RDB 正文尚未读取、加载。`WaitForReplicaSync` 仅比较该水位，因而在
RDB 加载完成前就判定“已同步”；更严重的是若 RDB 读取/加载失败，重连会带着未加载快照的
ts 走 PSYNC CONTINUE，漏掉整份快照数据。

**修复**：`sendPSYNC` 返回待提交的 `fullResyncHeader`，仅在 `LoadRDB` 成功后调用
`applyFullResyncHeader`。新增 `fullresync_state_test.go`：① 截断 RDB 失败时旧
replId/offset/appliedTS 必须保持不变（pre-fix 红：被覆盖为 `replid`/42）；② 加载成功
后状态才提交且快照数据可读（pre-fix 红：key not found）。post-fix `internal/replication`
全包 `-race` 通过（55.9s）。

## 3. 验证证据

### 3.1 放大与正式 smoke

| 验证 | 结果 | 关键证据 |
|---|---|---|
| 1MiB headroom、3m standalone | PASS | 38,679 writes、1,072 evicted_keys、7,738 invalidations、2 evicted_clients、67 RDB；无 OOM；goroutine delta=0 |
| 16MiB、3m+1m+2m 三阶段 | PASS | summary Overall/Cleanup 均 PASS，版本 `boltdb-8.65.0`，seed `424242` |
| standalone 阶段 | PASS | 39,303 writes、186 evicted_keys、7,864 invalidations、2 evicted_clients、65 RDB；delta=0 |
| short-strict | PASS | 402/402 全量 key/type/value 一致；清理后 delta=-44 |
| replication feature | PASS | 25,132 writes、5,031 invalidations、主 117/副本 0 evicted、48 RDB、1 次真实 slave 断连恢复；全量一致；delta=0 |

产物：`118:/root/soak/BoltDB-feature-smoke-admit/`。

### 3.2 回归

- `internal/server`、`internal/replication`、`internal/backup`、`internal/monitor`：
  `go test -race -timeout 900s -p=1` 全绿。
- integration tracking/maxmemory/save/shutdown 定向：PASS（6.247s）。
- 复制三件套 `DuplicateWindowMeasurement`、`SnapshotFullresyncOffset`、`PsyncReconnectNoLoss`：
  PASS（87.499s）。
- maxmemory 26 项定向 PASS，含 noeviction、MULTI/EXEC、Lua、副本豁免与新增并发准入测试。
- **最终全量门禁 PASS（2026-12-26，`-count=1`）**：
  `go test -race -timeout 3600s -p=1 ./internal/... ./cmd/integration/...`：
  13 个 internal 包全绿（`internal/store` 91.0s、`internal/replication` 55.9s、
  `internal/server` 34.0s 等）；`cmd/integration` 1540.6s、`regressions` 1026.9s；
  无 DATA RACE；`govulncheck` 0 漏洞；静态门禁全绿（gofmt/go fix 输出 0 行）。

日志：`/root/tmp/BoltDB/feature-related-internal.log`、`feature-related-integration.log`、
`feature-replication-regressions.log`、`maxmemory-admission-server.log`、`fullgate-final.log`。

### 3.3 基础 soak B（提升基线，不代替 feature）

2026-12-26 07:14 UTC 完成（`/root/soak/BoltDB-r1-b/report/`）：5h standalone 18004.62s
（600 样本、health 1.00、0 anomalies）+ 15m short-strict + 30m replication；evolution gate
PASS、Overall PASS。

## 4. 未完成与边界

- 发版长时 feature soak（1h standalone + 15m short-strict + 30m replication）待执行；
  之前一轮启动 4 分钟后因合入 FULLRESYNC 水位修复而停止（产物改名
  `BoltDB-feature-release-aborted`），须用最终代码重跑并通过。
- 基础 B soak（5h+15m+30m）已 PASS；C=12h、D=8h 基础 soak 与最终发版/部署待执行。
- 首次 20s 脚本 smoke 曾出现两个未展开的 replication hard errors；补充逐条日志后未再复现，
  不宣称该间歇问题已修复（现已为 hardErrs 输出逐条日志）。
- 最终发版前需在最终代码上重跑 govulncheck/tag/GHA 与 118/2.16 部署巡检。
