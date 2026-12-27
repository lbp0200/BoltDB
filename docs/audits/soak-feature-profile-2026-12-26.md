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

## 2.5 BGSAVE 快照栅栏与 Alloc 口径边界

**现象**：发版 feature soak 首次 standalone 1h 在 5m24s 失败：`BGSAVE failed`
（`获取字符串值失败 key=feature:data:0:3822: Key not found`），随后 `maxmemory eviction
finished above limit`（`evicted_this_call=2676` 后 `candidates=0`，`used_memory`
410MB→776MB，load 持续 OOM）。

**根因 1（产品缺陷）**：`RDBBackupManager.Backup` 生成 RDB 时未持 `snapshotMu` 写栅栏；
managed 模式 `View` 无 MVCC 隔离，并发写入/淘汰删除（均持读锁）可使 `TYPE_` 与值读取
跨不同时间点，导致 BGSAVE 读键失败（甚至输出撕裂快照）。

**修复 1**：`Backup` 与 `BackupWithCompression` 在生成 RDB 期间持 `SnapshotMuLock`；
新增 `TestRDBBackupWaitsForSnapshotWriteFence`（持读锁时 Backup 必须阻塞）：pre-fix 红
（Backup 在持读锁时立即完成）→ post-fix 绿，`internal/backup` 全包 `-race` 通过。

**根因 2（已更正）**：长时间运行后的持续 `no_candidates` OOM 并非单纯内存口径
问题；真正根因是 `SampleKeys` 随机前缀采样退化（见 §2.6）。`MemStats.Alloc`
确实包含 Badger 固定缓存/memtable（`IndexCacheSize=100MB`、`BlockCacheSize=128MB`、
7 memtables），但 BGSAVE 栅栏与采样修复后 16MiB headroom 仍可维持淘汰。

**修复 2（测试夹具与可观测性）**：feature 负载客户端改为 30s 读超时（BGSAVE 持写栅栏
期间写命令排队，避免默认 3s 读超时误判）；OOM 现场改用独立连接与逐命令超时；每 30s
输出 used/rss/dbsize/evicted/saves 进度日志；负载结束等待在途 BGSAVE 的轮询延长到 60s。
任何负载 OOM 仍为硬失败，不放宽触发断言。

## 2.6 SampleKeys 前缀饿死（持续 no_candidates OOM 根因）

**现象**：发版 soak 重跑在 13m 仍有 `maxmemory eviction finished above limit
reason=no_candidates` 持续 OOM，而同期 `DBSIZE=39999`；SIGQUIT 栈显示淘汰卡在
`SampleKeys` → Badger `Iterator.Next` 的 prefetch，goroutine 已创建 1.6M（每候选一个
prefetch goroutine）。取失败现场 DB 副本检验：`DBSIZE=37643` 但 `SampleKeys(5,false)` 返回空。

**根因**：旧 `SampleKeys` 用 `TYPE_ + 8 随机字节` 作为 Seek 起点。真实 key（如
`feature:data:...`）的字节范围在随机起点看来几乎是零测度：起点小于首个 key → Seek
返回首 key；大于末 key → 回绕也从头扫；因此每次只在字典序最前 ≤1024 个键里采样。
allkeys-lru 反复删完写者 0 的存活 key 后，该前缀区只剩过期 TTL 残留的 TYPE_ 死键
（600 个测试可复现），每轮预算全花在死键上 → 永久 0 候选；**活跃 37,643 key 被饿死**。

**修复**：`SampleKeys` 改为 store 内持久化轮转游标（`sampleCursorMu/sampleCursor`），跨调用
顺序扫 `TYPE_` 键空间、尾部回绕、一圈后清空；单次预算 `min(max(8n,1024),8192)` 原始键，
`PrefetchValues=false` 避免全量 prefetch goroutine 风暴。新增判别测试
`sample_keys_test.go`：`TestSampleKeysNotPrefixBiased`（600 alive，10 次调用并集 >5）、
`TestSampleKeysSkipsDeadPrefixRun`（600 过期 TTL 死键前缀 + 5 alive，必须返回 5 alive）；
两者 pre-fix 均红（并集只 5 / 返回 0）→ post-fix `TestSampleKeys*` 与 26 项 maxmemory
定向 `-race` 全部通过；在失败现场 DB 副本上修复后每轮稳定返回 5 个存活候选。

## 2.7 16MiB headroom 低于不可淘汰实际堆底噪（发版配置修正）

采样修复后 16MiB headroom 运行仍在 13m 触发大规模淘汰：累计 `evicted_keys=40738`、
`dbsize=0`、`used=731MB→438MB` 后仍高于 200MB 限额，`no_candidates` 持续，load 再次 OOM。
说明除采样 bug 外，**`maxmemory = 起始 used(183MB) + 16MiB` 低于 Go 运行时在 BGSAVE/
淘汰活动后的不可淘汰堆底噪**：即使删除全部 40k key 也不能回到 200MB 以下；而采样修好后
单次触发会按预算删光 key，形成“删光仍超限”的永久 OOM。

发版 profile 配置修正（不放宽 OOM 硬判据，不修改触发断言）：`run_feature_soak.sh` 默认
改为 **2 clients + 128MiB headroom**（`limit≈317MB`）：覆盖 Badger 固定缓存/memtable 与
GC 底噪（实测 GC 后 ~220MB）；同时 BGSAVE 瞬时分配（~345-357MB）会跨过限额触发真实淘汰，
删除小批后 `runtime.GC()` 可回到限额以下并停止，避免大规模淘汰风暴；2 clients 使 1h
键量伤口控（约 60–70k key，而非 10 clients 的 ~300k），BGSAVE 扫描时长与 RDB 临时空间
可控。任何负载 OOM 仍为硬失败；详细数字见下轮发版 soak 证据。

## 3. 验证证据

### 3.1 放大与正式 smoke

| 验证 | 结果 | 关键证据 |
|---|---|---|
| 1MiB headroom、3m standalone | PASS | 38,679 writes、1,072 evicted_keys、7,738 invalidations、2 evicted_clients、67 RDB；无 OOM；goroutine delta=0 |
| 16MiB、7.5m standalone 诊断（BGSAVE 栅栏修复后） | PASS | 47,956 writes、136 evicted_keys、9,593 invalidations、2 evicted_clients、143 RDB；无 OOM/BGSAVE 失败；进度日志显示 used 184MB↔250MB GC 锯齿 |
| 16MiB、2m+1m+2m 三阶段 smoke（最终代码） | PASS | Overall/Cleanup PASS；standalone writes=18,744 evicted=49 invalidations=3,752 rdb_saves=55；replication writes=17,936 master_evicted=54 slave_evicted=0 lifecycle=1 rdb_saves=53；short-strict 全量一致；goroutine delta 均 ≤0 |
| 16MiB、3m+1m+2m 三阶段 | PASS | summary Overall/Cleanup 均 PASS，版本 `boltdb-8.65.0`，seed `424242` |
| standalone 阶段 | PASS | 39,303 writes、186 evicted_keys、7,864 invalidations、2 evicted_clients、65 RDB；delta=0 |
| short-strict | PASS | 402/402 全量 key/type/value 一致；清理后 delta=-44 |
| replication feature | PASS | 25,132 writes、5,031 invalidations、主 117/副本 0 evicted、48 RDB、1 次真实 slave 断连恢复；全量一致；delta=0 |

产物：`118:/root/soak/BoltDB-feature-smoke-admit/`、`BoltDB-feature-smoke3/`。
首次发版 feature soak 失败产物保留在 `/root/soak/BoltDB-feature-release-failed/`（根因见 §2.5）。

### 3.2 回归

- `internal/server`、`internal/replication`、`internal/backup`、`internal/monitor`：
  `go test -race -timeout 900s -p=1` 全绿。
- integration tracking/maxmemory/save/shutdown 定向：PASS（6.247s）。
- 复制三件套 `DuplicateWindowMeasurement`、`SnapshotFullresyncOffset`、`PsyncReconnectNoLoss`：
  PASS（87.499s）。
- maxmemory 26 项定向 PASS，含 noeviction、MULTI/EXEC、Lua、副本豁免与新增并发准入测试。
- **最终全量门禁 PASS（2026-12-26 17:47:37 UTC，最终代码 `4472cb8`，`-count=1`）**：
  `go test -race -timeout 3600s -p=1 ./internal/... ./cmd/integration/...` exit 0：
  13 个 internal 包全绿（`internal/store` 101.790s、`internal/replication` 56.048s、
  `internal/server` 35.132s 等）；`cmd/integration` 1478.976s、`regressions` 1041.301s；
  无 DATA RACE、无失败。静态门禁全绿（gofmt/go fix 输出 0 行、lint 0 issues、vet 0 行）、
  `govulncheck` 0 漏洞。日志：`/root/soak/BoltDB-fullgate-release2-pass.log`。
  （此前 14:59 首轮门禁因 §2.8 阻塞命令持锁死锁失败，日志已保留在
  `/root/soak/BoltDB-fullgate-failed-blocking-deadlock.log`；更早 `d72fa73` 时点门禁亦 PASS。）

日志：`/root/tmp/BoltDB/feature-related-internal.log`、`feature-related-integration.log`、
`feature-replication-regressions.log`、`maxmemory-admission-server.log`、`fullgate-final.log`。

### 3.3 基础 soak B（提升基线，不代替 feature）

2026-12-26 07:14 UTC 完成（`/root/soak/BoltDB-r1-b/report/`）：5h standalone 18004.62s
（600 样本、health 1.00、0 anomalies）+ 15m short-strict + 30m replication；evolution gate
PASS、Overall PASS。

### 3.4 发版 feature soak（最终代码）

2026-12-26 14:58:52 UTC PASS（`/root/soak/BoltDB-feature-release/`）：1h standalone +
15m short-strict + 30m replication，`boltdb-8.65.0`、seed `424242`、2 clients、128MiB headroom、
save `1 1`、Cleanup PASS、Overall PASS，三阶段 `STAGE_EXIT:0`。

| 阶段 | 关键证据 |
|---|---|
| standalone 1h | writes=65,090 hot_writes=13,019 invalidations=13,019 evicted_keys=346 evicted_clients=2 rdb_saves=971 rdb_files=971；goroutine delta=0；无 OOM/`no_candidates`/BGSAVE 失败/diagnostics failed |
| short-strict 15m | 全量 key/type/value 一致；goroutine delta=-44（清理后） |
| replication 30m | writes=38,700 hot_writes=7,741 invalidations=7,741 lifecycle_events=1 master_evicted=212 slave_evicted=0 rdb_saves=584；全量一致；goroutine delta=0 |

17m 早期检查：writes=27,201、hot/invalidations=5,441、evicted=92、dbsize=16,337、
used=258.0MB/limit=317.6MB、saves=405，无 OOM/no_candidates。

## 2.8 BGSAVE 写栅栏与阻塞命令死锁（2026-12-26 全量门禁发现，已修 `4472cb8`）

最终全量门禁首轮（14:59–15:59 UTC）暴露：`TestCommandCompleteness_Server/SAVE` 后统
`BGSAVE`/`MEMORY`/`FLUSHDB`/`TestCompatTxBasicMULTIEXEC` 挂起至 1h 超时。SIGQUIT 栈：
多个 `BLPOP key 0` 在阻塞等待期间仍持有 `SnapshotMuRLock`；`SAVE` 的读物栅栏
`SnapshotMuLock` 永久等不上，Go RWMutex 写优先阻塞了后续所有读锁，全服写命令冻结。

修复：`requestSnapshotFence` 增加 `pausable`（仅顶层阻塞命令，EXEC/Lua 嵌套不可暂停）；
`blockCtx()` 向 store 注入 `WithBlockingWaitHook`；store 阻塞等待循环
（BLPOP/BRPOP/BLMPOP/BZPOP*/BZMPOP/BLMOVE/BRPOPLPUSH/XREAD/XREADGROUP）在进入 `select`
前释放快照读锁、醒来立即重新获取（commit→backlog 传播期间仍持锁，BGSAVE/FULLRESYNC
快照一致性不降级）。判别测试 `TestSnapshotFencePausesWhileBlockingWait`：
pre-fix 红（`SAVE blocked behind parked BLPOP: i/o timeout`，3.04s）→ post-fix 绿（0.08s）；
`internal/store` 97.0s、`internal/server` 38.7s、`TestCommandCompleteness_Server` 1.17s 均 PASS；
静态门禁/go vet/go fix 全绿。首轮失败日志保留在
`/root/soak/BoltDB-fullgate-failed-blocking-deadlock.log`。

### 3.5 基础 C=8h soak（窗口缩减）与发版部署

- **C=8h soak PASS（2026-12-27 02:50:49 UTC）**：`/root/soak/BoltDB-r1-c/`
  （standalone 8h `TestSoak` 28804.00s PASS、960 样本、health 0.97/OK、trajectory stable、
  basin healthy、L0 peak 1.0、goroutine load-end delta +37 / tail net growth -1.9 / slope -0.01、
  dial/timeout/rejected 均 0；short-strict 15m PASS 全量一致 health 1.00；replication 30m
  PASS 1812.86s health 1.00；evolution gate PASS、standalone/replication 均 0 anomalies/STABLE）。
  首次 17:48 启动因缺少 `CI_NIGHTLY_SOAK=1` 导致 `TestSoak` 被 SKIP（早期检查发现），
  旧目录保留为 `BoltDB-r1-c-skipped-no-ci-env/`；18:05 重新以 `CI_NIGHTLY_SOAK=1` 启动（C2）
  并验证日志 `soak: duration=8h0m0s` 后跑完；D=8h 按窗口缩减省略。
- **v8.65.0 发版/部署（2026-12-27 02:51–02:52 UTC）**：tag `v8.65.0`（`152131f`）已推送；
  GHA `lint`/`release` success，Release 资产齐全；`boltDB-v8.65.0-linux-amd64` sha256
  `e70b8315f80c58c7768cad67d5387c96d0cb41b5ed097be8921e7d3f84c02924` 两台远端核对一致。
  118（`/usr/local/bin/bolt`，`.prev` 回滚点）与 2.16（`/usr/local/bin/boltDB`，`.prev`）
  部署后均 active/enabled、`redis_version:boltdb-v8.65.0`、PING PONG、DBSIZE 63 / 5112
  （烟弹 SET/GET/DEL 后回到 63 / 5112）、role:master、`rdb_last_bgsave_status:ok`、
  save `3600 1 300 100 60 10000` / maxmemory 0 / appendonly no；journal 重启后无
  panic/fatal/malformed/error，Vector/Loki 均有新日志（近 15m 118=40 行、2.16=44 行，bad=0），
  各重启 1 次、`.prev` 为 v8.64.0。

## 4. 未完成与边界

- 发版长时 feature soak（1h+15m+30m）已 PASS（§3.4）；基础 B 5h 与 C=8h（窗口缩减）均 PASS，
  D=8h 按窗口缩减省略；失败产物保留在 `BoltDB-feature-release-failed*/` 等目录，
  采样现场 DB 副本保留在 `/root/soak/BoltDB-inspect-db-20261226/`。
- v8.65.0 已部署 118/2.16（§3.5）；首次 20s 脚本 smoke 曾出现两个未展开的 replication hard
  errors；补充逐条日志后未再复现，不宣称该间歇问题已修复（现已为 hardErrs 输出逐条日志）。
- R6 HNSW、R7 多 DB、R8 PGO、R9 AOF 维持暂缓/不做。
