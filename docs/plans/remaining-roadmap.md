# 剩余任务列表与方案（C1–C3 之后）

> 规划日期：2026-12-25，基线 HEAD `21ff382`（C3 完成、已推送）。
> **性质：规划，不直接开工**；任一工作包需用户明确指派，并先实测 Redis 8.2.1 语义、
> 写 pre-fix 判别测试，再进入实现。
> 已完成主线（C1/C1b、C2.1、C2 阶段 2 P1/P2、C3）见各自方案文档与
> `docs/plans/backlog-by-demand.md`。

## 1. 总览

| 编号 | 任务 | 建议优先级 | 性质 | 前置条件 |
|---|---|---|---|---|
| R1 | 发版部署 C1–C3（v8.65.0） | **已完成（2026-12-27）** | 标准发版 | 已部署 118/2.16；报告 `docs/audits/soak-feature-profile-2026-12-26.md` |
| R2 | 新能力端到端场景回归（tracking/maxmemory/save/Lua） | **已完成（2026-12-25）** | 测试工程 | 报告 `docs/audits/r2-client-end-to-end-regression-2026-12-25.md` |
| R3 | C6 Lua 阶段 4：ACL / REPLICATE / 白名单 | **已完成（含 REPL_NONE/AOF local-only，v8.68.0 已发版）** | 中等工程 | 无 |
| R4 | C2 收尾：LFU、内存硬上限/RSS 口径 | **已完成（RSS 观测 + 硬上限，v8.67.0 已发版）** | 中等工程 | LFU 不做 |
| R5 | RDB 保留策略与启动恢复（save 后续） | **已完成（2026-12-27）** | 小-中工程 | R5a/R5b/R5c 均完成（未发版） |
| R6 | C5 Vector Set 阶段 2：HNSW | 暂缓 | 大工程 | 真实向量检索需求 |
| R7 | C4 多 DB / SELECT 真实语义 | 暂缓 | 大工程 | 真实多库隔离需求 |
| R8 | B7/TD-6 PGO | 暂缓 | 性能优化 | 生产代表性 profile |
| R9 | AOF / `appendonly yes` | 不做 | 架构边界 | 维持现状（用户明确变更时再立项） |

已完成的原 backlog 候选（B3 ACL 矩阵、B4 sanitize-payload、B5 Vector Set 原型、
B6 Lua 阶段 1–3、B1 发版 v8.64.0、B2 5h soak）不再作为剩余任务。

## 2. R1：发版部署 C1–C3（v8.65.0）——已完成（2026-12-27）

**价值**：让 CLIENT TRACKING、maxmemory/clients/淘汰策略、save 自动 BGSAVE 真正上线。
**触发**：用户决定发版；**发版时机始终由用户决定，不自动发版**。

**方案步骤**：
1. 版本号升至 `8.65.0`（`internal/server/info.go`）+ CHANGELOG：记录 C1/C1b、C2.1、
   C2 P1/P2、C3 的行为变更与声明偏差（tracking 背压断连、maxmemory Alloc 口径、
   `appendonly yes` 明确拒绝、save 默认自动快照启用）。
2. 发版门禁：118 全量 `go test -race -timeout 3600s -p=1 ./internal/... ./cmd/integration/...`
   （无 `-short`）+ `golangci-lint`（生产/测试）+ `go fix -diff` + `go tool govulncheck ./...`；
   2.16 只部署不测试。
3. **稳定性背书**：本轮改动触及内存/生命周期/定时器，发版前再跑一次 soak（建议 ≥1h standalone +
   30m replication；如时间充裕复用 5h 参数），重点看淘汰/客户端驱逐/自动 BGSAVE 下无 goroutine
   泄漏、heap 收敛、复制无回环、无 FULLRESYNC 风暴。
4. tag → GHA release 绿 → 双机部署（118 `/usr/local/bin/bolt`、2.16 `/usr/local/bin/boltDB`，
   保留 `.prev` 回滚）→ PING/DBSIZE/INFO（memory/persistence/stats）/CONFIG（save、maxmemory*）
   探针 + Loki 24h 错误巡检。
5. **上线后观察点**：`evicted_keys/evicted_clients`、`tracking_backpressure_closed`、
   `rdb_bgsave_in_progress/last_bgsave_status`、RDB 备份文件增长、默认自动 BGSAVE 是否触发
   `SnapshotMu` 长锁导致延迟抖动。

**风险/注意**：默认 save 规则上线后会自动产生 RDB 快照（新行为）；`appendonly yes` 现在明确报错，
可能打断依赖旧“no-op 接受 yes”的部署配置——CHANGELOG/巡检必须显式说明。

## 3. R2：新能力端到端场景回归（**已完成 2026-12-25**）

> 结果：redis-py 355 / node-redis 222 / redis-cli 150 全绿；修复 Lua RESP2 nil、TRACKING OFF
> reader 抢读、TS.INFO RESP2 Null 三处真实客户端缺陷；118 `-race` server/integration/
> replication/复制回归 PASS。详见 `docs/audits/r2-client-end-to-end-regression-2026-12-25.md`。

**价值**：C1–C3 目前主要靠 Go 单测/集成覆盖，三语言客户端套件还没有这些新能力的用例；
防止“单元语义正确但真实客户端/驱动组合失败”。

**工作包**：
- **R2a（小）**：扩展 `scripts/redis_py_compat.py` / `redis_node_compat.mjs` / `redis_cli_compat.sh`：
  - maxmemory/noeviction：CONFIG SET maxmemory 生效、超限写返回 OOM、DEL/GET 放行；
  - save/BGSAVE：CONFIG GET save 默认值、SAVE/LASTSAVE 更新、INFO persistence 字段存在；
  - appendonly yes 明确拒绝（错误文案断言）；
  - EVAL/EVALSHA、SCRIPT LOAD/EXISTS、FUNCTION/FCALL 基础脚本（此前三套件 Lua 用例为 0）。
- **R2b（小-中）**：客户端缓存失效真实链路——redis-py/node-redis 显式 RESP3 `CLIENT TRACKING ON`
  （含 BCAST/NOLOOP/OPTIN）验证 SET/DEL/TTL 过期/副本 apply 推送 invalidate；断言 RESP3 push 解析、
  REDIRECT 与 tracking_clients/INFO stats 指标；失败/超时先红。
- **R2c（小）**：临时实例探针验证自动 BGSAVE 落盘文件 + maxmemory 淘汰 `evicted_keys`、
  `maxmemory-clients` 驱逐（net.Conn 断连）端到端（可复用 `cmd/integration` 已有 helper）。

**验收**：三套件真实退出码全绿；新用例含声明偏差（错误文案差异按实际 BoltDB 文案而非 Redis
原文）；不会把 suite 结果经管道吞掉。

## 4. R3：C6 Lua 阶段 4（ACL / `redis.set_repl` / 白名单）——支持子集已完成（2026-12-27）

- **管理命令限制已完成**：脚本内管理、复制拓扑、连接状态、事务控制和嵌套脚本命令统一
  `ERR This Redis command is not allowed from script`；FLUSHDB/FLUSHALL、PUBLISH、SET/GET 等
  数据路径保持可用。
- **脚本 ACL 已完成**：内部 `connState` 继承 principal，`inScript` 将 key/channel/命令 ACL
  拒绝映射为 Redis 的 `ERR ACL failure in script` 文案；pre-fix 普通 NOPERM → post-fix 全绿。
- **复制 API 已完成**：常量、`set_repl` nil 返回、非法 flags 校验、
  `replicate_commands()` 返回 1；`REPL_ALL`/`REPL_REPLICA` 保持默认 effects。
- **REPL_NONE/AOF local-only 已完成（2026-12-29，v8.68.0 已发版）**：`set_repl(REPL_NONE/REPL_AOF)`
  本地写生效但 REPLLOG 同事务写 NOOP 墓碑保 ts 连续，副本只推进水位不 apply；AOF 未实现，
  `REPL_AOF` 与 `REPL_NONE` 同为 local-only。`replicate_commands()` 对齐 Redis 8.2.1 改为
  no-op（返回 1、不重置 `set_repl`）。Store repl 策略门（外部写 RLock / local-only 脚本写
  WLock）覆盖 processRequest/EXEC/CONFIG/PubSub/EVAL admission/复制 apply/FULLRESYNC 载入，
  阻塞等待经 `onBlockingWait` 暂停。方案 `docs/plans/lua-repl-none-aof.md`，报告
  `docs/audits/lua-repl-none-aof-2026-12-29.md`。
- **验证**：pre-fix 管理/ACL/复制用例红，嵌套 EVAL 死锁证据；post-fix 定向、server/store/
  replication 全包、Lua/ACL 集成、复制回归与静态门禁全绿。报告
  `docs/audits/lua-stage4-security-replication-2026-12-27.md`、
  `docs/audits/lua-repl-none-aof-2026-12-29.md`。

## 5. R4：C2 收尾（LFU 与内存硬上限）

### R4a：LFU 淘汰策略（不做，除非用户明确变更边界）
- **当前边界**：`allkeys-lfu` / `volatile-lfu` 继续明确报错，不按兼容需求自行启动。
- **仅在用户明确变更边界后参考的方案**：Redis 8.2.1 实测 LFU 计数衰减/`lfu-log-factor`/`lfu-decay-time` 语义；在现有
  有界热键环里加近似访问计数（不建全量 key map），按计数升序淘汰；新增配置 `lfu-*` 生效/
  REWRITE；`maxmemory-policy` 接受 LFU 后移除“LFU 未实现”报错。
- **规模**：中；必须声明近似 LFU 而非 Redis Morris counter 精确语义。

### R4b：内存硬上限 / RSS 口径（观测 + 硬上限已完成，v8.67.0 已发版）
- **背景**：C2 当前用 `MemStats.Alloc`（不含 Badger mmap/页缓存），C2 已明确不做逐 key 精确
  记账；淘汰路径主动 GC 后 Alloc 才能反映释放。
- **已完成（2026-12-27）**：`INFO memory.used_memory_rss` 改用 Linux `/proc/self/statm` 的
  resident pages，新增 `used_memory_rss_source`；非 Linux/读取失败明确标记，不用 `MemStats.Sys`
  冒充 RSS。`mem_fragmentation_ratio` 在 RSS 可用时按 RSS/Alloc 计算。
- **已完成硬上限（2026-12-29，v8.67.0 已发版）**：`maxmemory-resident`（默认 0）与
  `maxmemory-strict`（默认 no）实现 RSS 上限与淘汰/准入交互；按需读 proc statm、无后台采样；
  strict=yes 观测不可用 fail-closed 且不删除 key，strict=no 忽略驻留分量；CONFIG/REWRITE/
  TOML/启动校验与 INFO 全链路；报告 `docs/audits/r4b-resident-hard-cap-2026-12-29.md`。
- **边界**：不引入逐 key 精确记账；不承诺与 Redis `zmalloc` 数字逐字节一致；本功能为
  BoltDB 扩展，非 Redis 既有配置语义。

## 6. R5：RDB 保留策略与启动恢复（save 后续）

**触发**：C3 默认自动快照被运维实际使用后（否则无收益）。
**现状**：R5a 保留策略与 R5b 可选启动恢复已完成（均未发版）；默认仍 off，
Badger 持久化为主。
**方案**：
1. **保留策略（已完成，2026-12-27，未发版）**：`max-rdb-snapshots` 默认 0=不限制；成功保存后
   当前文件优先保留，其余受管 `dump_*.rdb[.gz]` 按 mtime 保留 keep-1 个；手工/临时文件不清理，
   失败保存不清理；CONFIG GET/SET/REWRITE/TOML 生效，INFO 暴露 pruned/prune_errors；报告
   `docs/audits/rdb-snapshot-retention-2026-12-27.md`。
2. **启动恢复（已完成，2026-12-27，未发版）**：`load-latest-rdb = "on-startup"`（默认 off），
   物理 TYPE_ 判空、最新受管快照、临时 Badger 完整预验、非空跳过、缺失/损坏启动失败；在复制
   初始化前执行，不恢复复制游标。真实进程验证首次 recovered、修改后重启 changed；报告
   `docs/audits/rdb-startup-restore-2026-12-27.md`。
3. **运维工具（已完成，2026-12-27，未发版）**：`scripts/rdb_snapshot.sh` + `cmd/rdbcheck`
   提供 list/latest/validate，支持 `RDBCHECK_BIN` 预编译入口与 `$BOLTDB_BACKUP_DIR`；只读快照，
   临时 Badger 校验，仓库外调用与 mtime 不变实测。报告 `docs/audits/rdb-snapshot-tool-2026-12-27.md`。

## 7. 暂缓项的启动条件（保持不主动开工）

- **R6 C5 HNSW**：需要真实向量检索规模/召回率需求；做独立 HNSW 索引 + 持久化图 + RDB/复制 +
  `VSIM` 距离/召回率/延迟基线，不能用“有索引结构”冒充生产级。
- **R7 C4 多 DB**：需要真实多库业务；涉及键空间（DB id 前缀）、SELECT/FLUSHDB/SWAPDB/MOVE/
  RDB/复制/SCAN/ACL key 范围全路径，属大工程。
- **R8 B7/TD-6 PGO**：必须拿到生产代表性 profile，同机同参数对比 CPU/p50/p99/内存；无代表性
  profile 就不引入 `default.pgo`。
- **R9 AOF**：保持明确不做。`appendonly yes` 维持明确拒绝（不静默 no-op）；只有用户明确要求
  改变架构边界才另行立项（不是小补丁）。

## 8. R1 发版门禁与稳定性窗口（已完成：2026-12-27）

- **soak 评审补充方案已批准**：`docs/plans/soak-feature-profile.md`（P0-A 基础清理/严格判据、
  P0-B feature profile、P0-C 脚本报告）。现有 B/C/D 是基础稳定性 soak，**不能代替 C1–C3 特性
  压力验证**；B 完成后先实现并跑 feature smoke，再至少保留一份发版 feature soak PASS。

- **门禁已通过（第三次，2026-12-26 01:28 UTC）**：`go test -race -timeout 3600s -p=1
  ./internal/... ./cmd/integration/...` 全绿：`cmd/integration` 1506.548s、
  `regressions` 1001.780s；13 internal 包全绿，无 DATA RACE。govulncheck 0 漏洞。
- **修复的测试基建问题**（v8.65.0 发版候选，不含产品语义变更）：
  ① 复制审计用例改为监听前注入 `ReplicationManager`（`StartIsolatedServerWithOptions`），
  消除 C1b observer 与测试并发写 Handler 的 DATA RACE；
  ② `TestRegressionRdbConcurrentConfigChange` 从旧 no-op 配置断言改为 maxmemory/save/appendonly
  新语义（合法值生效、非法值明确拒绝）；
  ③ soak 采样生命周期修正：负载结束立即 cancel+Wait（避免停服/下一阶段混入）、standalone
  区分停服泄漏基线与稳态负载基线；goroutine 判据改「净增长 + 回归斜率」，短窗口仅强上升
  趋势告警、长窗口保留泄漏判据；`TestRegressionFailoverOscillation` 已复验通过。
- **B 阶段已完成（2026-12-26 07:14 UTC）**：5h standalone（18004.62s，600 样本，health 1.00，
  goroutine delta -13、净增长为负）+ 15m short-strict + 30m replication PASS，evolution gate PASS、
  0 anomalies；产物 `/root/soak/BoltDB-r1-b/report/`。
- **A 阶段已完成**：1h standalone+15m+30m PASS；报告 `/root/soak/BoltDB-r1/report/`。
- **feature profile 实现与 smoke 已完成（2026-12-26）**：P0-A/P0-B/P0-C 落地；3m+1m+2m
  三阶段 PASS（`118:/root/soak/BoltDB-feature-smoke-admit/summary.md`）。修复普通 BGSAVE
  完整 RDB `[]byte` 峰值（改流式临时文件 + rename）及淘汰策略并发准入误判 OOM；1MiB
  放大复验、相关包/集成回归、复制三件套均 PASS。详见
  `docs/audits/soak-feature-profile-2026-12-26.md`。
- **最终门禁暴露并修复的两处并发缺陷**：① `CLIENT LIST` 读取订阅计数未持 subscriber
  锁（与并发 UNSUBSCRIBE 形成 DATA RACE）→ `SubscriptionCounts()` 单次读锁；
  ② `sendPSYNC` 解析 FULLRESYNC 响应头后立即提交 `lastReplId/lastOffset/lastAppliedTS`，
  而 RDB 尚未读取/加载 → 等待方提前判定已同步、RDB 加载失败重连还可用未加载快照的 ts
  走 CONTINUE 漏数据。改为 RDB 加载成功后才 `applyFullResyncHeader`（pre-fix 红测试
  `fullresync_state_test.go`）。
- **BGSAVE 快照栅栏与 SampleKeys 采样修复（2026-12-26）**：首次 1h feature soak 暴露两类
  真实缺陷：① `RDBBackupManager.Backup` 未持 snapshotMu 写栅栏，与淘汰删除并发报
  `BGSAVE failed: Key not found`（pre-fix `rdb_backup_fence_test.go` 红 → 修复 Backup/
  BackupWithCompression）；② `SampleKeys` 随机 8 字节前缀 Seek 在真实 key 分布下退化为
  只看字典序最前段，被过期 TTL 残留 TYPE_ 死键占满后永久 0 候选，导致 37k 存活 key 下持续
  OOM（SIGQUIT 栈与现场 DB 副本实证）。修复：BGSAVE 写栅栏 + 负载客户端 30s 读超时 +
  进度日志；`SampleKeys` 改持久化轮转游标（pre-fix `TestSampleKeysNotPrefixBiased` /
  `TestSampleKeysSkipsDeadPrefixRun` 红 → post-fix 绿；maxmemory 26 项回归绿）。**后续已完成**：
  最终全量门禁 PASS（2026-12-26 17:47 UTC）、发版 feature soak PASS（14:58 UTC，
  standalone evicted=346/evicted_clients=2/rdb_saves=971、replication master_evicted=212/
  slave_evicted=0/lifecycle=1/rdb_saves=584）；全量门禁另暴露阻塞命令 `BLPOP 0` 持
  `SnapshotMuRLock` 导致 SAVE/BGSAVE 写栅栏死锁，已修（`4472cb8`：阻塞等待前暂停读锁、
  醒来重新获取，pre-fix 红→post-fix 绿）。**收口（2026-12-27）**：C=8h 基础 soak（窗口缩减自 12h；
  standalone 28804s PASS / short-strict 15m / replication 30m / evolution PASS / 0 anomalies）
  PASS；D=8h 按窗口省略；tag `v8.65.0`（`152131f`）GHA `lint`+`release` 绿，118 `/usr/local/bin/bolt`
  与 2.16 `/usr/local/bin/boltDB` 已部署并巡检（均 `boltdb-v8.65.0`、`.prev`=v8.64.0、
  PING/DBSIZE/复制/CONFIG/journal/Loki 0 异常；见审计 §3.5）。

## 9. 连接读模型收口（完成：2026-12-27）

- `CLIENT TRACKING OFF` 后继续由 tracking loop 处理普通命令；tracking 连接进入 Pub/Sub 或
  MONITOR 时，唯一 `connectionCommandReader` 的命令/错误 channel 随事件循环交接，不再新建
  reader，也不再按 tracking 标志决定是否退回主循环。
- Pub/Sub 与 MONITOR 都继续消费 `trackingOut`，保留 invalidate 与 message/MONITOR 行混合帧；
  replication takeover 通过显式返回值交还 socket 所有权。
- Redis 8.2.1 探针确认混合推送语义；pre-fix 两测试分别复现 `PUBLISH :0` 与 MONITOR EOF，
  post-fix 定向 20 轮、server 全包、相关集成 `-race` 及静态门禁全绿。报告：
  `docs/audits/tracking-mixed-mode-reader-2026-12-27.md`。
- 边界：MONITOR 仍保持既有 PING/QUIT 命令子集；不新增 tracking + Pub/Sub + MONITOR
  三重模式语义声明。普通非 tracking 主循环快路径不变。

## 10. 建议执行顺序

1. **R1/R2 与连接读模型收口已完成**；后续变更不自动发版。
2. **R3 支持子集（含 REPL_NONE/AOF local-only）、R4b RSS 观测与硬上限、R5a/R5b/R5c 已完成**；
   R4b/R5 已随 v8.66.0/v8.67.0 发版，Lua REPL_NONE/AOF 已随 v8.68.0 发版。
3. R6/R7/R8 仅在各自前置条件满足时启动；LFU 与 AOF 维持不做，避免扩架构。

## 11. 后续质量与性能收口（2026-12-27 ～ 12-29）

- **RSS 观测**：真实 Linux proc statm RSS 与来源标记，详见 R4b 与对应审计。
- **REPLLOG 水位缓存**：`ReplLogCurrentTS` 只由实际 REPLLOG/NOOP 提交推进，清库失效、
  重开库重新初始化；pre-fix ROLE 超时栈 → post-fix ROLE/Sentinel 均 0.49s。报告
  `docs/audits/repl-current-ts-cache-2026-12-27.md`。
- **淘汰测试确定性**：内存曲线与 LRU 采样不再受全包 GC/默认采样随机性影响；生产 Alloc
  口径不变。报告 `docs/audits/maxmemory-test-determinism-2026-12-27.md`。
- **最终集成门禁**：118 远端 detach、1800s 预算，`cmd/integration` 1089.226s PASS、exit 0，
  无 FAIL/DATA RACE；早期短预算超时只保留为诊断历史。
- **10h feature soak v6 PASS（2026-12-28）**：8h standalone + 1h short-strict + 1h replication
  全绿；预热基线 + 64MiB headroom + 滑动窗口显式删除旧 key（含 TTL 死键）+ 严格对比前
  PERSIST TTL 消歧。报告 `docs/audits/feature-soak-memory-baseline-2026-12-27.md`。
- **P1 三语言客户端套件补新能力覆盖（2026-12-28，已合入 main）**：R3 Lua/R5 RDB/R4b RSS
  端到端断言；本机 py/cli/node 与 118 Linux py/node 全绿。报告
  `docs/audits/p1-client-suite-new-features-2026-12-28.md`。
- **SampleKeys 长死键前缀加固（2026-12-29）**：空结果预算提升至 8192 + 淘汰路径 4 次
  有限重试，消除存在存活 key 时的瞬时 `no_candidates` OOM。报告
  `docs/audits/samplekeys-dead-prefix-hardening-2026-12-29.md`。
- **R4b RSS 硬上限（2026-12-29，v8.67.0 已发版）**：`maxmemory-resident`/`maxmemory-strict` 实现
  RSS 上限与淘汰/准入交互，CONFIG/REWRITE/TOML/INFO 全链路；118 全包/集成/静态与三语言
  套件全绿。报告 `docs/audits/r4b-resident-hard-cap-2026-12-29.md`。
- **Lua REPL_NONE/REPL_AOF local-only（2026-12-29，v8.68.0 已发版）**：同事务 NOOP 墓碑保 ts 连续、
  repl 策略门隔离并发外部写；`replicate_commands()` 对齐 Redis 8.2.1 为 no-op。118 定向/
  server+store+replication 全包/Lua 集成+复制回归/静态门禁与三语言套件全绿。方案
  `docs/plans/lua-repl-none-aof.md`，报告 `docs/audits/lua-repl-none-aof-2026-12-29.md`。
- **v8.68.0 发版部署（2026-12-30）**：Lua REPL_NONE/AOF local-only 上线；118 全量 15 包/
  静态门禁/三语言套件/短 feature smoke PASS；tag `v8.68.0`（`f79f6c5`）GHA release run
  `52662272682` success；`boltDB-v8.68.0-linux-amd64` sha256 `cd6ea102...dcbe45` 校验一致；
  118/2.16 已部署 `boltdb-v8.68.0`（`.prev`=v8.67.0），DBSIZE 63/6092、烟弹/配置字段/
  journal/Vector/Loki 巡检通过；24h feature soak（18h+2h+4h）运行中。报告
  `docs/audits/v8.68.0-release-2026-12-30.md`。
- **v8.67.0 发版部署（2026-12-29）**：R4b RSS 硬上限上线；118 全量 15 包/静态门禁/短 feature
  smoke PASS；tag `v8.67.0`（`9a78a3e`）GHA release run `52470046562` success；
  `boltDB-v8.67.0-linux-amd64` sha256 `e329931c...82433d` 校验一致；118/2.16 已部署
  `boltdb-v8.67.0`（`.prev`=v8.66.0），DBSIZE 63/5549、烟弹/新配置字段/journal/Vector/Loki
  巡检通过。报告 `docs/audits/v8.67.0-release-2026-12-29.md`。
- **v8.66.0 发版部署（2026-12-29）**：118 全量 `-race -timeout 3600s -p=1` 15 包全绿
  （integration 1112.936s / regressions 1051.713s），静态门禁/govulncheck 全 exit 0；
  SampleKeys 修复后短 feature smoke（3m+1m+3m）PASS，10h v6 长时 feature soak PASS 背书；
  tag `v8.66.0`（`572a884`）GHA release run `52448898339` success；118/2.16 已部署
  `boltdb-v8.66.0`（`.prev`=v8.65.0）并完成 PING/DBSIZE/烟弹/proc_statm/CONFIG/journal/
  Vector/Loki 巡检。报告 `docs/audits/v8.66.0-release-2026-12-29.md`。
- 当前部署版本为 **v8.68.0**；24h feature soak 观察中，后续按需启动暂缓项。

## 12. 通用执行约束

- 任一工作包：先实测 Redis 8.2.1 → pre-fix 判别测试红 → 最小实现 → post-fix 定向 + 118
  `-race` 相关全包/复制回归 + 静态门禁逐项真实退出码；文档同步 `compatibility.md`、
  `docs/plans/backlog-by-demand.md`、TODO 与本路线图。
- 新增/变更配置必须 CONFIG GET/SET/REWRITE/TOML/启动恢复一致；新增命令按注册清单接线。
- 测试只在 118 编译容器，2.16 只部署；不自动 commit 之外的破坏性操作、不自动发版。
