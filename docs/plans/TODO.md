# BoltDB 待办列表

> 本文件只列**未完成**的工作。已完成阶段的过程记录归入对应设计文档（`a4-engine-seq-replication.md`、
> `1c-complete-fix-design.md`）或下方「已收口」索引；逐提交细节以 `git log` 为权威。
> 2026-09-05 整理：删除 296 行中已完成的堆积记录，迁入上述文档。
> 2026-09-06 整理：删除已收口大节（§1 阶段 1 / §5 C4 / §6 lost 过程记录 / §7 扫面批次与审计——
> v8.58.0 发版内容，见 CHANGELOG.md + 下方已收口索引）。
> 2026-12-15 整理：清掉已收口大节正文（§2 A4 阶段 2 / §3 dw 验收 / §8 EXPIRE 规范化 / §9 done-前缀读），
> 结果摘要收进下方「已收口」索引（权威记录：CHANGELOG.md v8.60.0 + 对应 commit）。
> **发版门禁（2026-12-22 更新）**：GitHub Actions 只保留 `lint`（push/PR）和 `release`（tag），
> **不再跑测试**。发版前在 **118 编译容器**执行 `golangci-lint`、`go tool govulncheck ./...` 与
> `go test -race -timeout 3600s -p=1 ./internal/... ./cmd/integration/...`（无 `-short`），不得直接运行
> 默认连接 2.16 的 `remote-test.sh` / `release-check.sh`。
> Nightly Soak 的 GHA cron 已移除，固定在同一代码工作区手动运行 `scripts/run_nightly_soak.sh`
> （不配 cron；`nightly-soak.yml` 仅保留手动 `workflow_dispatch`）。
> **v8.68.0 已发版并部署 118/2.16（2026-12-30）**：Lua `REPL_NONE`/`REPL_AOF`
> local-only 上线；GHA release run `52662272682` 绿，资产 checksum 校验通过，两台均
> `boltdb-v8.68.0`（`.prev` 回滚点为 v8.67.0），DBSIZE 63/6092、PING/烟弹/新配置字段/
> journal/Vector/Loki 巡检 0 异常；24h feature soak（18h+2h+4h）已启动。详见
> `docs/audits/v8.68.0-release-2026-12-30.md`。
> **v8.67.0 已发版并部署 118/2.16（2026-12-29）**：R4b RSS 硬上限上线；GHA release run
> `52470046562` 绿，资产 checksum 校验通过，两台均 `boltdb-v8.67.0`（118 `/usr/local/bin/bolt`、
> 2.16 `/usr/local/bin/boltDB`，`.prev` 回滚点为 v8.66.0），DBSIZE 63/5549、PING/烟弹/新配置
> 字段/journal/Vector/Loki 巡检 0 异常。详见 `docs/audits/v8.67.0-release-2026-12-29.md`。
> **v8.66.0 已发版并部署 118/2.16（2026-12-29）**：GHA release 绿，资产 checksum 校验通过，
> 两台均 `redis_version:boltdb-v8.66.0`（118 `/usr/local/bin/bolt`、2.16 `/usr/local/bin/boltDB`，
> `.prev` 回滚点为 v8.65.0），DBSIZE 63/5549、PING/烟弹/CONFIG/journal/Vector/Loki 巡检 0 异常。
> 详见 `docs/audits/v8.66.0-release-2026-12-29.md`。
> 历史：v8.65.0 于 2026-12-27 发版部署（tag `152131f`，见 `CHANGELOG.md` 与
> `docs/audits/soak-feature-profile-2026-12-26.md` §3.5）。
> 2026-07-21 的「测试跳过根因与恢复计划」随之作废：跳过根因就是 GHA 资源不足；
> `-short` 现在只用于本地/日常轻量检查。
> **最近发版**：v8.68.0（2026-12-30，tag `f79f6c5`）已部署 118/2.16——见 `CHANGELOG.md` 与
> `docs/audits/v8.68.0-release-2026-12-30.md`。

## 后续候选任务优先级（2026-12-27 备忘）

> 以下是候选建议，不是既定排期；任一工作包需用户明确指派/确定时机。
> 详细方案与边界以 `docs/plans/remaining-roadmap.md` 为准。

| 优先级 | 可选任务 | 内容 / 价值 | 成本与前置 |
|---|---|---|---|
| **已完成** | **v8.66.0 发版部署（2026-12-29）** | TRACKING 唯一 reader、R3 Lua stage4、R5a/b/c RDB、R4b RSS、REPLLOG 缓存、maxmemory 确定性、10h feature soak 夹具、P1 套件、SampleKeys 加固全部上线 | 118/2.16 已部署并巡检；报告 `docs/audits/v8.66.0-release-2026-12-29.md` |
| **已完成** | **三语言客户端套件补新能力覆盖（2026-12-28）** | R3 Lua/R5 RDB/R4b RSS 断言已合入 main；本机 py 389/cli 188/node 256 全绿，118 Linux py/node PASS（`proc_statm`） | 报告 `docs/audits/p1-client-suite-new-features-2026-12-28.md` |
| **已完成（v8.67.0 已发版）** | **R4b RSS 硬上限** | `maxmemory-resident` / `maxmemory-strict` 与淘汰/准入交互已实现并验收：定向/全包/集成/三语言/静态门禁全绿 | 报告 `docs/audits/r4b-resident-hard-cap-2026-12-29.md`；发版时机由用户决定 |
| **已完成（v8.68.0 已发版）** | **Lua `REPL_NONE` / `REPL_AOF` 真正支持** | 升级为可验证的 local-only 语义（NOOP 墓碑保 ts 连续）+ `replicate_commands()` no-op；118 全包/集成/静态与三语言套件全绿 | 报告 `docs/audits/lua-repl-none-aof-2026-12-29.md`；已随 v8.68.0 发版 |
| **P2** | **发版后稳定性与生产观察** | 针对新特性跑更长 feature soak，检查 Loki/journal、RSS、淘汰、BGSAVE、复制水位与追踪连接行为 | 发版后执行；118 只测试，2.16 只观察/部署 |
| **暂缓** | **R6 Vector Set HNSW、R7 多 DB、R8 PGO** | 分别需要真实向量检索需求、真实多库隔离需求、生产代表性 profile | 都是大工程，不建议无明确需求主动开工 |
| **不做** | **R4a LFU、R9 AOF** | 维持明确拒绝/报错边界 | 除非用户明确要求改变架构边界 |

## 待办

> **待办现状（2026-12-22；HEAD `bc7535a`）**：15 个核心命令/协议族及 JSON、TimeSeries 扩展族均已审核收口。
> TD-1～TD-5、nightly-soak 与 MIGRATE 正确性均已收口，118 全量 `-race` 和 nightly baseline 全绿。
> **今后所有测试固定到 118 编译容器，2.16 只用于部署、不运行任何测试。**
>
> **当前路线（2026-12-27；R1 完成）**：R2 三语言端到端回归已完成（redis-py 355/node 222/
> cli 150 全绿；修复 Lua RESP2 nil、TRACKING OFF reader 抢读、TS.INFO RESP2 Null）——报告
> `docs/audits/r2-client-end-to-end-regression-2026-12-25.md`；**R1 已完成**：最终全量
> `-race -p=1` 门禁全绿（`4472cb8`：integration 1478.976s/regressions 1041.301s）；govulncheck 0；
> B=5h+15m+30m 基础 soak PASS（2026-12-26 07:14 UTC）；发版 feature soak PASS
> （14:58 UTC，1h+15m+30m）；C=8h 基础 soak（窗口缩减自 12h）PASS（2026-12-27 02:50 UTC，D 省略）；
> tag `v8.65.0` GHA release 绿并已部署 118/2.16。详见 `remaining-roadmap.md` §8。
> **连接读模型已于 2026-12-27 收口（未发版）**：tracking + Pub/Sub/MONITOR 复用唯一 reader，
> 混合 invalidate/message/MONITOR 帧不丢；pre-fix 双红 → post-fix 定向 20 轮、server 全包、
> 相关集成 `-race` 与静态门禁全绿。报告 `docs/audits/tracking-mixed-mode-reader-2026-12-27.md`。
> **R5a RDB 快照保留策略已于 2026-12-27 完成（未发版）**：`max-rdb-snapshots` 默认 0，成功保存后
> 清理受管旧快照，CONFIG/TOML/REWRITE/INFO 全链路；backup/replication/server/main 全包与
> SAVE/CONFIG 集成 `-race`、静态门禁全绿。报告 `docs/audits/rdb-snapshot-retention-2026-12-27.md`。
> **R5b 启动恢复已于 2026-12-27 完成（未发版）**：`load-latest-rdb = "on-startup"` 默认 off，
> 物理空库 + 最新快照 + 临时库预验 + 非空保护；真实进程首次 recovered、修改后重启 changed；
> backup/store/replication/server/main 全包及集成 `-race`、静态门禁全绿。报告
> `docs/audits/rdb-startup-restore-2026-12-27.md`。**R5c 快照工具已于 2026-12-27 完成（未发版）**：
> `scripts/rdb_snapshot.sh` + `cmd/rdbcheck` list/latest/validate，API/CLI/脚本/相关包 `-race`、
> 静态门禁与仓库外只读校验全绿。报告 `docs/audits/rdb-snapshot-tool-2026-12-27.md`。
> **R3 Lua 阶段 4 支持子集已于 2026-12-27 完成（v8.66.0 发版）；REPL_NONE/REPL_AOF 已于
> 2026-12-29 完成（v8.68.0 发版）**：管理命令/嵌套拒绝、脚本 ACL、`REPL_ALL`/`REPL_REPLICA`；`REPL_NONE`/`REPL_AOF`
> 现为 local-only（同事务 NOOP 墓碑保 ts 连续、副本不 apply），`replicate_commands()` 对齐
> Redis 8.2.1 为 no-op；118 全包/集成/静态与三语言套件全绿。报告
> `docs/audits/lua-repl-none-aof-2026-12-29.md` 与
> `docs/audits/lua-stage4-security-replication-2026-12-27.md`。
> **R4b RSS 观测已于 2026-12-27 完成；硬上限已于 2026-12-29 完成（均未发版）**：
> `maxmemory-resident`/`maxmemory-strict` 实现 RSS 上限与淘汰/准入交互，CONFIG/REWRITE/TOML/
> INFO 全链路；已随 v8.67.0 发版（报告 `docs/audits/v8.67.0-release-2026-12-29.md`；验收
> `docs/audits/r4b-resident-hard-cap-2026-12-29.md`）。早期观测记录：INFO 改用 Linux proc statm
> 真实 RSS 并标注来源，Alloc/maxmemory 判定不变。server、静态门禁与最终 integration
> 全包通过；报告 `docs/audits/r4b-rss-observation-2026-12-27.md`。
> **REPLLOG 水位缓存修复已于 2026-12-27 完成（未发版）**：ROLE/INFO 不再反复反向扫描已删除
> 日志，pre-fix 全包栈定位到 `ReplLogCurrentTS`，post-fix ROLE/Sentinel 均 0.49s；缓存、清库、
> NOOP、重开库回归及后续复制验证见 `docs/audits/repl-current-ts-cache-2026-12-27.md`。
> **maxmemory 淘汰测试确定性已修复（2026-12-27，未发版）**：GC 敏感内存阈值与 LRU 默认采样
> 随机性分别定位；生产 Alloc 口径不变，淘汰测试 10 轮、server 全包 3 轮全绿。报告
> `docs/audits/maxmemory-test-determinism-2026-12-27.md`。
> **SampleKeys 长死键前缀加固已完成（2026-12-29）**：pre-fix 1200 连续死键返回
> 0 候选红；空结果预算提升至 8192 + 淘汰路径 4 次有限重试；store/server 全包、相关集成与
> 静态门禁全绿。报告 `docs/audits/samplekeys-dead-prefix-hardening-2026-12-29.md`。
> **v8.66.0 发版候选门禁已全绿（2026-12-29）**：118 全量 `-race -timeout 3600s -p=1`
> 15 包 PASS（integration 1112.936s / regressions 1051.713s）；静态门禁/govulncheck 全 exit 0；
> 短 feature smoke 三阶段 PASS（`boltdb-8.66.0`）。10h v6 PASS 作为长时背书。
> **最终完整集成已闭环（2026-12-27）**：118 远端 detach、1800s 预算，`cmd/integration`
> 1089.226s PASS、exit 0；日志仅一行 `ok`，无 FAIL/DATA RACE。早期 180/360/600s 仅为预算不足
> 的诊断记录，不再作为未闭环项。
> B1 发版 v8.64.0 与 B2 5h soak 已完成；
> C1 CLIENT TRACKING 核心链路、资源上限行为与 C1b 正确性收口（`ac40650`、`602aee6`、`41f8a1d`）、
> C2.1 maxmemory/noeviction、C2 阶段 2（P1 maxmemory-clients、P2 淘汰策略）与 **C3 save 自动
> BGSAVE** 均已完成；剩余任务见 `docs/plans/remaining-roadmap.md`；
> 后续仅 C5 HNSW、C4 多 DB 与 B7 PGO 按需/待前置条件；RSS 硬上限已随 v8.67.0 发版，Lua REPL_NONE/AOF 已随 v8.68.0 发版；
> LFU 与 AOF 明确不做。R1 已完成：v8.65.0 已发布并部署 118/2.16（feature 1h+15m+30m soak、
> B=5h 基础 soak、C=8h 基础 soak（窗口缩减）、最终全量门禁及静态/govulncheck 均 PASS；D 按窗口省略）。
> **B2 第 1 次 soak 失败根因已修复（`ae6e615`）**：非 BoltDB 泄漏——soak 期间 727 万行
> 「写入响应失败」WRN（客户端超时断开，占日志 99.6%）被 `go test -v` 的 os/exec 输出缓冲
> 累积到 1.6GB，`bytes.growSlice` 请求 3GB 时 `fatal error: runtime: out of memory`（OOM 时仅
> 27 goroutine）。修复：①连接关闭类写失败（net.ErrClosed/broken pipe/reset）降级 Debug
> （`logWriteResponseError`，`ae6e615`）；②soak 脚本改 `go test -race -c` 编译后直接跑 .test 二进制
> （输出经 tee 落文件，不驻留内存）；③`TestLuaScriptKill` -race 暴露 `runningScriptState.dirty`
> 数据竞争 → 改 `atomic.Bool`（`d0637af`）；④**第 2 次 soak 暴露临时端口耗尽**：每场景迭代新建连接
> （50 客户端 ~460 conn/s）60s 内打满容器 28k 端口段（CentOS 7 `/proc/sys` 只读不可调），dial 失败
> 被静默吞掉致 soak 空转 → client loop 节流 150-300ms/迭代（~160 conn/s，TIME_WAIT 稳定 ~11k，
> `0e33f8f`）。3m 验证 PASS（无 dial 错误/无 DATA RACE/goroutine delta -20）。第 3 次 5h soak 跑到 2h43m
> 时 **SSH 断线（broken pipe）连带杀掉远端 soak 进程**（前 2h43m 数据健康：0 告警、goroutine 92-182、
> heap 173-802MB 锯齿）。改为 `setsid nohup` 后台 detach 启动（不受 SSH 断线影响）+ 本地轮询任务等完成。
> **第 4 次 5h soak 完成（2026-12-25 05:52 UTC）**：standalone 5h **PASS**（18004s，degradation OK，
> goroutine 60-183 稳定、heap 173-802MB 锯齿、0 dial 错误）+ replication 30m **PASS** + evolution gate 通过。
> **ShortStrict 15m 报 1 个 lifecycle mismatch 并暴露真实复制缺陷**：master 的 `PropagateCommand` 在
> `FeedSlave` 写失败后**只计数不移除**失效 slave——`CLIENT KILL TYPE slave` 后旧连接永久残留，
> send_drop_count 累积到 28、每条写命令向死连接重试。修复：写失败 → `SetReady(false)` + 释放 propMu 后
> `RemoveSlave`（`feed_dead_slave_test.go` pre-fix 红 → post-fix 绿）；并发写用 CAS 翻转 Ready
> 避免计数放大；lifecycle 检查由固定 500ms sleep（必落重连窗口→19/19 pending）改 15s 轮询收敛。
> 验证：15m ShortStrict PASS（`df76239`）+ 4m 复测（4/4 lifecycle passed、send_drop_count 1:1）。
> v8.64.0 已部署 118/2.16；其后的 C1 实现与文档提交（`9f8b139`→`ec79b5c`）为下一版候选。
> TD-6 PGO 暂缓（需生产代表性 profile）。
> B3/B4/B5/B6 均于 2026-12-24 完成（见下方审计历史表）。

### Soak 评审后续工作包（2026-12-26，实现与 smoke 已完成）

方案：`docs/plans/soak-feature-profile.md`；报告：`docs/audits/soak-feature-profile-2026-12-26.md`。
**P0-A/P0-B/P0-C 已实现，3m+1m+2m feature smoke 与发版 feature soak（1h+15m+30m，14:58 UTC）PASS。**
基础 B/C/D 仍不等于 C1–C3 特性验证（B 基础 soak 已 PASS）。

- **P0-A 基础清理/严格判据**：soak replication cleanup 走 StopSlaveReplication → listener →
  Handler.Shutdown → backup.Wait → DB.Close；`SOAK_REPL_STRICT_CONVERGENCE=1` 超时判死；
  `SOAK_REPL_FULL_COMPARE=1` 全量 key 比对（不再 2000 采样）；chaos 固定 seed/事件时间线，
  GET error/value mismatch/timeout 分开判据；cluster 未采集信息标 not-collected。
- **P0-B feature profile**：启用 RESP3 TRACKING（含 BCAST/OPTIN/REDIRECT/TTL）、maxmemory
  allkeys-lru/volatile-ttl（可触发而非 OOM 空转）、maxmemory-clients 驱逐、save="1 1" 自动
  BGSAVE、主从淘汰 DEL 传播与 tracking 失效、关闭时在途保存收束；触发计数本身必须断言，
  禁止“配置打开但从未触发”的假 PASS。
- **P0-C 脚本与报告**：新增 feature soak 入口（不破坏 `run_nightly_soak.sh` 基础口径），
  报告 profile/特性开关/seed/实际版本/full compare/严格收敛/样本/清理状态与真实退出码；
  每阶段独立路径；保留报告、清临时二进制与 Badger 数据。
- **验证阶梯**：P0-A pre-fix 红→绿 → feature smoke（3m+1m+2m）→ 复制/shutdown/三客户端回归
  → 发版 feature soak（1–2h standalone + 15m short-strict + 30m replication）→ 全量门禁/tag。
- **时间**：B 完成后先实现并跑 smoke，随后 feature soak；C/D 可据窗口缩减 D，但不压缩特性
  触发断言、修复与部署巡检。报告放 `docs/audits/soak-feature-profile-<date>.md`，并同步
  `docs/replication/verification.md`、`docs/nightly-soak-prompt.md` 与 `AGENTS.md`。
- **smoke 暴露并已修复两处生产路径问题**：普通 BGSAVE 改为流式临时文件 + rename，避免完整
  RDB `[]byte` 峰值；淘汰策略的准入在快照读锁前统一完成，消除并发分配导致的误判 OOM。
  1MiB 放大复验与正式 16MiB 三阶段 smoke 均 PASS，相关包/集成/复制三件套回归全绿。
- **最终门禁增修两处并发缺陷**：CLIENT LIST 订阅计数 DATA RACE（`SubscriptionCounts()`
  单次读锁）；FULLRESYNC 响应头提前提交 applied ts（改为 RDB 加载成功后再提交，避免
  WaitForReplicaSync 提前通过与 RDB 失败重连漏快照）。
- **BGSAVE 快照栅栏 + SampleKeys 采样修复（2026-12-26）**：① `Backup`/
  `BackupWithCompression` 生成 RDB 持 snapshotMu 写栅栏（pre-fix `rdb_backup_fence_test.go`）；
  ② `SampleKeys` 随机前缀 Seek 在真实 key 分布下退化为固定前缀扫描，被过期 TTL 残留 TYPE_
  死键占满后永久 0 候选（37k 存活 key 仍持续 OOM）；改为持久化轮转游标 + 预算 1024..8192
  原始键（pre-fix `TestSampleKeysNotPrefixBiased`/`TestSampleKeysSkipsDeadPrefixRun` 红
  → post-fix 绿，maxmemory 26 项回归绿）；负载客户端 30s 读超时 + 30s 进度日志。
  发版 feature soak 重跑中。

### 下一步实施路线（2026-12-25 规划）

> **剩余任务权威列表：`docs/plans/remaining-roadmap.md`**（R1 发版部署 C1–C3、**R2 新能力
> 端到端回归已完成 2026-12-25**、R3 Lua 阶段 4、R4 C2 收尾、R5 RDB 保留/恢复、R6–R9
> 暂缓/不做）。以下为已完成 C1–C3 的历史路线与验证记录；新工作包按该路线图经用户指派启动。

| 顺序 | 工作包 | 优先级 | 边界 |
|---|---|---|---|
| 1 | **C1b：TRACKING 过期/复制/NO-EVICT 正确性收口**（已完成） | P0 | 解决本地缓存可能永久陈旧；不新增命令 |
| 2 | **C2.1：maxmemory + noeviction**（已完成） | P1 | 只做内存上限与 OOM 拒绝，不做 LRU/LFU |
| 3 | **C3：save 规则自动 BGSAVE**（已完成） | P2 | 自动快照与状态；AOF 继续明确不做 |
| 暂缓 | C5 HNSW、C4 多 DB、C6 Lua 阶段 4、B7 PGO | — | 大工程、低需求或缺少生产 profile |

#### C1b：CLIENT TRACKING 正确性收口（已完成：A/B/C 全部收口）

方案：`docs/plans/client-tracking-expiry-replication.md`。

**现状证据**：普通 backlog 命令与 `REPLLOG` feed 在 `internal/replication/reconnect.go`
直接经 `executeReplicatedCommand` 写 store，绕过 server `processRequest`，所以副本 tracking 客户端
收不到失效；Badger TTL 主要依赖判活/压缩，没有统一的主动过期通知；tracking 固定推送队列溢出
当前无条件断连，尚未差分 `CLIENT NOEVICT ON` 对输出缓冲超限断连的抑制语义。

**工作包 A——复制 apply 失效（已完成，见方案 §2）**：`replication.ApplyObserver`
（`SetApplyObserver`）+ 成功 apply 后回调（普通命令 / REPLLOG feed / `LoadRDB` 数据集替换）；
server `trackingApplyObserver` 复用 `writeKeysForTracking`，origin=nil；`handleConnection` 安装一次。
pre-fix 红（`TestClientTrackingReplicaLiveInvalidation` 2s 超时）→ post-fix 绿（SET/DEL 推送、
未追踪 key 不推）；单测 `TestApplyObserverFeedCommand`/`TestApplyObserverDatasetReplaced`。

原方案记录：

- 在复制层增加**成功 apply 后回调**，由 server 注册失效监听器，避免 `replication → server` 包依赖。
- 同时覆盖普通数据命令与 `REPLLOG` feed；成功才逐 key 推送，apply 失败/跳过不得提前推送。
- 副本不得因此再次传播写命令；FULLRESYNC 替换数据集时发 `invalidate null`，避免逐键遗漏。
- 验收：客户端连副本 TRACKING，主节点 SET/DEL/EXPIRE 后收到失效；覆盖 live push、PSYNC 补发、
  FULLRESYNC；同一重放只推一次，主副本客户端互不串扰。

**工作包 B——TTL 自然过期失效（已完成，见方案 §3）**：`tracking_expiry.go` 按 key
`time.AfterFunc` + seq 代际（无常驻 goroutine、不扫全库）；读写钩子与副本 observer 调
`refreshTrackingExpiry`（只对有追踪兴趣 key：byKey 或 BCAST 前缀匹配）；到期 `Exists` 判活 →
`invalidate([key], nil, false)`（仍存活按剩余 TTL 重排）；覆写无 TTL/PERSIST/DEL/改期 → 取消/重排；
FLUSHDB/FLUSHALL/OnDatasetReplaced 与最后客户端注销 clear；Handler.Shutdown stop。
pre-fix 红（到期测试 3 个超时）→ post-fix 7 测试绿（含 NOLOOP/BCAST/改期/不重复/FLUSH）；
`internal/server` 全包 `-race` PASS。

**工作包 C——NO-EVICT 背压交互（已完成，见方案 §4）**：Redis 8.2.1 实测（flags=tBe 仍被
"scheduled to be closed ASAP" 断开，`client_output_buffer_limit_disconnections` 递增）+ 源码
（NO_EVICT 只用于 maxmemory-clients 驱逐）证明 tracking 背压断连本就对齐，无需 outbox；顺带修复
BoltDB 既有偏离——`exceedsOutputBufferLimit` 不再因 noEvict 放行、`CLIENT LIST` 标志 `O`→`e`；
新增 `TestExceedsOutputBufferLimitNoEvictNotExempt` / `TestTrackingBackpressureClosesEvenWithNoEvict`
（pre-fix 红 → post-fix 绿）。**边界**：NO-EVICT 不是 maxmemory 写入 OOM 豁免（C2.1 不复用）。

**C1b 启动顺序（严格按此执行）**

1. 新建 `docs/plans/client-tracking-expiry-replication.md`：记录 Redis 8.2.1 探针结果、事件时序、
   回调接口、过期代际模型、NO-EVICT 队列背压模型与 shutdown 顺序；方案未定前不改主链路。
2. 先写 pre-fix 判别测试/差分探针并确认红：副本收不到 SET/DEL 失效、TTL 到期无 push、NO-EVICT
   背压与 Redis 不一致；同时固定「成功一次只推一次 / apply 失败不推 / 旧定时器不推」判据。
3. 按 A → B → C 分提交实现；每个工作包先定向转绿，再跑相关全包，不把三个并发改动混成一次排障。
4. 在 118 执行 `go test -race -p=1`，至少覆盖 `internal/server`、`internal/replication`、复制集成
   回归；静态门禁逐项检查 GOFMT/PROD_LINT/TEST_LINT/GOFIX/VET，补 tracking 并发与 TTL/复制混合
   soak。完成后更新审计报告、`compatibility.md`、TODO 与 backlog；不自动发版。

#### C2.1：maxmemory + noeviction（已完成，见 `docs/plans/maxmemory-noeviction.md`）

- 口径实测选定：`runtime.MemStats.Alloc`（对齐 INFO memory used_memory；空库底噪 ≈90MB，
  40k×1KB 后 RSS ≈205MB）；`maxmemory=0` 无限制。
- 超限非豁免写命令返回 `OOM command not allowed when used memory > 'maxmemory'.`；
  `oomExemptWriteCommands`（Redis COMMAND INFO write 且无 denyoom 的 52 条）与读取命令允许；
  MULTI 入队期 OOM 置 dirty、EXEC 时重检超限整事务 EXECABORT；Lua `redis.call` 写 OOM/读放行；
  RESTORE 拒、RENAME/PUBLISH/FLUSHDB 允；副本 apply（store.WriteCommand 路径）忽略上限对齐 Redis。
- `CONFIG SET maxmemory` 规范化字节数生效（CONFIG GET/REWRITE 返回字节）；`maxmemory-policy`
  仅接受 `noeviction`（其余明确报错，启动配置非 noeviction 告警回退）；`INFO memory` 返回生效值。
- 判别测试 `internal/server/maxmemory_test.go`（pre-fix 红 → post-fix 绿，10 例）；118
  `internal/server` 全包 `-race` + 集成配置用例 PASS；LRU/LFU 淘汰、maxmemory-clients 未实现（声明）。

**C2 阶段 2 方案（P1/P2 均已完成；逐 key 精确记账不做，用淘汰后 GC/压缩 + cgroup 文档替代）**：

1. **P1 `docs/plans/maxmemory-clients.md`（已完成 2026-12-25）**：`maxmemory-clients`
   字节/百分比（分母 = maxmemory，maxmemory=0 禁用）、128KiB 钳制；按内存降序驱逐普通
   连接（100ms ticker + 配置唤醒），跳过 `CLIENT NO-EVICT`（标志获得运行期语义）；
   `evicted_clients` / `mem_clients_normal` / `mem_clients_slaves`（副本恒 0 声明）；
   CONFIG/REWRITE/启动配置。8 单测 + 1 端到端集成（pre-fix 红 → post-fix 绿）；118
   `internal/server` 全包 `-race` + 集成 PASS。实现发现并修正：仅 `conn.Close()` 不能中断
   已缓冲 pipeline 命令 → `state.closingFlag` 即时终止。
2. **P2 `docs/plans/maxmemory-eviction.md`（已完成 2026-12-25）**：5 种淘汰策略
   （allkeys/volatile × lru/random + volatile-ttl；LFU 明确不做）生效；store
   `SampleKeys` 有界近似采样、有界热键环近似 LRU（不建全量 key map）、CONFIG SET
   maxmemory 与写/EXEC/Lua 入口同步淘汰（`keyEvictMu` 串行，`SnapshotMuRLock` 之前）、
   淘汰 DEL 传播副本 + tracking invalidate + 单次上限防风暴 + 超限路径主动 GC。
   8 server 测试 + 2 store 采样测试 + 1 主从集成（pre-fix 红 → post-fix 绿）；118
   store/server/replication/cmd 全包 `-race` + 复制回归三件套 PASS。

#### C3：save 自动 BGSAVE（已完成 2026-12-25）

方案与验证记录：`docs/plans/save-auto-bgsave.md`。

- **默认规则对齐 Redis**：`save = "3600 1 300 100 60 10000"`；`CONFIG SET save` 校验/规范化
  （成对 `seconds>=1 changes>=0`、字面单空格、空串禁用、非法 `Invalid save parameters`）；
  `CONFIG REWRITE`/TOML 单串；`Save *string` 区分未配置与显式空串。无配置文件启动也
  `InitRuntimeConfig` 使默认规则生效。
- **自动调度**：100ms ticker，`dirty >= changes && (unixtime-lastsave) > seconds`（多规则 OR、
  严格大于）；失败后 5s 重试；成功按启动 dirty 基线扣减（保留并发写入）；Handler.Shutdown
  停止调度并 `Backup.Wait()` 等待在途保存。
- **命令/状态**：SAVE/BGSAVE 互斥（`ERR Background save already in progress`）、BGSAVE 参数校验/
  EXEC scheduled；`rdb_saves` 尝试即递增；INFO persistence 7 字段（含 in_progress/status/
  duration/current/saves）；初始 lastsave=启动时刻；失败 BGSAVE 置 err 且 lastsave/dirty 不变。
- **appendonly 明确边界**：`yes` 明确报错（AOF 未实现），启动配置告警回退 `no`，不借 BGSAVE 冒充。
- **脏计数**：移至命令成功分发后（排队/失败/拒绝不增；命令级近似，MSET 计 1）。
- **测试**：server 7 测试 pre-fix 全红 → 绿；backup 互斥/Wait/状态单测；集成 save 端到端；
  TOML save 三态；118 `-race` 全包（backup/server/replication/cmd/boltDB）+ 集成 + 复制回归三件套 PASS；
  静态门禁全 0。
- **已声明偏差**：AOF 不做；dirty 命令级近似；重试按实际时间差；EXEC 内 BGSAVE 立即异步启动；
  CONFIG REWRITE 保存单串（非多行 save 指令）；SHUTDOWN SAVE/NOSAVE 不额外落最终 RDB。

### 命令族审核覆盖（2026-12-22 统计）

**已审：15/15 核心命令/协议族**（均已出报告并落地修复）

| 族 | 规模 | 审核报告 | 修复状态 |
|---|---|---|---|
| zset（含阻塞/ZLEX/ZSCAN/ZRANGESTORE） | 36 handler | `docs/audits/zset-code-audit-2026-12-19.md` | 27 项：`96c3e5c` + `cf0eb6b`（ZS-23/26/27） |
| hash（含字段级 TTL 13 命令） | 15 + 13 | `docs/audits/hash-code-audit-2026-12-20.md` | 25 项：`6ee4882` |
| list（含阻塞/LMPOP/LPOS/LCS 联动） | 22 | `docs/audits/list-code-audit-2026-12-20.md` | 22 项：`4d99102` |
| string + bitmap/LCS（BIT* / BITFIELD / LCS） | 21 + 12 + LCS | `docs/audits/string-code-audit-2026-12-20.md` | 20 项：`ee73ba1` |
| set（S* 17 命令） | 17 | `docs/audits/set-code-audit-2026-12-21.md` | 27 项：`221629f` |
| geo（GEO* 10 命令，含 _RO 变体） | 10 | `docs/audits/geo-code-audit-2026-12-21.md` | 17 项：`21074d2` |
| stream（X* 19 命令） | 19 | `docs/audits/stream-code-audit-2026-12-21.md` | 55 项：`317c1fa` |
| 通用键命令（DEL/EXPIRE 族/RENAME/COPY/DUMP/SORT 等 25 命令） | 25 | `docs/audits/key-code-audit-2026-12-21.md` | 33 项：`f4c459c` |
| 事务/队列（MULTI/EXEC/DISCARD/WATCH/UNWATCH） | 5 | `docs/audits/tx-code-audit-2026-12-21.md` | 18 项：`4dc232a` |
| HyperLogLog（PFADD/PFCOUNT/PFMERGE/PFINFO） | 4 | `docs/audits/hll-code-audit-2026-12-21.md` | 18 项：`f97635a` |
| Pub/Sub（PUBLISH/SPUBLISH/(P|S)SUBSCRIBE/(P|S)UNSUBSCRIBE/PUBSUB） | 9 | `docs/audits/pubsub-code-audit-2026-12-21.md` | 11 项：`2f94b9e` |
| 管理/可观测（CLIENT/CONFIG/COMMAND/ACL/SLOWLOG/MEMORY/LATENCY/DEBUG/INFO 等约 40 命令） | ~40 | `docs/audits/admin-code-audit-2026-12-21.md` | `5ccbd91` |
| Cluster 命令面（CLUSTER 约 28 子命令 + KEYSLOT/哈希） | ~28 | `docs/audits/cluster-code-audit-2026-12-22.md` | `8d23be7` |
| 复制协议（REPLICAOF/SLAVEOF/ROLE/WAIT/REPLCONF/PSYNC/SYNC/FAILOVER） | 8 | `docs/audits/replication-code-audit-2026-12-22.md` | `57b0e19` |
| 协议/RESP 形态（共享序列化 + RESP2/RESP3 嵌套、Null、Map/Set/Double/Verbatim/Push） | 311 场景 | `docs/audits/resp-code-audit-2026-12-22.md` | 15 项：`fe55b73` |

**扩展命令族（已审）**

| 族 | 命令数 | 审核报告 | 修复状态 |
|---|---|---|---|
| JSON（RedisJSON 2.8.9） | 12 | `docs/audits/json-code-audit-2026-12-22.md` | 204 场景/446 命令双协议 0 非声明差异 |
| TimeSeries（RedisTimeSeries 1.12.6） | 16 | `docs/audits/timeseries-code-audit-2026-12-22.md` | 174 场景/454 命令双协议 0 非声明差异 |

**其他边界（不审/不做）**

| 优先级 | 族 | 范围 | 决策 |
|---|---|---|---|
| 不做 | Lua/EVAL/FUNCTION、PFDEBUG/PFSELFTEST | — | 已列入下方「架构边界（已决策：不做）」；Vector Set 移为按需求候选 |

> 审核方法沿用：全量静态阅读 + 差分探针（核心族以 Redis 8.2.1 为基线，扩展族以对应 Redis Stack 模块版本为基线）
> → 报告落 `docs/audits/<type>-code-audit-YYYY-MM-DD.md` → 按 P0/P1/P2 修复 → 回归守卫
> `Test<Type>Audit_*`（store + server）→ 本地全门禁 → 远程 `-race` 五包 + `--full` → 提交。
>
### 可选技术债（暂缓项）

- **TD-1～TD-5 已全部收口**：Restore TTL、Fuzz 判据、ClusterBus 重连、ClusterSoak/MOVED 与视觉列宽，
  修复提交、pre/post 证据及验证结果见下方「已收口」索引。
- **TD-6（PGO）暂缓**：取得生产代表性 profile 后，在同一机器、同一二进制参数下比较 CPU、p50/p99、
  内存与核心 benchmark；收益不稳定或样本不具代表性就不引入 `default.pgo`，继续记录于 `.modernize`。
- **TD-7（ClusterSoak 挂起/读后写 flake）——已修复（2026-12-23）**：根因是 `handleAddSlots`
  逐槽调 `AssignSlot`，**每槽一次 `SaveConfig`（全量 json.Marshal 16384 槽 epoch + 全部 slot owner）**，
  `CLUSTER ADDSLOTS` 大批量下退化为 **O(N²)**：soak setup 分配 16384 槽 ≈ 2.7 亿元素序列化，race 下
  >70s 致 `TestClusterSoak` 超时挂起（复现：45s/4writer 与 30s/3writer 均 100% 超时，阻塞栈
  `handleAddSlots→AssignSlot→SaveConfig→json.Marshal`）；慢 SaveConfig 亦拓宽 chaos 重分配窗口引发
  `GET after SET → redis:nil`。**修复**：新增 `Cluster.AssignSlots`（一次锁内批量分配 + 单次 SaveConfig），
  `handleAddSlots` 改用之（O(N²)→O(N)）；soak chaos 前后向重分配由逐槽 `SETSLOT NODE` 改批量 `ADDSLOTS`
  （等价自分配）。**判别**：`TestClusterAddSlotsBatchSingleEpoch`（批量 ADDSLOTS 只提升一次 epoch）
  pre-fix 红（1000 槽 delta=1000、耗时 8.31s）→ post-fix 绿（delta=1、0.06s）；`TestClusterAssignSlotsClearsMigration`
  验证批量分配清迁移态。**验证**：post-fix soak 8 轮全绿（3×30s/3writer + 3×90s/10writer + 2×60s/10writer，
  含 heavy 负载），无挂起无 GET-nil；cluster 全量单测 + 集成迁移测试绿。

### 后续功能候选（已完成主线索引；剩余任务见 remaining-roadmap）

> 主线 C1/C1b、C2.1、C2 P1/P2、C3、R2 已完成；本节保留关键设计索引，最新任务与
> 暂缓项以 `docs/plans/remaining-roadmap.md` 为准。

- **完整 ACL（已实现，按需补全矩阵）**：设计见 [acl-design.md](acl-design.md)。
  已实现可验证部分：`internal/acl` 用户/规则/selectors/SHA-256/ACL LOG/aclfile、`AUTH/HELLO/RESET`、
  统一请求鉴权（key 读写/channel/事务/受限 PubSub/PSYNC）、ACL 管理命令、`[acl] users/file`、
  `CONFIG REWRITE` inline ACL 回写、`MONITOR/SLOWLOG` 脱敏、`CLIENT user=`/`KILL USER`、
  启动配置与运行时 `CONFIG SET/GET` 的 `masteruser/masterauth`（握手 AUTH 即时生效）、
  channel 规则变更逐订阅复核（Redis 8.2.1 实测：任一订阅失权即断开整连接）、
  规则/aclfile/glob fuzz 目标与 ACL 门禁基准（`BenchmarkACLGate_*`）。
  **发布前硬化（2026-12-23，第一波）**：资源上限（`internal/acl/limits.go`：用户≤1024/用户名≤256B/
  单次规则≤16384/selector≤256/key与channel模式各≤4096/单模式≤512B/口令≤64/命令展示条目≤8192/
  aclfile≤10MiB，超限明确报错，跨调用累计受限，判别测试 pre-limit 全红）；ACL 全子命令进
  RESP Shape Contract Suite（GETUSER RESP2/3、LOG、SETUSER/DELUSER/USERS/GENPASS/DRYRUN、错误形态）；
  并发 race 测试（`TestACLConcurrentMutationAndAccess`：SETUSER/DELUSER/AUTH/读写/订阅/SAVE/LOAD 混合）；
  序列化往返 fuzz（`FuzzUserLineRoundTrip`/`FuzzConfigRewriteACLRoundTrip`）——修复两个真实缺陷：
  非法 UTF-8 二进制模式被 rune 迭代展开（`splitACLLine`/`aclQuoteIfNeeded` 改字节级）、selector 内
  引号被顶层 tokenize 剥离（parenDepth>0 保留引号/转义）；含空格/引号/反斜杠/二进制模式现可无损往返。
  **第三波已实现（2026-12-23）**：
  - **全量运行态 `CONFIG REWRITE`**：effective-config 快照 + TOML 字段映射——`slowlog-log-slower-than`/
    `slowlog-max-len`/`maxmemory`/`maxmemory-policy`/`save`/`appendonly` 回写 `[server]`，
    `masteruser`/`masterauth` 与运行态 `REPLICAOF` 回写 `[replication]`；启动加载并应用（重启恢复）；
    保留注释/其它配置；`backlog-size` 为退役 no-op 无 TOML 字段不回写（已声明）。守卫
    `TestConfigRewritePersistsRuntimeConfig`（回写+重启恢复）/`TestConfigRewriteRuntimeReplicaOf`。
  - **ACL 元数据完整差分审计**：报告 `docs/audits/acl-metadata-differential-2026-12-23.md`。
    修复 `COMMAND GETKEYS` 脱节遗留 cmdInfo 的缺陷（改用 ACL 唯一命令目录 keyRequirements，
    修复 ZINTERSTORE/ZUNIONSTORE 源键、GEORADIUS STORE/STOREDIST、SORT STORE、XREAD/XREADGROUP
    STREAMS、LMPOP/ZMPOP、OBJECT/MEMORY 子命令 key）；85 命令语料匹配 65→77、真实差异 11→0。
    SORT BY/GET 派生键不 ACL 检查与 Redis 一致（声明）；JSON/TS 内置与 ACL CAT json/timeseries
    为声明差异。守卫 `TestHandleCommandGetKeysACLCatalog`。
  - **复制 ACL 全矩阵**：`cmd/integration/acl_replication_test.go` 7 场景——default nopass 向后兼容/
    专用 replica 用户（+ping+replconf+psync+sync）/错误口令/off 用户/缺 +psync 权限/运行时
    CONFIG SET masteruser+masterauth 后 REPLICAOF/口令轮换重连，118 `-race` 全绿。
  **暂缓项**：
  - ~~`sanitize-payload` 真实清理语义~~：**已实现（B4，2026-12-24，`docs/audits/sanitize-payload-restore-integrity-2026-12-24.md`）**——
    纠正原理解偏差：`sanitize-payload` 与 Lua/module 无关，是 `RESTORE` payload 深度完整性校验。
  - M4 收口项：**v8.63.0 已发版并部署 118/2.16（2026-12-23，commit `96dfa40`）**；第三波（复制 ACL
    全矩阵/全量 CONFIG REWRITE/元数据差分）已完成。多用户全场景矩阵 B3 已于 2026-12-24 完成
    （`docs/audits/acl-multiuser-matrix-2026-12-24.md`）。
- **Vector Set（P2，阶段 1 已完成 2026-12-24）**：方案 `docs/plans/vector-set-prototype.md`，报告
  `docs/audits/vector-set-prototype-2026-12-24.md`。12 命令端到端 + O(N) 精确余弦检索 + 量化
  （Q8/BIN/NOQUANT）+ 属性/FILTER + DUMP/RESTORE + 复制。**阶段 2（HNSW 生产级索引）为后续独立立项**，
  当前 O(N) 原型不宣称生产级向量检索。
- **Lua / FUNCTION（全三阶段已完成 2026-12-24）**：方案 `docs/plans/lua-eval-function-design.md`，报告
  `docs/audits/lua-eval-function-2026-12-24.md`。gopher-lua 纯 Go 沙箱；阶段 1（EVAL/EVALSHA/RO + SCRIPT +
  redis.call + 原子执行 + effects replication + 类型转换）、阶段 2（SCRIPT KILL + 超时 BUSY）、
  阶段 3（FUNCTION LOAD/LIST/DELETE/FLUSH + FCALL/FCALL_RO）+ redis.* API 补全（log/sha1hex/
  error_reply/status_reply + LOG_*）。

> 后续技术债仍按“先判别证据、再最小修复、最后压力验证”推进。所有 Go 测试在 118 执行，
> 全量门禁为 `go test -race -timeout 3600s -p=1 ./internal/... ./cmd/integration/...`；
> 静态门禁为 gofmt、`go fix -diff ./...`、vet、生产/测试双 lint、govulncheck。

## 方法论（守卫写作——lost 调查产出——保留）

**通用判据教训**：凡"零丢失/零多余/全绿"的守卫，先问一句——**它的判据维度覆不覆盖目标缺陷
的表现形式**。幂等写入的键集比对查不出重复应用，一如严格相等断言查不出顺序错乱。守卫写完后到
**pre-fix commit 上跑一次确认会红**（`git worktree` 代价很低）是唯一可靠的自检。

**测量纪律**：`go test … | grep … | tail` 的退出码来自管道**最后一个命令**，红套件会伪装成
exit 0。判绿必须看 `go test` 自身的退出码（`set -o pipefail`，或先重定向到文件再取 `$?`）。
与判据教训同一类：**测量通道的可信度要先于测量结论。**

<a id="arch-boundaries"></a>

## 架构边界（已决策：不做）

| 边界 | 原因 |
|------|------|
| commit-seq ↔ repl-offset 映射（Issue #3 草案） | 已由 `processRequest` 读锁跨越 commit→Append 实现线性绑定，无需映射表；详见 `docs/failures/snapshot-inconsistency.md` §4 |
| ~~EVAL / SCRIPT (Lua)~~ | **已于 2026-12-24 实现（全三阶段，见 B6 索引）**；仅阶段 4 硬化按需（remaining-roadmap R3） |
| ~~FUNCTION / FCALL / FCALL_RO~~ | **已随 Lua 实现**（见 B6 索引）；无新需求不再扩展 |
| AOF / `appendonly yes` | 明确不做；`CONFIG SET appendonly yes` 拒绝（C3）；`BGREWRITEAOF` 保留 Redis no-AOF 响应形态 |
| allkeys/volatile-LFU | 目前明确拒绝（remaining-roadmap R4a，按需） |
| PFDEBUG / PFSELFTEST | HyperLogLog 内部调试命令（Redis 标记内部），不做 |
| Lock Sharding / Lock-Free | 复杂度指数级，有明确瓶颈时再碰 |
| ~~ACL (partial) / FUNCTION~~ | 已实现（ACL 全量核心与多用户矩阵、FUNCTION）；单隐式 default 模型作为历史边界记录 |
| 1TB+ 规模化验证 | 无硬件条件（仅有 256GB HDD 测试环境） |

<a id="closed-index"></a>

## 已收口（索引——细节见指向文档 + git log）

| 收口项 | 时间 | 权威记录 |
|--------|------|----------|
| §1 FULLRESYNC 线性边界（Issue #3 客户端写路径） | 2026-08-30 | `docs/failures/snapshot-inconsistency.md` §4 + 4 守卫 |
| §1b 复制 offset 落命令中间 | 2026-08-30 | `docs/failures/repl-offset-boundary-drift.md`（offset 即 backlog 水位唯一真相） |
| §1c dw 回归偶发亏空（原问题） | 2026-08-31 | 停滞检测 GETACK 自愈 + 武装重置 + 排水冻结检测 |
| §1c 快速修复面（阈值调参 / B1 双重确认 / A1b 从侧读闸） | 2026-09-03 | `1c-complete-fix-design.md` §10——**全部否决或回退**：阈值 10s→30s→40s 定性失败（间隙随阈值无上界）、B1 A/B 4/15 未达标、A1b 亚并发读即触发（并发闸结构上无法过自身门槛） |
| §1c-残留 **B2 排水进度判据（apply_idle 补充触发）** | 2026-09-05 | `1c-complete-fix-design.md` §7——§7 门槛四项全满足（A/B A 组 15/15 + B 组 15/15 + 纯对照 15/15 + `--full` 停滞+降级 0 事件）+ 守卫 3 个 + 复制守卫复跑 + 三套件 462/462 |
| A4 S0 引擎研究 / S1-A1 key 锁层 / S1-A2 切 managed 引擎 | 2026-09-03 | `a4-engine-seq-replication.md` §8 / §10 附3 / §10 附5 |
| A4 S2 复制切换（D 定案 → 全写面覆盖 → feed 协议 ①-⑤ → 零对齐 → 重连 ts 域治本） | 2026-09-04 | `a4-engine-seq-replication.md` §10 附6 / 附7 / **附9（实施结果链）** |
| backlog 退役前置（增量 seek / WAL 双轨 / 换算表 / RDB 线性化点前置验证） | 2026-09-04~05 | `a4-engine-seq-replication.md` §10 附8 |
| GETACK 回复参数量测试（`handler_coverage5_test.go:649` 3 参→4 参） | 2026-09-04 | 断言改 4 参 + 校验第 4 参 == currentTS——远程 server 全包绿 43.3s；注：`handler_depth_test.go:1304` 走 3 参路径，断言 3 参正确，不在范围 |
| v8.52.0 发版基线（`--full` 无 -short 全量） | 2026-09-05 | a4 §10 附9——soak 类属 tier-C nightly，不阻塞 PR gate |
| §6 FULLRESYNC 线性化点 ts 移入写锁 + **区分守卫** | 2026-09-05 | 5a3fb51 落点修正；守卫 `fullresync_ts_double_apply_test.go`——post-fix 绿（ctr=5==K）/ pre-fix e5dc482 worktree 红（ctr=10==2K 双应用）——`HandlePSyncAfterTSRead` 钩子（psync.go，生产 nil） |
| **A4 阶段 1（offset 水位改 ts 源）** | 2026-09-05 | a4 §10 附9（实施结果链）+ TODO §1——7c273e4 主体 + 2003494 语义守卫/WAIT 缺口修复 + 82aa601 同步判据 + 7b0253c 半升级窗口 + 9aa1c94 全量回归 + c9722ec 最终门禁——剩余（阶段 2 gate 1）已收口（见下一行 A4 阶段 2） |
| **§6 并发 FeedSlave 重发（feedMu 游标锁）** | 2026-09-05 | a4 §10 附8.1 选项 1——e304a07 实施——post-fix `-count=5` 全绿（dup=0）/ pre-fix 10509ab worktree 红（2/2 轮 dup 4/4 键）——恒绿守卫 `concurrent_feed_slave_test.go`。**遗留 lost=1 偶发（dup 已修复，此项为被 dup 掩盖后暴露的既有缺陷）**：候选根因修正（2026-09-08 二轮只读审计）：原归属「从侧 apply 瞬时错误 skip → ts 空洞」**对本守卫 inert**——`isTransientReplicationError`（reconnect.go:707）**仅对 "key not found"** 返回 true，而 INCR 缺失键 store 语义 = 自动创建为 0（string.go:322-324 `return 0, nil`）不报 key-not-found → skip 路径几乎不触发；FULLRESYNC 重连窗口（replication_handler.go:74-79）文档化的结构风险是**双应用（dup）**非 lost，且 live-push/catch-up 的 dup 已 feedMu 覆盖。kvrocks 对照 = RocksDB WAL sequence number 做 apply 游标（引擎原生单调 + apply/推进原子 + checkpoint 对齐），BoltDB `lastAppliedTS` 为应用层 atomic、与 store 写入解耦。**2026-09-08 测量**：3/3 `-count=1` 串行 lost=0（偶发非必现，cycle "not converged" 均为写者活跃期 slaveTS 滞后 1-2 帧假性、最终 converge）——定性 = **未归因的罕见竞态**。**高成本复现轮（2026-09-08）**：`-count=16`（4批×4，远程 -race）串行零复现（全 lost=0/dup=0）——本项无已知可靠触发条件（区别于 memory 记录的 flake 家族"仅 --full -p=2 触发"——那是另一组测试的并发时序扰动）→ 2026-09-11 起不再跟踪（19 次串行零复现、无定向手段；守卫保留） |
| **C4 发散悖论（feed 模式结构性消失）** | 2026-09-05 | TODO §5——e1fd352——重连判定全程 ts 域（PSYNC-ts 整数比较 + 降级 FULLRESYNC + resumeTS+1）——字节边界不参与——仅字节路径残留（gate 1 退役后彻底消除）——层 D 降级可选验证 |
| §3 split-brain 家族 flake | 2026-09-01 | 负载敏感时序扰动（gossip HelloInterval 500ms），非共识缺陷；三重测移除 `t.Parallel()`；家族维持 documented-unreliable |
| **v8.58.0 发版（56 提交——lost 定论修复 + 等价扫面 32 例 6 确定性缺陷 + apply 审计 11 组 + backup managed 兼容）** | 2026-09-06 | `CHANGELOG.md` v8.58.0——checkFeedTSGap 修复（141 轮 0 lost）——internal 全 10 包无 -short 全绿 + 复制守卫三件套 + lint 0 issues |
| **§4 SSD 写入基线根因定论关闭** | 2026-09-07 | c49967a——NVMe（Samsung 960 PRO）零塌陷 130 keys/s vs HDD（sda1）单调崩塌 17→9 keys/s A/B 决定性对照——根因 = 数据落 HDD 分区的磁盘物理极限，非存储引擎 bug |
| **§5 RDB 生成/载入侧 fail-fast + 判别守卫** | 2026-09-07 | `CHANGELOG.md` v8.58.1——b26523e（~50 处 continue→return err）+ 00e41a6（expire-time 补漏）+ 39f048d（判别守卫 pre-fix RED/post-fix GREEN）——remote -race + e2e roundtrip + code_review single-depth clean |
| **A4 阶段 2（删 backlog 内存环——gate 严格）** | 2026-09-08 | `CHANGELOG.md` v8.60.0——476d6d9（删环收口：ring/WAL/换算表/字节分支全删 + FLUSHDB 传播帧修复——ClearAllData 无 logValue 不产生 REPLLOG 帧 → 从侧收不到清库——TestReplicationCompleteness_Key FLUSHDB poll 回归修复）+ f48c449（ts 域测试适配：catchup 重写/replLogCount helper/整删结构死码）——远程 -race 全绿 + regressions 守卫四件套 + lint 0 issues |
| **§3 dw A/B ≤1/15 正式验收** | 2026-09-08 | `TestRegressionDuplicateWindowMeasurement -count=15`（5 批 × 3）全 PASS——gap=0 零亏空达标；协议见 `1c-complete-fix-design.md` §7 |
| **§8 EXPIRE/PEXPIRE 相对 TTL 规范化** | 2026-09-11 | `CHANGELOG.md` v8.60.0 + df7d5d6——`Expire`/`PExpire` 改 `retryUpdateLazy` 记绝对 `PEXPIREAT` 帧（未命中记 NOOP 占 ts）；守卫 `TestRegressionCanonicalExpireAbsolutePoint` |
| **§9 并发 drain 扫描瞬时空洞（done-前缀读）** | 2026-09-11 | `CHANGELOG.md` v8.60.0 + f9c8834——`FeedEntriesFrom` 先读 `tsSource.done` 连续完成水位再扫 `[since, done]`；守卫 `TestDrainDoneBoundedNoGap` 10/10 绿 |
| **v8.61.0 发版（迁移写围栏 gossip 修复 + zset/geo 兼容 + 错误前缀/重连退避 + 热路径优化 + CI 收敛）** | 2026-12-15 | `CHANGELOG.md` v8.61.0——`481fbec`（bus.go gossip 清迁移状态前校验 epoch 仲裁后 owner；`TestClusterMigrateSlotUnderLoad` 回归）+ `dff4def`（cluster 测试节点 stop 停 Gossip/Bus 防串扰）+ `93de08e` tag v8.61.0——1.251 全量 `-race -timeout 3600s` 34:47 全绿（internal 全包 + cmd/integration 2012s + regressions 1241s）+ lint 0 issues——GHA CI/CD + Docker 绿，release 资产 7 个 |
| **v8.61.0 部署 118/2.16 + code style 第 2+3 轮 + modernize 第 2 轮 + govulncheck 安全修复** | 2026-12-15 | `4f84e6f`（Go 1.27.5、otel 1.48.0、无可达漏洞）部署 118/2.16；`ce540f3` + `5929fd0` + `477a423`（style 收口：非测试长函数 0、longline 0/0、4+ 实参单行、测试重排）；`02f4519`（modernize：Go 1.27.5、测试现代化、CI `go fix -diff` 门禁）——远程 `--full` 全绿 + CI/CD success |
| **测试套件加固 P0/P1/P2（隔离/真实 bus 地址/单测/子测试/泄漏 guard/测试 lint/环境隔离/Poll+synctest）** | 2026-12-15 | cmd/boltDB fixture 化（去全局 + client→Shutdown→CloseWithTimeout）；integration 唯一临时目录 + TestConnection 迁 StartIsolatedServer；ClusterBus 回退端口经 `Node.BusAddr`/gossip `bus_addr` 广播真实地址；config/main 单测；表格命名子测试；goroutineLeakGuard；`.golangci-test.yml`（thelper，338 处 t.Helper 补齐）接入 release-check/GHA；bench `b.TempDir` + `testutil.Poll`/synctest；BOLTDB_PASSWORD/git/sentinel 隔离——本地全门禁绿 + 远程 `--full` 全绿（cmd/integration 1176s/regressions 1015s）+ govulncheck 0 漏洞 |
| **string 审核修复（20 项全修）+ 回归守卫** | 2026-12-20 | `docs/audits/string-code-audit-2026-12-20.md` 修复状态表——P0：压缩魔数逃逸（`0x00` 前缀，ST-01）/string 写路径事务内判活+WRONGTYPE（ST-02/05）/`SET` 选项/条件/GET 语义（`ParseSetOptionsArgs`+`SetWithOptions`，ST-03）/原地修改保留 TTL（ST-04）；P1：`MGET` 逐键存在位（ST-06）/`BITFIELD` 重写 MSB 位序+只读不扩写+整数数组+OVERFLOW FAIL nil（ST-07）/`BITPOS`+`BITCOUNT` 边界（ST-08）/`SETBIT`/`GETBIT`/`BITOP` 校验与全空删 dest（ST-09）/`LCS` 缺失键+`IDX` 全部形态（ST-10）/`INCR*` string2ll 严格解析+溢出文案+`INCRBYFLOAT` big.Float 精度（ST-11）/`SETRANGE` 空值/负偏移/上限（ST-12）/`GETDEL`/`GETEX` 原子+EXAT/PXAT+`RESTORE ttl=0`（ST-13）/严格 arity（ST-14）；P2：读命令错误上抛（ST-15）/`MSET` 等存储层清扫压缩（ST-16）/nan 文案（ST-17）/SET 传播 PXAT 绝对点+DUMP 字符串明文（ST-18）/LCS 超限显式错误+快照（ST-19）/compatibility 声明（ST-20）；差分 182 探针仅剩已声明偏差；回归 `TestStringAudit_*`（store 15 + server 11） |
| **Pub/Sub 审核修复（11 项）+ 回归守卫** | 2026-12-21 | `docs/audits/pubsub-code-audit-2026-12-21.md`——订阅计数改双计数器（普通=频道+模式、分片独立）逐参数确认帧含 missing（P-01/02）；无参退订空订阅回 nil bulk（P-03）；RESET 清订阅不断连（P-04）；arity 小写+PUBLISH/SPUBLISH 精确 2 参（P-05）；PUBSUB NUMSUB 整数/SHARDNUMSUB/空 NUMSUB 空数组/各子命令 arity 文案（P-06）；CHANNELS 空 pattern 不匹配（P-07）；RESP2 受限清单+原文案+未知命令路由（P-08）；退订到 0 退出受限模式、subscriber 保留单 reader（P-09）；普通 PING 形态+arity（P-10）；CLIENT LIST flags/计数按活跃订阅（P-11）；RESP3 不受限走完整分发+push；差分 RESP3 0 差异、RESP2 剩 1 声明偏差（多模式投递顺序）；回归 store 4 + server 8 |
| **HLL 审核修复（18 项）+ 回归守卫** | 2026-12-21 | `docs/audits/hll-code-audit-2026-12-21.md`——**全量重写 HLL 为 Redis 兼容实现**（HLL 即 string，HYLL 密集 blob）：修复 PFMERGE 的 index-out-of-range panic（H-01）、独立类型改字符串存储（H-02）、补齐全部 WRONGTYPE/INVALIDOBJ 校验（H-03）；MurmurHash64A + Otmar Ertl MLE（hll-t），PFCOUNT 与 Redis 8.2.1 逐值一致 n=1..100000（H-04）；arity 小写、PFADD 空元素建键回 1、PFMERGE 单参数/缺源建 dest/保留 dest TTL/普通字符串 dest 报错/自合并（H-05~12）；旧 type-9 RDB 载荷转密集字符串（H-13）；INVALIDOBJ 加入错误前缀白名单（H-15）；已声明偏差：恒密集编码（GET/STRLEN 长度差）、PFINFO 扩展、稀疏读不支持；回归 `TestHLLAudit_*`（store 7 + server 4 + helper 3） |
| **事务/队列审核修复（18 项全修）+ 回归守卫** | 2026-12-21 | `docs/audits/tx-code-audit-2026-12-21.md`——EXEC 废弃手写 mini-dispatcher（原仅支持约 40 命令，XADD/ZRANGE/GETDEL/SORT/COPY/FLUSHDB/SELECT/SUBSCRIBE 等全部报 `not supported in transaction`），改为逐命令经正常 `dispatchCommand*` 全量路径执行（T-01）；入队期 arity/未知命令校验 + EXECABORT 整体丢弃（T-02/09）；EXEC（成功/abort）与 DISCARD 清空 WATCH/dirty 修复乐观锁永久失效（T-03）；WATCH 在 MULTI 内一律禁止（T-04）；UNWATCH/PING/SELECT 改为入队（T-05/06）；MULTI/EXEC/DISCARD/WATCH/UNWATCH arity 小写（T-07/08）；阻塞命令（BLPOP/BRPOP/BZPOP*/BLMPOP/XREAD BLOCK/XREADGROUP BLOCK）在 EXEC 内非阻塞（blockCtx 取消 ctx，同事务前置写入可见）（T-12）；DEL/UNLINK 仅真删标脏（T-14）；EXEC 逐命令 propagateCommandResult 与单命令路径共用规范化（T-15/16）；跨族顺带修复 XREAD/XREADGROUP 无数据回 nil 数组（原误空数组，T-18）；已声明偏差：MULTI 内容器命令未知子命令不入队期校验（无统一子命令注册表，T-17）；Redis 8.2.1 差分 51 用例（RESP2+RESP3）34→3（剩 OBJECT ENCODING/SCAN 序/DUMP 格式既有偏差 + 1 项声明偏差）；回归 `TestTxAudit_*`（server 11 项） |
| **通用键命令审核修复（33 项全修）+ 回归守卫** | 2026-12-21 | `docs/audits/key-code-audit-2026-12-21.md`——EXPIRE 族四命令统一 NX/XX/GT/LT + 溢出校验（K-01~03）；RENAME 同键/过期源/过期目标语义 + RENAMENX 单帧传播（K-04/05/22）；COPY 同键拒绝 + DB 0..15 校验（K-06）；SORT 系统性重写（zset 按成员值非 score、LIMIT 排序后应用、dontsort、BY+ALPHA 字符串权重、平手字典序+DESC 整体反转、GET #/hash->field/nil/交错、STORE 空结果删目标）（K-07~10）；RESTORE 完整参数体系 + CRC64 校验 + ABSTTL 过去即过期（K-11）；arity 小写/精确参数数 25 命令（K-12/13）；OBJECT 子命令 arity/未知子命令/FREQ/HELP（K-14~17）；SWAPDB 校验（K-18）；RESP3 SORT GET 缺失 Null（K-19）；Redis 8.2.1 差分 253 用例（RESP2+RESP3）仅剩 6 项 OBJECT ENCODING 已声明偏差；回归 `TestKeyAudit_*`（store 3 + server 9） |
| **stream 审核修复（55 项全修）+ 回归守卫** | 2026-12-21 | `docs/audits/stream-code-audit-2026-12-21.md` 修复状态表——P0 存储/核心语义：数据键 16 字节大端二进制（ST-02a 字典序==数值序）/字段有序对数组保留重复（ST-09）/XREADGROUP 具体 ID 的 PEL 读实现（ST-26）/XREAD·XREADGROUP 的 STREAMS 两块语法（ST-17，交错对解析致多流必挂）/XADD MINID 修剪语义+MAXLEN 0+ID 严格校验（ST-01/05/06）/XTRIM MINID off-by-one（ST-52）/XAUTOCLAIM 三元素回复+有序扫描+游标+deleted 清单（ST-43~47）；P1/P2：XGROUP 全套（BUSYGROUP/nokey/NOGROUP 变体/`$` 解析/DESTROY 三态）、XRANGE exclusive+部分终点补全、XREVRANGE COUNT 取高端、XPENDING 数值序+数值比较+NOGROUP、XCLAIM WRONGTYPE 优先/FORCE 只认流内条目、XINFO 全字段（entries-added 累计/entries-read/lag/pending/inactive）、小写 arity 文案全套、XACK 部分 ID 规范化、RESP3 Null 形态、时钟回退单调、meta 64 字节（MaxDelSeq/EntriesAdded 持久化）、重放/RDB/COPY/DUMP 保序同步；Redis 8.2.1 差分 159 用例（RESP2+RESP3）仅剩 `~` 近似修剪 2 项已声明偏差；回归 `TestStreamAudit_*`（store 14 + server 9） |
| **geo 审核修复（17 项全修）+ 回归守卫** | 2026-12-21 | `docs/audits/geo-code-audit-2026-12-21.md` 修复状态表——P0：搜索 ASC/DESC 按距离排序（`finalizeGeoResults`，GEO-01）/COUNT 无 ANY 取最近 N（GEO-02）/STORE 空结果删 dest（GEO-03）/STORE 覆盖语义含 dst==src + `markZSetDirty`（GEO-04）/异类型 dest 无条件覆盖（GEO-05）；P1：`GEODIST` 缺失回 nil 三态 API（GEO-06）/`GEOPOS` 缺失 RESP2 空数组（GEO-07）/RESP3 坐标 Double（GEO-08）/`GEOADD` 尾随参数（GEO-09）/NX+XX 文案（GEO-10）/坐标文案 `%.6f`+not a float（GEO-11）/小写 arity+阈值（GEO-12）/未知选项纯 syntax error（GEO-13）/COUNT 文案（GEO-14）/BYBOX 负值专用文案（GEO-15）/FROMMEMBER 文案（GEO-16）；P2：GEOSEARCHSTORE WITH* 专用文案（GEO-17）；重放路径透传 ASC/DESC/ANY；Redis 8.2.1 差分 74 用例（RESP2+RESP3）仅剩 STOREDIST long-double 精度已声明偏差；回归 `TestGeoAudit_*`（store 6 + server 5） |
| **set 审核修复（27 项全修）+ 回归守卫** | 2026-12-21 | `docs/audits/set-code-audit-2026-12-21.md` 修复状态表——P0：长度定界键空间 `SET\|<len>\|<key>\|m\|<member>`/`\|c`（嵌套键碰撞/DEL/RENAME 误删，SET-01）/全命令判活+类型检查（死键幽灵读+异类型 WRONGTYPE，SET-02/03）/弹空即删键（SET-04）/`SMOVE` 同键短路（SET-05）/`SRANDMEMBER` 无参 panic（SET-06）/STORE 覆盖异类型清扫+zset rank cache（SET-07）/空结果删 dest（SET-08）/清 dest TTL（SET-09）/正 count 不重复+负 count 上限（SET-10）；P1：SPOP/SRANDMEMBER/SINTERCARD/SSCAN 参数校验文案（SET-11/12/14/15/16/17）/`SMOVE` 目标死键清扫（SET-13）/`SCAN TYPE` 过滤跨族（SET-18）/RESP3 Set 形态（SET-19）/读命令错误上抛（SET-20）/`BUSYKEY` 文案（SET-21）/`RESTORE` set 单事务（SET-22）/孤儿清理键空间（SET-23）/`RANDOMKEY` 判活（SET-24）/DUMP 事务内读（SET-25）；P2：空串成员三态 API `SPop`/`SRandMember`（SET-26）/错误注入器补齐（SET-27）；Redis 8.2.1 差分 204 用例（RESP2+RESP3）仅剩已声明偏差；回归 `TestSetAudit_*`（store 9 + server 5） |
| **hash 审核修复（25 项全修，含字段级 TTL 家族落地）** | 2026-12-20 | `docs/audits/hash-code-audit-2026-12-20.md` 修复状态表——P0：写路径判活清扫（HA-01 幽灵复活）/HSetNX+HMSet 类型检查/RDB+DUMP 死键过滤/长度定界键空间 `HASH\|<len>\|<key>\|f\|<field>`（HA-05 嵌套隔离+冒号字段+`__count__` HA-25，不做历史迁移）/解压统一（HA-06 含 HIncrBy 新路径与 HSCAN 值）；P1：HSetMulti 原子+新增数返回/HDEL 归零删键/HSCAN bookmark Seek 全等（连带通用 SCAN）/HINCRBYFLOAT 以 `big.Float(prec=64)` 复刻 x87 long double（0.1+0.2=0.3、1e308+1e308 长定点串逐位对齐）；P2：HRANDFIELD count 语义/HINCRBY 溢出+inf/nan 文案/HSET 奇参 arity/错误上抛/HRANDMEMBER 移除/HSCAN invalid cursor+NOVALUES/cleanupOrphanedHashData 删除；**HA-15 字段级 TTL 家族新增**（HEXPIRE/HPEXPIRE/HEXPIREAT/HPEXPIREAT/HTTL/HPTTL/HEXPIRETIME/HPEXPIRETIME/HPERSIST/HGETDEL/HSETEX/HGETEX，秒级粒度，badger TTL 挂字段键，Exists/Type 按存活字段判活+惰性清空键，重放 HEXPIREAT/HPERSIST/HGETDEL/HSETEX）；附带修 `readRDBLength` 14 位长度误判（RESTORE 64..16383 字节回环）；Redis 8.2.1 差分 81+50 用例全对齐；回归 `TestHashAudit_*`（store 17 + server 13） |
| **list 审核修复（22 项全修）+ 回归守卫** | 2026-12-20 | `docs/audits/list-code-audit-2026-12-20.md` 修复状态表——P0：环形不变量（LS-01/02，`listUpdateMeta` 统一 `linkNodes(end,start)`）/三态弹出索引 API（LS-03，空串元素不再丢）/阻塞唤醒重弹（LS-04，BLPOP/BRPOP/BLMPOP COUNT）/RDB 不再猜解压（LS-05）/长度定界键空间 `LIST\|<len(key)>\|<key>\|...`（LS-06，启动回收旧前缀、不做历史迁移）/弹空即删键（LS-07a）/写路径判活清扫 `listWriteCheckInTxn` + Scan/Keys/DBSize `keyScanAliveInTxn`（LS-07b，连带修 hash/SET 过期拒写与 string/zset 过期泄漏）/事务内类型检查（LS-08/22）；P1：LPOP/RPOP count（LS-09）/LPOS 全语义（LS-10，负 RANK 按匹配计数、MAXLEN 扫描方向、COUNT 整数数组）/LMPOP+BLMPOP 文案与尾随校验（LS-12）/DUMP 单趟 O(n)（LS-13）/SET 无条件覆盖（LS-14）；P2：LSET 文案（LS-15）/读命令错误上抛（LS-16）/空串空 bulk（LS-17）/通道方向（LS-18）/空弹出 NOOP（LS-19）/RPush 注入 + 删死代码非阻塞 BLPOP/BRPOP/BRPOPLPUSH（LS-20）；附带修 `lockListKeysOrdered` 分片锁死锁、SET 覆盖清扫旧容器+zset rank cache；Redis 8.2.1 差分 97 用例全对齐 + SAVE/重启验证；回归 `TestListAudit_*`（store 15 + server 9） |
| **sorted set 审核（27 项，24 修复）+ 回归守卫** | 2026-12-19 | `docs/audits/zset-code-audit-2026-12-19.md`——`96c3e5c`（P0×6：zSetDelInTxn 前缀/ZINCRBY 类型/写保留 TTL/过期不可见+不复活/ZADD 重复成员与幽灵键/RDB-DUMP 精度；P1×16：ZRANGESTORE 原子化、LIMIT 语义、-0、ZMSCORE 形状、ZPOP 参数/RESP3、ZMPOP 形状、ZRANK WITHSCORE、ZSCAN 游标/分页、FormatRedisDouble、ZINCRBY 唤醒、NaN 聚合、lex 校验、错误文案；新增 store/server/proto/rdb 回归；保留 ZS-23/26/27 记入上方观察项）；远程 `-race` store/server/proto/replication/cmd/boltDB 全绿（remote-rc=0）；lint/govulncheck 0 issues |
| **MIGRATE 正确性与兼容收口** | 2026-12-22 | `bc7535a`——key 锁内 DUMP/PTTL→RESTORE→DEL；TTL/NOKEY/KEYS/COPY/REPLACE/AUTH/AUTH2/SELECT；实际 DEL 复用 REPLLOG 即时排水；修正 AUTH 两参数与 arity 越界、补 HLL TTL 主键。pre-fix TTL/NOKEY/AUTH/原子性/复制五项全红；post-fix 定向 2.696s、Cluster 6.534s、store/server 全绿；118 全量 `-race -p=1` 全绿（integration 1602.454s、regressions 1050.010s） |
| **TD-1 Restore TTL 边界断言** | 2026-12-22 | `ab2e2ea`——按 RESTORE/PTTL 实际时间窗口计算合法值，增加 `ceilDiv1000` 边界表；118 `-race -count=20` server/store 全绿 |
| **TD-2 Fuzz goroutine-leak 判据** | 2026-12-22 | `4e7fcdb`——按本轮连接地址等待 CLIENT LIST 注销，按实际 1s 阻塞队列推导上界，连续稳定采样+失败栈+真实滞留判别；118 `-race -count=10` 全绿 |
| **TD-3 ClusterBus 首连失败恢复** | 2026-12-22 | `3c8af03`——异步有界退避重连、peer/地址去重、Disconnect/Stop 取消并等待、DialContext 覆盖 TLS/非 TLS；延迟监听 pre-fix 红/post-fix 绿，118 重连与 `TestClusterFailover -count=10` 全绿 |
| **TD-4 ClusterSoak/MOVED + slot owner 收敛** | 2026-12-22 | `81c9528`——SET/GET 三次内 MOVED 重试与路由诊断；测试改用真实 `cluster.Slot(key)`；集中维护 owner map、每槽位 epoch 与新旧 ranges 并持久化，消除双向 MOVED；`internal/cluster -race` 全绿，完整 5m ClusterSoak 487.128s 全绿 |
| **TD-5 视觉列宽 + root 容器测试修正** | 2026-12-22 | `3bc4b73`（仅注释换行）+ `fa2f9c8`（普通文件作为父目录，root/非 root 均确定报 not a directory）；定向 backup/monitor/store 全绿 |
| **TD 联合全量门禁（118）** | 2026-12-22 | gofmt / `go fix -diff` / vet / 双 lint 0 issues / govulncheck 无漏洞；`go test -race -timeout 3600s -p=1 ./internal/... ./cmd/integration/...` 全绿（store 非缓存 95.193s；integration 1796.321s、regressions 1030.188s 已实际执行）；禁止在 2.16 运行测试 |
| **Nightly 脚本修复 + 118 baseline** | 2026-12-22 | `5ccbadb`——精确锚定 TestSoak/ShortStrict/LongReplication，ShortStrict 独立时长、各阶段超时分离并修正 env 覆盖；smoke Overall PASS；10m+5m+5m baseline Overall PASS，standalone/replication 均 0 anomalies、STABLE，报告 `118:/root/soak/BoltDB-nightly-baseline/report/nightly-20261222-111208-summary.md` |
| **JSON 扩展命令族审核修复 + 回归守卫** | 2026-12-22 | `docs/audits/json-code-audit-2026-12-22.md`——RedisJSON 2.8.9 基线，204 场景/446 命令双协议 0 非声明差异；路径引擎、NX/XX Null、JSONPath/RESP3 返回形态、数组删除、数值精度、TTL/COPY/重放/DUMP 全修；回归 `TestJSONAudit_*` |
| **TimeSeries 扩展命令族审核修复 + 回归守卫** | 2026-12-22 | `docs/audits/timeseries-code-audit-2026-12-22.md`——RedisTimeSeries 1.12.6 基线，174 场景/454 命令双协议 0 非声明差异；重复策略、标签索引、RANGE/MRANGE、INCRBY、闭合桶、INFO/RESP3、扩展 RDB 类型 16 元数据全修；回归 `TestTimeSeriesAudit_*` + `TestTimeSeriesRDBAudit_*` |
| **v8.62.0 发版 + 部署 118/2.16（测试套件加固 + otel 可达漏洞修复 + 现代化/风格收口）** | 2026-12-16 | `CHANGELOG.md` v8.62.0——`68bce3b`（测试加固 P0/P1/P2）+ `9aca1c7` tag v8.62.0（附注 tag）——发版门禁全绿（本地 lint/thelper/`go fix -diff` 0 issues + 远程 `--full` 全绿 + govulncheck 0 漏洞）；GHA CI/CD + Docker Build 绿（release 资产在 GitHub）；部署 118 `/usr/local/bin/bolt`、2.16 `/usr/local/bin/boltDB`（Go 1.27.5 交叉编译，`boltdb-8.62.0 / 9aca1c7 / go1.27.5`，PING/DBSIZE 57/657/SET-GET-DEL 验证通过，`.prev` 保留为回滚点） |
| **命令面完整性差分（顶层+子命令）** | 2026-12-23 | `docs/audits/command-surface-differential-2026-12-23.md`——18 类语义审计的另一维：顶层命令面无遗漏（除已声明排除 Lua/Vector Set/PFDEBUG）；子命令 LATENCY/PUBSUB/OBJECT/SLOWLOG/XINFO/XGROUP/CONFIG/ACL/MEMORY 齐全。**修复 CLUSTER 4 子命令**（REPLICAS=SLAVES 别名/HELP/DELSLOTSRANGE 批量删除单次 SaveConfig/SET-CONFIG-EPOCH），回归 `TestHandleDelSlotsRange/SetConfigEpoch/ClusterReplicasAlias/ClusterHelpSubcommand`。**发现待立项**：`COMMAND GETKEYSANDFLAGS` 缺失——其访问模式（RO/OW/RW/RM + access/update/insert/delete）与 ACL 权限模型（NeedRead/NeedWrite）不同源（ZADD ACL 只需写→OW 但访问模式是 RW），精确实现需独立 key spec 元数据（已回退基于错误前提的近似实现）；`CLUSTER MYSHARDID/SLOT-STATS/FAILOVER` 为集群深度候选。HELP 输出简版 vs Redis 标准格式为声明小偏差 |
| **bitmap 增量审核修复（3 项）+ 回归守卫** | 2026-12-23 | `docs/audits/bitmap-code-audit-2026-12-23.md`——bitmap 家族已在 string 审计（ST-01~ST-09）修过 20 项，本次增量深度审计新发现 **BM-01**（BITFIELD `#` 偏移按类型宽度索引未实现，`u8 #1` 报错）/**BM-02**（OVERFLOW FAIL 未应用于 SET，超范围被截断写入而非返 nil）/**BM-03**（missing 键上 BITFIELD 全被 OVERFLOW FAIL 跳过时不创建零填充键）；均 Redis 8.2.1 差分实测驱动；pre-fix（`d418bfa`）3 守卫全红 → post-fix 全绿；其余 BITPOS/BITCOUNT/GETRANGE/SETRANGE/APPEND/STRLEN/BITOP/类型交互/TTL 保留/SAVE 重启/DUMP-RESTORE/复制/RESP 形态与 Redis 8.2.1 全一致；回归 `TestBitmapAudit_*`（store 3） |
| **COMMAND GETKEYSANDFLAGS 元数据工程** | 2026-12-23 | `docs/audits/getkeysandflags-metadata-2026-12-23.md`——补齐命令面差分定位的缺口，实现独立 key-spec 访问模式元数据层 `internal/server/keyflags.go`。核心设计：与 ACL 权限模型根本分离（HSET 鉴权 write 但访问模式 RW、ZADD 鉴权 write-only 但访问模式 RW update，不可互推，曾回退 ACL 推导的近似实现）；复用 `keyRequirements` 的 key 定位与 src/dest 角色，flags 由独立表定义（uniform 单 key/同 flag + ro/wo/rw 角色索引多角色命令，规避写命令 ACL meta 多标 readWrite 的角色陷阱）。**205 命令语料 vs Redis 8.2.1 零差异**（除声明的 json.*/ts.*/pfinfo 扩展）；实测纠正 RO 无 behavior 集合（STRLEN/SISMEMBER/SCARD/ZCARD 等）、PFCOUNT=RW access、XREADGROUP=RO access、XCLAIM/XAUTOCLAIM/XGROUP 子命令。回归 `TestCommandGetKeysAndFlags`（26 子测试端到端 RESP + 错误路径） |
| **三语言客户端兼容套件扩充** | 2026-12-23 | `docs/audits/client-suites-expansion-2026-12-23.md`——把 ACL 第三波/bitmap 审计修复/CONFIG REWRITE/GETKEYSANDFLAGS 固化进 redis-py/node-redis/redis-cli 三套件（此前这些领域用例全为 0），形成客户端库+wire 协议视角的回归防线。全绿：py 270、node 144、cli 118。踩坑记录：redis-py `COMMAND` parse_command 回调误解析需原始 connection 绕过、连接池下显式 AUTH per-connection 失效需 username/password 构造、redis-py NOPERM 映射 NoPermissionError 后 str 不含 NOPERM 需断言类型、node check 不接受 null 需 checkNil、套件结果须取真实退出码（管道尾命令陷阱） |
| **CLUSTER 集群深度（MYSHARDID/SLOT-STATS/FAILOVER）** | 2026-12-23 | `docs/audits/cluster-depth-myshardid-slotstats-failover-2026-12-23.md`——按方案 `cluster-depth-myshardid-slotstats-failover.md` 三阶段补齐仅剩的 3 个 CLUSTER 子命令。MYSHARDID：`Node.ShardID`（40 hex 独立 nodeID）+ 持久化（旧版 config 非空才覆盖）+ replica 继承 master；SLOT-STATS：`SLOTSRANGE` 解析 + 一次 IterateRawKeys 统计 key-count（含 0 key 负责槽）；FAILOVER：master 报错与 Redis 逐字节一致，replica 拓扑切换（`FailoverToMaster` 接管槽 + `DemoteToReplicaOf` 降级旧 master 不误加 myself + epoch+1 + SaveConfig）。**边界声明**：FAILOVER 为拓扑切换不做数据 offset 对齐（cluster replica 仅拓扑角色，数据层由独立 REPLICAOF 承担）；首启全槽 vs Redis 首启无槽为架构差异。回归 6 测试（`TestClusterMyShardID/ShardIDPersistence/ShardIDReplicaInherit/SlotStats/FailoverMasterRejected/FailoverReplicaPromote`），本机差分 MYSHARDID 格式/SLOT-STATS 输出/FAILOVER 报错与 Redis 8.2.1 一致 |
| **B3 ACL 多用户全场景集成矩阵** | 2026-12-24 | `docs/audits/acl-multiuser-matrix-2026-12-24.md`——按 backlog B3 补多用户共存/selector 组合/channel-key 交叉/事务-PubSub-复制混合矩阵（5 集成 + 2 单元）。**顺带修复 3 个真实缺陷**：①语法（未知命令/arity 含容器子命令 leaf）先于认证与 ACL——新增 `validateCommandSyntax` + 生成表 `acl_leaf_arity_generated.go`（109 leaf 从 Redis 8.2.1 COMMAND INFO 提取）；②事务期 ACL 拒绝不置 dirty、EXEC 被拒不丢弃事务——新增 `rejectCommandForTransaction`（对齐 Redis rejectCommand/execCommandAbort，EXEC 被拒回 EXECABORT "because of:" 并 resetTransaction）；③`tc.ACLVersion==0` 提前返回误跳 rules-changed 检查（inline 用户初始 generation=0）——删除该守卫。pre-fix 红 → post-fix 绿，本机 30 场景差分对齐 Redis 8.2.1 |
| **B4 sanitize-payload / RESTORE 深度完整性校验** | 2026-12-24 | `docs/audits/sanitize-payload-restore-integrity-2026-12-24.md` + 方案 `docs/plans/sanitize-payload-restore-integrity.md`——纠正 backlog 理解偏差（与 Lua/module 无关，是 RESTORE/DUMP payload 深度完整性校验）。实现：①深度校验（集合声明长度 ≤ 剩余可读字节 + 预分配钳制，防恶意 length OOM；尾随垃圾在基本校验即拒，对齐 Redis 实测）；②`CONFIG SET/GET sanitize-dump-payload` 三值（no/yes/clients，CONFIG REWRITE 回写/启动恢复，**默认 yes 为已声明安全增强偏差**，Redis 默认 no）+ `skip-sanitize-payload` 在 clients 模式真正生效；③`INFO` Stats 段 `dump_payload_sanitizations` 计数；复制重放路径 clients 模式跳过。pre-fix 红（尾随垃圾被接受、1<<20 长度预分配 16.7MB）→ post-fix 绿，118 `-race` 全量绿 |
| **B5 Vector Set 原型（V* 命令族 O(N) 精确检索）** | 2026-12-24 | `docs/audits/vector-set-prototype-2026-12-24.md` + 方案 `docs/plans/vector-set-prototype.md`——12 命令端到端 + O(N) 余弦检索 + 量化（Q8/BIN/NOQUANT）+ 属性/FILTER + DUMP/RESTORE + 复制。量化 `quantizeVector`（scale=max_abs/127、Q8 floor+0.5 clamp、BIN 符号、NOQUANT FP32）；`VALUES <dim>` 带 dim 前缀（实测必需）、`FP32 <blob>`、`ELE <element>`；查询向量也量化（`quantizeQuery` 对齐 Redis 相同向量 score=1）；余弦映射 [0,1]（同向=1/正交=0.5）。键空间 `VSET|<len>|<key>|meta/e/a`，RDB 类型 17，复制经 `writeCmdVector` 重放 + FULLRESYNC（`WriteVectorSetKeyValueWithTTL`/loader case 17）。**坑**：①写操作须用 `retryUpdate`（managed DB），误用 `db.Update` 致 panic；②`writeCommandSet`/`allDispatchCommands` 必须加 V* 否则 replica 收不到 + 启动一致性检查 FTL。**已声明偏差**：O(N) 无 HNSW 不宣称生产级、VLINKS/VINFO 图字段占位、量化/距离浮点精度级差异（排序一致）、同分 tie-break 字典序、VEMB RAW 简化格式。server 6 测试 + `TestVectorReplication`，118 `-race` 全 PASS |
| **C1 CLIENT TRACKING + C1b 正确性收口** | 2026-12-25 | `docs/plans/client-tracking-invalidation.md`（`9f8b139`、`ec79b5c`）+ `docs/plans/client-tracking-expiry-replication.md`（`ac40650`/`602aee6`/`41f8a1d`）——RESP3 默认/OPTIN/OPTOUT/BCAST/REDIRECT/NOLOOP 推送、表超限淘汰通知、队列满断连；副本 apply/TTL 自然过期失效；NO-EVICT 仅豁免客户端驱逐、不豁免输出缓冲。 |
| **C2 maxmemory 全系列（C2.1/P1/P2）** | 2026-12-25 | `docs/plans/maxmemory-noeviction.md`（`01acb46`）、`maxmemory-clients.md`（`c9befd0`）、`maxmemory-eviction.md`（`b25dd53`）——OOM noeviction（Alloc 口径）、客户端驱逐（百分比/128KiB/NO-EVICT/降序断连）、5 种淘汰策略（LFU 拒绝）+ 有界采样/近似 LRU、淘汰 DEL 传播副本 + tracking。 |
| **C3 save 规则自动 BGSAVE** | 2026-12-25 | `docs/plans/save-auto-bgsave.md`（`21ff382`）——默认 `3600 1 300 100 60 10000`、规则校验/规范化、自动调度/失败 5s 重试、SAVE/BGSAVE 互斥、INFO persistence 7 字段、Shutdown 等在途保存；AOF 明确不做。 |
| **R2 三语言客户端端到端回归** | 2026-12-25 | `docs/audits/r2-client-end-to-end-regression-2026-12-25.md`（`91f729e`）——redis-py 355 / node-redis 222 / redis-cli 150 全绿；修复 Lua RESP2 nil、TRACKING OFF reader 抢读、TS.INFO RESP2 Null；RESP3 tracking 真实客户端验证。 |

| **B6 阶段 1 Lua/EVAL/EVALSHA（纯 Go 沙箱）** | 2026-12-24 | `docs/audits/lua-eval-function-2026-12-24.md` + 方案 `docs/plans/lua-eval-function-design.md`——EVAL/EVALSHA/EVAL_RO/EVALSHA_RO + SCRIPT LOAD/EXISTS/FLUSH + redis.call/pcall + 原子执行 + effects replication + 完整类型转换，基于 gopher-lua v1.1.2（纯 Go 无 CGO，Lua 5.1）。**关键语义实测对齐**：①status reply 在 Lua 是 `{ok=...}` 表（`type(redis.call SET)==table`、`r.ok=="OK"`，**不是 string**）→ `return redis.call(SET)` 返回 `+OK`；②nil bulk/Null → Lua `false`（`GET 不存在` 时 `v==false` 生效）；③list/hash 命令返回 `*proto.Array`（非 NestedArray）需单独转换；④gopher-lua 错误含 `\nstack traceback` 需清理（RESP 错误不能含换行）+ 区分 redis.call 错误与 error() 格式。**effects replication 坑**：传播在 processRequest（executeCommand 外层），redis.call 绕过需自行调 propagateCommandResult。原子执行 `scriptMu` 全局互斥锁；Cluster 同槽 `checkAndHandleMultiKeyRedirect`。server 6 测试 + `TestLuaEvalReplication`，118 `-race` 全 PASS。**阶段 2+3+API 已补齐**：SCRIPT KILL（runningScript+cancel+dirty，无写可杀/有写 UNKILLABLE/无运行 NOTBUSY）+ 超时 BUSY（executeCommand 检查 + inExec 守卫 + 白名单）+ FUNCTION LOAD/LIST/DELETE/FLUSH + FCALL/FCALL_RO（register_function 经 __fn_registry 收集 + PCall(keys,args)）+ redis.sha1hex/error_reply/status_reply/log。server 10 测试 + TestLuaEvalReplication/TestLuaFunctionReplication，118 全绿 |
