# 审计与验证报告索引

> 本目录记录已完成的命令族审计、功能验证与端到端回归；当前任务路线以
> `docs/plans/remaining-roadmap.md` 为准，兼容性声明以 `docs/dev/compatibility.md` 为准。

## 最新报告（2026-12-27 ～ 12-29）

| 报告 | 主题 | 结果 |
|---|---|---|
| `v8.68.0-release-2026-12-30.md` | v8.68.0 发版与部署 | Lua REPL_NONE/AOF local-only 上线；118 全量 15 包/静态门禁/三语言/短 feature smoke PASS |
| `lua-repl-none-aof-2026-12-29.md` | Lua REPL_NONE/AOF local-only | 同事务 NOOP 墓碑 + repl 策略门 + 快照/tracking/CLUSTER 边界；118 定向/全包/集成/静态与三语言全绿；reviewer P1 全部关闭 |
| `v8.67.0-release-2026-12-29.md` | v8.67.0 发版与部署 | R4b RSS 硬上限上线；118 全量 15 包/静态门禁/短 feature smoke PASS，tag/GHA/checksum/双机部署巡检通过 |
| `r4b-resident-hard-cap-2026-12-29.md` | R4b RSS 硬上限 | `maxmemory-resident`/`maxmemory-strict` + 淘汰/准入/INFO/TOML/CONFIG；118 全包/集成/静态与三语言套件全绿；reviewer 无阻塞 |
| `v8.66.0-release-2026-12-29.md` | v8.66.0 发版与部署 | 全量 15 包/静态门禁/短 feature smoke PASS；tag `v8.66.0` GHA release 绿；118/2.16 部署巡检通过 |
| `samplekeys-dead-prefix-hardening-2026-12-29.md` | SampleKeys 长死键前缀加固 | pre-fix 1200 死键返回 0 候选红；空结果预算提升 8192 + 淘汰 4 次有限重试；store/server 全包、相关集成与静态门禁 PASS |
| `p1-client-suite-new-features-2026-12-28.md` | P1 三语言客户端补新能力覆盖 | R3 Lua/R5 RDB/R4b RSS 断言；本机 py/cli/node 全绿，118 Linux py/node PASS（proc_statm） |
| `feature-soak-memory-baseline-2026-12-27.md` | 10h feature soak 内存基线夹具修复 | 预热基线 + 64MiB + 滑动窗口清理所有旧 key（含 TTL 死键）+ 诊断降频；smoke PASS；v5 standalone 8h PASS、short-strict 因严格对比窗口 TTL 到期差 1 失败；已加严格对比前 PERSIST TTL 修复；10h v6 三阶段 PASS（8h+1h+1h） |
| `documentation-sync-review-2026-12-27.md` | 近期改动文档同步评审 | 代码/CHANGELOG/兼容性/路线图/AGENTS 对照；过时状态与预算修正 |
| `maxmemory-test-determinism-2026-12-27.md` | maxmemory 淘汰测试确定性 | GC 与 LRU 采样双根因；淘汰测试 10 轮、server 3 轮、integration 全包 PASS |
| `repl-current-ts-cache-2026-12-27.md` | REPLLOG 水位缓存与 ROLE 退化 | ROLE/Sentinel 0.49s；store/replication/复制回归及 integration 全包 PASS |
| `r4b-rss-observation-2026-12-27.md` | R4b RSS 观测口径 | proc statm 真实 RSS + source；server/静态门禁及 integration 全包 PASS |
| `lua-stage4-security-replication-2026-12-27.md` | R3 Lua 阶段 4 安全与复制语义 | 管理命令/ACL/嵌套拒绝 + REPL_ALL/REPLICA；NONE/AOF 明确边界；相关包 `-race` PASS |
| `rdb-snapshot-tool-2026-12-27.md` | R5c RDB 快照运维工具 | list/latest/validate + RDBCHECK_BIN；API/CLI/脚本/相关包 `-race` 与只读校验 PASS |
| `rdb-startup-restore-2026-12-27.md` | R5b RDB 启动恢复 | 空库最新快照 + 临时库预验 + 非空保护；真实进程重启及相关包 `-race` PASS |
| `rdb-snapshot-retention-2026-12-27.md` | R5a RDB 快照保留策略 | `max-rdb-snapshots` + CONFIG/TOML/REWRITE + INFO；相关包与 SAVE/CONFIG 集成 `-race` PASS |
| `tracking-mixed-mode-reader-2026-12-27.md` | TRACKING + Pub/Sub/MONITOR 唯一 reader | pre-fix 双红；混合推送/命令帧收口；定向 20 轮、server 全包与相关集成 `-race` PASS |
| `soak-feature-profile-2026-12-26.md` | C1/C2/C3 feature soak 与严格判据 | P0-A/B/C 实现；流式 BGSAVE 与并发准入修复；三阶段 smoke PASS |
| `r2-client-end-to-end-regression-2026-12-25.md` | R2 三语言客户端端到端回归 | redis-py 355 / node-redis 222 / redis-cli 150 全绿；修复 Lua RESP2 nil、TRACKING OFF reader 抢读、TS.INFO RESP2 Null |
| `acl-multiuser-matrix-2026-12-24.md` | B3 ACL 多用户全场景矩阵 | 5 集成 + 2 单测 PASS，修复 4 缺陷 |
| `lua-eval-function-2026-12-24.md` | B6 Lua 全三阶段 | EVAL/EVALSHA/SCRIPT/FUNCTION/FCALL + 原子执行 + effects replication + redis.* API |
| `vector-set-prototype-2026-12-24.md` | B5 Vector Set 原型 | 12 命令 + O(N) 余弦检索（无 HNSW，非生产级声明） |
| `sanitize-payload-restore-integrity-2026-12-24.md` | B4 RESTORE 深度完整性 | 默认 yes（安全增强偏差）、CONFIG/ACL/INFO 生效 |
| `cluster-depth-myshardid-slotstats-failover-2026-12-23.md` | CLUSTER 深度 | MYSHARDID / SLOT-STATS / FAILOVER 三阶段完成 |
| `getkeysandflags-metadata-2026-12-23.md` | COMMAND GETKEYSANDFLAGS | 独立 key-spec 元数据层，205 命令语料零差异（声明扩展除外） |
| `client-suites-expansion-2026-12-23.md` | 三套件扩充 | ACL/bitmap/CONFIG REWRITE/GETKEYSANDFLAGS 回归固化 |
| `command-surface-differential-2026-12-23.md` | 命令面完整性 | 顶层+子命令差分，CLUSTER 4 子命令补齐 |
| `bitmap-code-audit-2026-12-23.md` | bitmap 增量审计 | BM-01/02/03 修复 |
| `resp-code-audit-2026-12-22.md` | RESP 双协议终审 | 311 场景，嵌套/RESP2/RESP3 形态与错误路径 |
| `replication-code-audit-2026-12-22.md` | 复制协议命令面 | PSYNC/SYNC/REPLCONF/FAILOVER/ROLE 等差分收口 |
| `acl-metadata-differential-2026-12-23.md` | ACL/COMMAND key 元数据 | COMMAND GETKEYS 唯一 ACL 目录 |

## C1–C3 方案与验证记录（方案文档在 `docs/plans/`）

| 文档 | 主题 |
|---|---|
| `plans/client-tracking-invalidation.md` | C1 CLIENT TRACKING 缓存失效 |
| `plans/client-tracking-expiry-replication.md` | C1b 复制 apply/TTL 过期/NO-EVICT 收口 |
| `plans/maxmemory-noeviction.md` | C2.1 maxmemory/noeviction |
| `plans/maxmemory-clients.md` | C2 P1 maxmemory-clients + NO-EVICT |
| `plans/maxmemory-eviction.md` | C2 P2 淘汰策略（lru/random/ttl；LFU 不做） |
| `plans/save-auto-bgsave.md` | C3 save 规则自动 BGSAVE（AOF 明确不做） |

## 核心命令族报告（2026-12-19 ～ 12-21）

| 族 | 报告 |
|---|---|
| zset | `zset-code-audit-2026-12-19.md` |
| hash（含字段 TTL） | `hash-code-audit-2026-12-20.md` |
| list | `list-code-audit-2026-12-20.md` |
| string + bitmap | `string-code-audit-2026-12-20.md` |
| set | `set-code-audit-2026-12-21.md` |
| geo | `geo-code-audit-2026-12-21.md` |
| stream | `stream-code-audit-2026-12-21.md` |
| 通用键命令 | `key-code-audit-2026-12-21.md` |
| 事务 | `tx-code-audit-2026-12-21.md` |
| HyperLogLog | `hll-code-audit-2026-12-21.md` |
| Pub/Sub | `pubsub-code-audit-2026-12-21.md` |
| 管理/可观测 | `admin-code-audit-2026-12-21.md` |
| JSON / TimeSeries | `json-code-audit-2026-12-22.md` / `timeseries-code-audit-2026-12-22.md` |
| Cluster | `cluster-code-audit-2026-12-22.md` |
