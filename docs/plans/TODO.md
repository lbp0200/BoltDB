# BoltDB 待办列表

> 本文件只列**未完成**的工作。已完成阶段的过程记录归入对应设计文档（`a4-engine-seq-replication.md`、
> `1c-complete-fix-design.md`）或下方「已收口」索引；逐提交细节以 `git log` 为权威。
> 2026-09-05 整理：删除 296 行中已完成的堆积记录，迁入上述文档。
> 2026-09-06 整理：删除已收口大节（§1 阶段 1 / §5 C4 / §6 lost 过程记录 / §7 扫面批次与审计——
> v8.58.0 发版内容，见 CHANGELOG.md + 下方已收口索引）。
> 2026-12-15 整理：清掉已收口大节正文（§2 A4 阶段 2 / §3 dw 验收 / §8 EXPIRE 规范化 / §9 done-前缀读），
> 结果摘要收进下方「已收口」索引（权威记录：CHANGELOG.md v8.60.0 + 对应 commit）。
> **发版门禁（2026-12-14 变更，v8.61.0 起生效）**：GitHub Actions 只保留 `lint`（push/PR）和
> `release`（tag），**不再跑测试**（GHA 2C7G runner 跑全量测试经常超时/假阳性）。发版前在能连
> 内网的机器上跑 `bash scripts/release-check.sh`（= `golangci-lint` + `go tool govulncheck ./...` + `bash scripts/remote-test.sh --full`，
> `-race`、无 `-short`、`-timeout 3600s`，覆盖 `./internal/...` + `./cmd/integration/...`，恢复全部
> 58 个原跳过测试；主机按 `HOST_CONFIGS` 自动选 10.1.2.16 → 192.168.1.251 → 10.1.15.22）。
> Nightly Soak 的 GHA cron 也已移除，改为内网手动执行 `bash scripts/remote-nightly-soak.sh`
> （同样自动选主机，不配 cron；`nightly-soak.yml` 仅保留手动 `workflow_dispatch`）。
> 2026-07-21 的「测试跳过根因与恢复计划」随之作废：跳过根因就是 GHA 资源不足；
> `-short` 现在只用于本地/日常轻量检查。
> **最近发版**：v8.62.0（2026-12-16）——见 `CHANGELOG.md` + 下方已收口索引。

## 待办

> **待办现状（2026-12-21，v8.62.0 之后；HEAD `317c1fa`）**：§2 + §3 + §8 + §9 均已收口/通过（收口结果见下方「已收口」索引），
> §6 lost=1 已从跟踪列表移除（19 次串行零复现、无定向手段，守卫 `concurrent_feed_slave_test.go` 保留）。
>
> **当前未完成项**：
>
> - **`scripts/remote-nightly-soak.sh` 尚未在 2.16 实跑验证**：只在 1.251（aarch64）验证通过
>   （rsync + 后台启动 + 日志越过 banner 进入 BUILDING）；2.16 恢复后跑一次即可（纯手动，不配 cron）。
> - **P3：扩展命令族 JSON / TimeSeries 审核已收口**：JSON 12 条、TimeSeries 16 条均完成 Redis Stack 基线审核与修复，
>   双协议差分各 0 非声明差异；审核报告与回归守卫见下方「已收口」索引。
> - **可选技术债**：ClusterBus 连接重试 / mesh 补发 MEET、Fuzz goroutine-leak 负载敏感判据等，见下方「可选技术债」。
>   这些项目不阻塞发版，不与真实兼容缺陷混为一谈。
>   set 审核顺带修复 3 项跨族发现：`SCAN ... TYPE` 过滤（此前未实现）、`RANDOMKEY` 判活、
>   `RESTORE` 已存在键文案 `BUSYKEY Target key name already exists.`。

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

| 优先级 | 族 | 命令数 | 代码位置 | 重点审计项（与已审 4 族同类的共性风险 + 族特性） |
|---|---|---|---|---|

| 不做 | Lua/EVAL/FUNCTION、Vector Set、PFDEBUG/PFSELFTEST | — | — | 已列入上方「架构边界（已决策：不做）」 |

> 审核方法沿用：全量静态阅读 + Redis 8.2.1 差分探针（本机 `16379` 对照）→ 报告落
> `docs/audits/<type>-code-audit-YYYY-MM-DD.md` → 按 P0/P1/P2 修复 → 回归守卫
> `Test<Type>Audit_*`（store + server）→ 本地全门禁 → 远程 `-race` 五包 + `--full` → 提交。
>
> **已知观察项（非阻塞，不属发版门禁）**：
>
> - **`TestClusterSoak` 全量 `--full` 下偶发 `GET after SET: MOVED`**（2026-12-22 Cluster 审核期间观察到）：
>   5 分钟 soak 内 1 次 MOVED（迁移窗口竞态），隔离 `-race -run TestClusterSoak` 复跑全绿（339s）。
>   本次 cluster 改动对有效迁移输入行为中性（仅改无效输入 arity 文案/校验），与迁移逻辑无关，定性为负载敏感 flake。

> - **`TestClusterFailover` 在 `-count=10` 连续压测下的 mesh flake**：单次运行与 `--full` 均通过
>   （`-race` 无竞态）；仅在同一进程快速重跑 10 次时约 3/10 次在 15s 等待内未形成 3 节点 mesh
>   （上轮节点 bus 端口复用导致一次性 `CLUSTER MEET` 连接失败后不重试）。如需彻底消除，可让
>   `ClusterBus.Connect` 连接失败重试，或 mesh 等待时补发一次 `CLUSTER MEET`。
> - **PGO**：需生产代表性 profile + 基准对比，暂缓（记在 `.modernize`）。
> - **测试行长/多参调用的视觉列宽**：`cmd/scale-data-filler/main.go:95`、`internal/store/set.go:259,320`
>   按 CJK 宽度 2 折算 124–127 列（字符/字节数 ≤120），可选再断行。
>
### 可选技术债（非阻塞）

- **ClusterBus 连接失败重试**：`TestClusterFailover -count=10` 时，上轮节点 bus 端口复用可能让一次性 `CLUSTER MEET`
  连接失败后不再重试；可为 `ClusterBus.Connect` 增加有界重试，或在 mesh 等待阶段补发 MEET，并用连续压测验证。
- **ClusterSoak 迁移窗口 MOVED**：全量 `--full` 负载下偶发 `GET after SET: MOVED`，隔离复跑通过；先增加可诊断记录，
  区分测试客户端未跟随重定向与服务端迁移状态问题，不为消除偶发而盲目改迁移逻辑。
- **Fuzz goroutine-leak 判据**：`TestFuzzServerConcurrentStateChaos` 的固定 1s settle + 数量容差在全量 `-race` 负载下
  可能误报；改为明确的取消/退出同步与 `testutil.Poll`，避免用放宽容差掩盖真实泄漏。
- **Restore TTL 边界断言**：复核 `TestKeyAudit_RestoreArgs` 等 PTTL 断言是否覆盖秒级向上取整，消除时间片边界 flake，
  保持服务端已声明的 TTL 精度契约不变。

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
| EVAL / SCRIPT (Lua) | Lua 沙箱逃逸风险 + 维护成本，非定位 |
| FUNCTION / FCALL / FCALL_RO | 随 Lua 排除（FUNCTION 是 Lua 引擎的容器命令） |
| HEXPIRE 系列（12 个） | Hash 字段级 TTL（Redis 7+）：需要 Hash 存储格式变更（字段级过期元数据），风险高收益低，明确不做 |
| Vector Set（12 个） | Redis 8 实验性特性，API 不稳定，不做 |
| PFDEBUG / PFSELFTEST | HyperLogLog 内部调试命令（Redis 标记内部），不做 |
| Lock Sharding / Lock-Free | 复杂度指数级，有明确瓶颈时再碰 |
| ACL (partial) / FUNCTION / MIGRATE | FUNCTION 随 Lua 排除；MIGRATE 不适用（嵌入式）；ACL 仅实现 CAT/LIST/USERS/WHOAMI/HELP |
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
> - **`TestFuzzServerConcurrentStateChaos` goroutine-leak 启发式为负载敏感 flake**（2026-12-21 Pub/Sub 审核期间观察到）：
>   首次全量 `--full` 偶发 `goroutine leak: 87`（伴随多条 broken pipe），但隔离 `-race -count=3`、压力 `-race -count=10`（200 序列）、
>   以及复跑整个 `cmd/integration` 全绿；复跑那次红的换成了已记录的 `TestClusterFailover`。
>   根因：本测试在共享 server 上迭代、用固定 1s settle + 启发式 goroutine 容差，`-race` 全量负载下
>   阻塞命令（RESP3 订阅后现按 Redis 正确执行）的 1s 阻塞窗口可能与 settle 检查点重叠，非确定性泄漏。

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
| **JSON 扩展命令族审核修复 + 回归守卫** | 2026-12-22 | `docs/audits/json-code-audit-2026-12-22.md`——RedisJSON 2.8.9 基线，204 场景/446 命令双协议 0 非声明差异；路径引擎、NX/XX Null、JSONPath/RESP3 返回形态、数组删除、数值精度、TTL/COPY/重放/DUMP 全修；回归 `TestJSONAudit_*` |
| **TimeSeries 扩展命令族审核修复 + 回归守卫** | 2026-12-22 | `docs/audits/timeseries-code-audit-2026-12-22.md`——RedisTimeSeries 1.12.6 基线，174 场景/454 命令双协议 0 非声明差异；重复策略、标签索引、RANGE/MRANGE、INCRBY、闭合桶、INFO/RESP3、扩展 RDB 类型 16 元数据全修；回归 `TestTimeSeriesAudit_*` + `TestTimeSeriesRDBAudit_*` |
| **v8.62.0 发版 + 部署 118/2.16（测试套件加固 + otel 可达漏洞修复 + 现代化/风格收口）** | 2026-12-16 | `CHANGELOG.md` v8.62.0——`68bce3b`（测试加固 P0/P1/P2）+ `9aca1c7` tag v8.62.0（附注 tag）——发版门禁全绿（本地 lint/thelper/`go fix -diff` 0 issues + 远程 `--full` 全绿 + govulncheck 0 漏洞）；GHA CI/CD + Docker Build 绿（release 资产在 GitHub）；部署 118 `/usr/local/bin/bolt`、2.16 `/usr/local/bin/boltDB`（Go 1.27.5 交叉编译，`boltdb-8.62.0 / 9aca1c7 / go1.27.5`，PING/DBSIZE 57/657/SET-GET-DEL 验证通过，`.prev` 保留为回滚点） |
