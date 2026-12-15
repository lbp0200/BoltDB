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
> 内网的机器上跑 `bash scripts/release-check.sh`（= `golangci-lint` + `bash scripts/remote-test.sh --full`，
> `-race`、无 `-short`、`-timeout 3600s`，覆盖 `./internal/...` + `./cmd/integration/...`，恢复全部
> 58 个原跳过测试；主机按 `HOST_CONFIGS` 自动选 10.1.2.16 → 192.168.1.251 → 10.1.15.22）。
> Nightly Soak 的 GHA cron 也已移除，改为内网手动执行 `bash scripts/remote-nightly-soak.sh`
> （同样自动选主机，不配 cron；`nightly-soak.yml` 仅保留手动 `workflow_dispatch`）。
> 2026-07-21 的「测试跳过根因与恢复计划」随之作废：跳过根因就是 GHA 资源不足；
> `-short` 现在只用于本地/日常轻量检查。
> **最近发版**：v8.61.0（2026-12-15）——见 `CHANGELOG.md` + 下方已收口索引。

## 待办

> **待办现状（2026-12-15，v8.61.0 之后）**：§2 + §3 + §8 + §9 均已收口/通过（收口结果见下方「已收口」索引），
> §6 lost=1 已从跟踪列表移除（19 次串行零复现、无定向手段，守卫 `concurrent_feed_slave_test.go` 保留）。
>
> **当前未完成项**：
>
> - ~~部署 v8.61.0 到 118 与 2.16~~ ✅ **2026-12-15 已完成**：Go 1.27.5 交叉编译
>   （commit `4f84e6f`，含 otel 漏洞修复）；118 `/usr/local/bin/bolt`、2.16 `/usr/local/bin/boltDB`
>   均 `boltdb-8.61.0 / 4f84e6f / go1.27.5`，`PING`/`SET`/`GET`/`DEL` 正常，DBSIZE 57 / 680；
>   `.prev` 保留为回滚点。
> - **`scripts/remote-nightly-soak.sh` 尚未在 2.16 实跑验证**：只在 1.251（aarch64）验证通过
>   （rsync + 后台启动 + 日志越过 banner 进入 BUILDING）；2.16 恢复后跑一次即可（纯手动，不配 cron）。
>
> **轻量待观察（非阻塞）**：
>
> - **golang-code-style 全库审计与修复（2026-12-15 第 2 轮，cc-skills-golang skill）**：
>   - **遗留项收口（2026-12-15 第 3 轮）**：37 个非测试长函数全部拆分（WriteCommand/executeCommand 等）；
>     非测试 4+ 实参调用全部一参一行；测试文件 860 处长行清零、4941 处多参调用全量重排
>     （测试长函数仅测试文件内，不属非测试门禁）；2 处索引循环改切片消费式解析；`fixTrendDirection`
>     改为返回值；补 `ctx.Context` 首参（`startReadLoopHelpers`）。
>   - 控制流：`else`-after-jump 13 处改早返回 / 6 处改 tagless `switch`；复杂条件 14 处提取命名布尔或
>     辅助方法（`exceedsOutputBufferLimit`、`isUUIDFormat` switch、`hasAnyPrefix` 等）；测试 3 处无字段名
>     literal 改 keyed。
>   - 函数设计：`context.Context` 移到首参（`NewClusterBus` / `NewCluster` /
>     `executeReplicatedCommand` / `WriteCommand`，同步 271 处调用点）；44 个 >4 参数函数改 options
>     struct（geospatial/zset/stream/server 等，剩 `XClaim`/`XAutoClaim` 已有 Options，加注释例外）。
>   - 变量声明：非测试 203 个 `var x []T` / `map[K]V` 改显式初始化（`:= []T{}` / `map{}`）；保留 10 处
>     刻意 `var`（nil 哨兵契约：`migrationJournal` / `readTTLFromValueTxn` / `LPos`；分支赋值避免
>     ineffassign：`GeoSearch` / `ZRANGESTORE` / `ZPOP` 等，均加注释）。
>   - 行宽：非测试 117 → **0**（长 flag 描述、logger 链、`fmt.Fprintf` 参数、`encodePropagateCommand`、
>     长函数签名、composite literal 逐项换行）；测试文件 860 处长行与 4941 处 4+ 实参调用**刻意保留**
>     （`golangci-lint tests:false`，避免与 modernize 的 98 个测试文件 diff 叠加，后续可单独批次治理）。
>   - 测试暴露的语义回归（nil→empty 哨兵）已修：`ZIncrBy` 用 `memberExists` 替代 `oldIndexKey != nil`、
>     `Dump` / `HGet` 出错返回 nil、`LPos` 无匹配返回 nil；`HSet`/`HMGet` 复用 `encodeHashValue` 去重。
>   - 验证：gofmt / go vet / golangci-lint 0 issues / go fix -diff 空 / `go tool govulncheck` 无漏洞 /
>     远程 `-race -short` 全 ok / `--full` 全绿（2.16）。
> - **golang-modernize 全量扫描（2026-12-15 第 2 轮，cc-skills-golang skill）**：
>   - 代码：`math/rand` → `math/rand/v2`（19 文件）、测试 `context.Background/TODO` → `t.Context()`
>     （84 文件 870 处；fuzz target 保留 Background，因 vet 禁止 *F 方法）、测试 `wg.Add(1)+go func`
>     → `wg.Go`（86 处）、`sort.Strings` → `slices.Sort`（20 处）、`maxLevel/max64` → 内建 `max`、
>     `strings.SplitN(…,2)` → `strings.Cut`（3 处）、`cmp.Or`（4 处）、`strings.Index` → `strings.Cut`、
>     `bytes.LastIndexByte` → `bytes.CutLast`、`net.JoinHostPort`/`SplitHostPort`（6 处）、
>     `err == redis.Nil`/`Err*` → `errors.Is`（25 处）、简单 3 段循环 → `range N`（约 18 处）、
>     去冗余 loopvar 复制（4 处）。
>   - 工具链：go.mod `go 1.27.3 → 1.27.5`；`tool golang.org/x/vuln/cmd/govulncheck`（CI 与
>     release-check 改用 `go tool govulncheck`）；CI lint 增加 `go fix -diff ./...` 门禁；
>     Dockerfile 去 `-a -installsuffix cgo` 改 `-trimpath -ldflags "-s -w"`，alpine:3.19 → 3.25。
>   - 暂缓（记 `.modernize`）：json/v2（严格性兼容评审）、slog（保持 zerolog）、Pyroscope（不引入）、
>     elliptic.P256（官方豁免）、os.Root（管理路径不适用）、**PGO**（需生产代表性 profile + 基准对比，
>     待单独评估）、**Dependabot**（内网代理手工升级流程，暂不引入）。
>   - 其余项由 `go fix -diff` / modernize linter 确认无残留：reflect/atomic 旧 API、OnceValue 候选、
>     sort.Slice、url.Values/big.Int、x/crypto、uuid 依赖等。
> - **安全扫描（2026-12-15）**：`govulncheck` 首扫命中 6 个可达漏洞 → 已修复：
>   Go 工具链 1.27.3 → **1.27.5**（net/http ×2、mime/multipart、encoding/json 等 5 项）、
>   `otel/trace v1.41.0 → v1.48.0`（GO-2026-6974）；`govulncheck ./...` 现为
>   **No vulnerabilities found**。CI lint job 已接入 `go tool govulncheck`（tool 指令钉
>   `golang.org/x/vuln v1.11.0`；GHA/Docker 钉 1.27.5）；go.mod 的 `go` 指令已升至 1.27.5
>   （2.16 实测 `GOTOOLCHAIN=auto` 经 goproxy.cn 自动下载 1.27.5）。
> - 剩余 profile 分配主要在 Badger 内部（`Txn.Get` / `newTransaction` / `skl.newArena`），
>   属引擎固有开销；`FULLRESYNC` 写锁窗口已收窄到快照生成段（`69d16b2`）。
> - **性能审计（2026-12-15，基于 cc-skills-golang 5 篇参考）**：
>   - 已完成：每命令全局锁消除（`opsBucket` 原子 / `cmdCountersMu` 读锁 / `maybeSlowlog` 预判 /
>     MONITOR 无客户端快路径）、store 键构造去 `fmt.Sprintf`、zset Seek 键单次分配、
>     `readLine` 改 `ReadSlice` 零分配、zrank 缓存有界化（128 + 写即移除）、RDB buffer 预分配、
>     `wg.Go` 迁移、benchmark `ReportAllocs` + geo/stream 尺寸子基准。
>   - mutex/block profile 基线：唯一显著争用是 Badger ZSTD 压缩锁（`table.Builder.compressData`
>     → `y.ZSTDCompress`），BoltDB 层无显著锁阻塞。
>   - Badger 参数扫描（1.251，4 组变体）：差异都在噪声内 → 保持默认值（见 `docs/benchmarks/README.md`）。
>   - `saveConfigLocked()`（JSON+DB 写）在 `c.mu` 内调用，但仅 `CLUSTER SETSLOT*` 等管理路径（非热路径），
>     锁内 I/O 重构风险 > 收益，暂不做。
>   - **sentinel split-brain 家族 flake（2026-12-15 已修复）**：与 perf 改动无关（perf-audit 前
>     commit `46fdafa` 隔离 `-count=4` 也 2/4 FAIL）。失败形态：3 sentinel 仅 2 个执行 failover
>     （`Failovers: 2`），第 3 个留在旧主 `state=sdown` → 轨迹 3/3→2/3 被判 oscillation。
>     修复：① 测试 `partitionProxy.Isolate()` 不再关闭 listener（仅拒新连接/断已连），`Heal()`
>     可恢复；② gossip 新增 `CONFIG` 消息（base64 JSON `{epoch, masters:[{name,addr}]}`，HELLO 后随发），
>     接收方仅接受更高 configEpoch 并更新 MasterInstance.Addr/清 sdown 状态；③ failover 更新配置时
>     同时清空 sdownReporters / 刷新 lastPongTime。
>   - **TestClusterFailover 竞态修复**：测试直接读 `node.Flags` 与 gossip 写 `ClearFailFlag` 竞争
>     → 新增 `Node.GetFlags()`（RLock + 拷贝），`cluster_test.go` 两处读取改用之。

## 方法论（守卫写作——lost 调查产出——保留）

**通用判据教训**：凡"零丢失/零多余/全绿"的守卫，先问一句——**它的判据维度覆不覆盖目标缺陷
的表现形式**。幂等写入的键集比对查不出重复应用，一如严格相等断言查不出顺序错乱。守卫写完后到
**pre-fix commit 上跑一次确认会红**（`git worktree` 代价很低）是唯一可靠的自检。

**测量纪律**：`go test … | grep … | tail` 的退出码来自管道**最后一个命令**，红套件会伪装成
exit 0。判绿必须看 `go test` 自身的退出码（`set -o pipefail`，或先重定向到文件再取 `$?`）。
与判据教训同一类：**测量通道的可信度要先于测量结论。**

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
