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

> **待办现状（2026-12-20，v8.62.0 之后；HEAD `96c3e5c`）**：§2 + §3 + §8 + §9 均已收口/通过（收口结果见下方「已收口」索引），
> §6 lost=1 已从跟踪列表移除（19 次串行零复现、无定向手段，守卫 `concurrent_feed_slave_test.go` 保留）。
>
> **当前未完成项**：
>
> - **`scripts/remote-nightly-soak.sh` 尚未在 2.16 实跑验证**：只在 1.251（aarch64）验证通过
>   （rsync + 后台启动 + 日志越过 banner 进入 BUILDING）；2.16 恢复后跑一次即可（纯手动，不配 cron）。
> - **sorted set 审核保留 3 项修复计划（2026-12-20 决策，ZS-23 采用方案 A 统一存储）**：详见下节「sorted set 审核保留项修复计划」。
>
> **已知观察项（非阻塞，不属发版门禁）**：
>
> - **`TestClusterFailover` 在 `-count=10` 连续压测下的 mesh flake**：单次运行与 `--full` 均通过
>   （`-race` 无竞态）；仅在同一进程快速重跑 10 次时约 3/10 次在 15s 等待内未形成 3 节点 mesh
>   （上轮节点 bus 端口复用导致一次性 `CLUSTER MEET` 连接失败后不重试）。如需彻底消除，可让
>   `ClusterBus.Connect` 连接失败重试，或 mesh 等待时补发一次 `CLUSTER MEET`。
> - **PGO**：需生产代表性 profile + 基准对比，暂缓（记在 `.modernize`）。
> - **测试行长/多参调用的视觉列宽**：`cmd/scale-data-filler/main.go:95`、`internal/store/set.go:259,320`
>   按 CJK 宽度 2 折算 124–127 列（字符/字节数 ≤120），可选再断行。
>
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

## sorted set 审核保留项修复计划（2026-12-20）

> 来源：`docs/audits/zset-code-audit-2026-12-19.md` 的 ZS-23 / ZS-26 / ZS-27。
> **决策：ZS-23 采用方案 A（统一存储模型，GEO 键 = zset，geo:* 前缀退役）**，不再是「保留偏差」。
> 顺序：**阶段 1–3（低风险，独立 PR）→ 阶段 4（ZS-23 存储重构，独立 PR + 迁移/回滚演练）**。
> 每阶段验收基线：`gofmt`/`go vet`/`go fix -diff`/`golangci-lint`（prod+test）0 issues、
> `go tool govulncheck ./...` 无漏洞、本地 `-short` 全包 ok、远程 `-race`（受影响包）全绿。

### 阶段 1 — ZS-26：`matchPattern` 全族 Redis `stringmatchlen` 对齐（P2，0.5–1 天）

- **范围**：`internal/store/scan.go:159 matchPattern`（当前只支持 `*`/`?`/字面量 rune DP，不支持 `[abc]`/`[^a]`/`[a-c]`/`\` 转义/`\xhh`）。共用方：`SCAN`、`HSCAN`（`hash.go:1100`）、`SSCAN`（`set.go:1144`）、`ZSCAN`（`zscan_rand.go:55`）、`PUBSUB` 模式（`pubsub.go:330,438,452`）。**PUBSUB 语义需单独确认 Redis 是否共用同一 glob 规则后再纳入**。
- **实施**：按 Redis `util.c stringmatchlen` 实现字节级匹配（大小写敏感、支持 `[]`/`[^]`/range、`\` 转义含 `\xhh`、未闭合 `[` 按字面量）；保留 `pattern == "*"` 快路径。
- **测试**：`internal/store/scan_match_test.go` 表驱动差分用例（`a?c`、`a\*c`、`\[`、`\xhh`、`[abc]`、`[^a]`、`[a-c]`、未闭合 `[`、空模式、UTF-8、pattern 含 NUL）；对同一组成员名跑 `SCAN/HSCAN/SSCAN/ZSCAN MATCH` 断言一致。
- **验收**：新增用例与 Redis 8.2.1 行为一致（本地差分脚本 `/tmp/zset_probe*` 补充 MATCH 用例）；不改变 `ZSCAN COUNT` 分页语义（hint，非硬保证）。

### 阶段 2 — ZS-27a：rank cache 代际化 + 有界淘汰（P1，1 天）

- **范围**：`internal/store/zset_rank_cache.go`、`internal/store/define.go:83-90 zsetRankCache{mu,dirty,members,scores}`。
- **实施**：
  - 新增 `epoch uint64`（store 侧单调递增，每次 zset 写 +1）；`zsetRankCache` 保存 `builtEpoch`，`getZSetRank` 重建时持 `c.mu.Lock` 二次检查「当前 epoch 是否仍等于开始重建时的 epoch」，不等则重新扫描（消除并发重建/淘汰窗口，避免读旧 cache 做无用重建）。
  - `markZSetDirty` 不再 `delete` map 项（避免读者持旧指针重建）；改为置 `dirty` + 记录 epoch。缓存数量仍上限 128，淘汰时清 `members/scores` 释放内存并保留条目（避免「写过一次就永久驻留」与直接 delete 的竞态）。
  - 不改变 ZRANK/ZREVRANK 结果语义（只保证「读到的是某次一致重建结果」，与 Redis 一致，无需跨命令强一致）。
- **测试**：并发压测（多 goroutine `ZADD`/`ZREM` 与 `ZRANK` 交错，`-race` + rank 结果与全量扫描对比）；`BenchmarkZRankWriteHeavy` 对比改前/改后重建次数与耗时。
- **验收**：远程 `-race ./internal/store/...` 全绿；无重复重建导致的 rank 错误。

### 阶段 3 — ZS-27b：`ZPOPMIN/ZPOPMAX/ZMPOP` 批量 meta 写（P1，0.5 天）

- **范围**：`internal/store/zpop.go`（`ZPopMax`/`ZPopMin` 逐成员 `zRemMemberInTxn`，同一事务内 meta 读写 N 次）。
- **实施**：一次读 meta（count/version/TTL）→ 循环只做「读旧 index key → 删旧 index → 删 data」→ 循环末一次性 `setEntryPreserveTTL(meta)`（count -= 实际删除数，version++），保留 TTL 与 `zsetAliveInTxn` 语义；空结果不建 meta；`zRemMemberInTxn` 保留给 `ZREM` 单成员用。
- **测试**：`BenchmarkZPopMaxCount{1,100,1000}`（对比改前/改后 Badger 写次数与耗时）；正确性断言「count=N 后 meta count/version 正确、TTL 保留、BZPOPMIN/MAX 唤醒」。
- **验收**：现有 `TestZPopMaxMin`/`BZPOP` 集成测试通过；写放大随 N 线性下降为常数 meta 写。

### 阶段 4 — ZS-23 方案 A：GEO 统一为 zset 存储（P1，3–5 天，独立 PR）

**目标**：废弃 `KeyTypeGeo` 与 `geo:` 前缀；GEO 键的 `TYPE_` = `sortedset`，score = 52-bit geohash（与 Redis 相同）；所有 Z* 命令（含 `ZADD/ZREM/ZINCRBY/ZRANGESTORE/ZPOP*/BZPOP*`）可直接作用于 GEO 键；GEO 专用命令从 `zset:` 索引派生坐标。

#### 4.1 写入路径

- `GeoAddWithOptions` 重写为 `zAddMembersInTxnOpts` 封装（`internal/store/zadd_zrem.go:131`），score = `float64(encodeGeoHash(lat,lon))`；同一事务写 `zset:<k>:data|index|meta` 与 `TYPE_=sortedset`；保留 NX/XX/CH 语义、propagate 命令仍为 `GEOADD`（从侧重放走同一入口）。
- 删除 `geoaddEnsureType`（`geospatial.go:1380-1403`）中的 `KeyTypeGeo` 写入；GEO 入口类型校验改为 `checkKeyType(txn,key,KeyTypeSortedSet)`。
- **语义声明**（写入 `docs/dev/compatibility.md`）：`GEOADD` 后再 `ZADD` 会用新 score 替代 geohash，后续 `GEOPOS` 可能返回空或按普通 score 解码（与 Redis 一致）；这是兼容预期行为。

#### 4.2 读取路径

- `geoAllPositionsInTxn`/`GeoPos`/`GeoHash`/`GeoDist`/`GeoSearch` 改读 `zset:<k>:index:*`（或复用 `zReadZSetMembersInTxn`），score → `DecodeGeoHash`；`GEOSEARCH` 的边界 range 沿用现有实现（当前已扫 zset index）。
- 删除 `geo:` 专用读（`geoIndexKey`/`geoKey`/`geoHashToCoordKey` 只保留给迁移用）。

#### 4.3 删除 / RENAME / DUMP / RESTORE / RDB / TTL

- `DEL`：GEO 键走 `zSetDelInTxn`（完整 `zset:` 前缀），不再走 geo 前缀分支。
- `RENAME`/`COPY`（`internal/store/rename.go:138,253,587`）、`DUMP/RESTORE`（`dump_restore.go:364,514`）、RDB（`internal/replication/rdb.go:106,598,657`）移除 `KeyTypeGeo` 分支，统一 zset。
- TTL：GEO 键的 TTL 与 zset 一样挂在 `TYPE_`/meta（`setEntryPreserveTTL` 已支持），不再有 `geo:meta` TTL。

#### 4.4 历史数据惰性迁移（必须，不能丢数据）

- 新增 `migrateLegacyGeoInTxn(txn,key)`：当 `TYPE_` 仍为 `GEOHASH` 或发现 `geo:` 前缀键时，在同一事务内把 `geo:meta/index` 转换到 `zset:` 布局（score = 现有 geohash），写 `TYPE_=sortedset`，删除 `geo:*` 键，然后按 zset 处理。
- 触发点：GEO 命令与 Z* 命令入口（`checkLiveKeyType` 之前）各调用一次；默认**惰性**（不做启动全量扫描，避免 OOM）；可选后台迁移开关后续再议。
- **回滚**：迁移可逆（zset score 即 geohash，可重建 geo 索引），但**版本回滚**需旧二进制重新启用 GEOHASH 读取 → 发版前必须演练：部署新版 → 触发迁移 → 回滚 `.prev` → 验证 GEO/Z* 仍可读。

#### 4.5 测试与发布

- 单元：`TestGeoAddUsesZSetLayout`、`TestZCommandsOnGeoKey`（ZCARD/ZRANGE/ZSCORE/ZADD/ZREM/ZINCRBY/ZRANGESTORE/ZPOPMIN/MAX）、`TestLegacyGeoMigration`（构造旧 `geo:` 键 → 读/写后迁移 → 断言坐标与 Z* 结果）。
- 集成：GEO/Z* 交叉差分（Redis 8.2.1）、RDB 往返（含 GEO 键）、`--full` 全量（恢复 `testing.Short()` 跳过的 GEO/复制用例）。
- 发布：单独 PR；合并后先在 2.16 部署并做 GEO/Z* 交叉验证 + 迁移/回滚演练，再考虑 118 与发版（v8.63.0 或更高）。

#### 4.6 风险与工作量

| 风险 | 说明 | 缓解 |
|---|---|---|
| 历史 GEO 数据 | 118/2.16 现存 geo 键 | 惰性迁移 + 迁移测试 + 回滚演练 |
| RDB/DUMP 兼容 | 旧 RDB 中 GEOHASH 类型字节 | 读取时识别并转 zset；写出统一 zset |
| GEOSEARCH 精度 | geohash→坐标边界 | 复用现有 `geoHashToBoundingBox` + 与 Redis 差分 |
| 复制重放 | 从侧 `GEOADD` 重放 | propagate 保持 `GEOADD`，从侧走同一新入口；跑 `--full` 复制用例 |
| 写放大回归 | 统一后 GEOADD 不再双写 | 阶段 3 的批量 meta 优化同步受益 |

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
| **sorted set 审核（27 项，24 修复）+ 回归守卫** | 2026-12-19 | `docs/audits/zset-code-audit-2026-12-19.md`——`96c3e5c`（P0×6：zSetDelInTxn 前缀/ZINCRBY 类型/写保留 TTL/过期不可见+不复活/ZADD 重复成员与幽灵键/RDB-DUMP 精度；P1×16：ZRANGESTORE 原子化、LIMIT 语义、-0、ZMSCORE 形状、ZPOP 参数/RESP3、ZMPOP 形状、ZRANK WITHSCORE、ZSCAN 游标/分页、FormatRedisDouble、ZINCRBY 唤醒、NaN 聚合、lex 校验、错误文案；新增 store/server/proto/rdb 回归；保留 ZS-23/26/27 记入上方观察项）；远程 `-race` store/server/proto/replication/cmd/boltDB 全绿（remote-rc=0）；lint/govulncheck 0 issues |
| **v8.62.0 发版 + 部署 118/2.16（测试套件加固 + otel 可达漏洞修复 + 现代化/风格收口）** | 2026-12-16 | `CHANGELOG.md` v8.62.0——`68bce3b`（测试加固 P0/P1/P2）+ `9aca1c7` tag v8.62.0（附注 tag）——发版门禁全绿（本地 lint/thelper/`go fix -diff` 0 issues + 远程 `--full` 全绿 + govulncheck 0 漏洞）；GHA CI/CD + Docker Build 绿（release 资产在 GitHub）；部署 118 `/usr/local/bin/bolt`、2.16 `/usr/local/bin/boltDB`（Go 1.27.5 交叉编译，`boltdb-8.62.0 / 9aca1c7 / go1.27.5`，PING/DBSIZE 57/657/SET-GET-DEL 验证通过，`.prev` 保留为回滚点） |
