# Soak 特性启用与判据加固方案（R1 补充工作包）

> 日期：2026-12-26　状态：**P0-A/P0-B/P0-C 已实现，feature smoke 与发版 feature soak（1h+15m+30m）PASS**
> 验证记录：`docs/audits/soak-feature-profile-2026-12-26.md`。
> 触发：对 `scripts/run_nightly_soak.sh` 的评审指出——基础 soak 能覆盖存储/复制/生命周期稳定性，
> 但没有启用 C1/C2/C3 特性，且默认 `TestSoakReplication` 非严格数据集比对、停服清理不完整、
> chaos 随机性与监控判据存在盲区。
> 本方案**不改变现有 B/C/D 的「基础稳定性」含义**；新增独立 feature profile 与发版判据。

## 1. 目标与非目标

### 目标

1. 让发版验证显式启用 CLIENT TRACKING、maxmemory/淘汰、maxmemory-clients、save 自动 BGSAVE，
   证明它们在持续负载/复制重连/快照/关闭下不会引入正确性或稳定性回归。
2. 让“PASS”含义可审计：默认 soak 是基础稳定性；feature profile 明确哪些特性开启、哪些判据严格。
3. 让复制正确性可判死：发版 profile 强制收敛等待失败、全量 key 集 + 值比对，不接受
   默认 2000 采样/非严格日志差异。
4. 让泄漏结论可信：正确执行 listener/replication/handler/backup/db 关闭顺序，停采样后再比 goroutine。
5. chaos 可复现、阶段覆盖可枚举，报告包含 seed、时间线、实际版本/配置/特性开关。

### 非目标

- 不重写 nightly 脚本、不改变历史报告口径、不新增 AOF/LFU/多 DB/HNSW/PGO。
- 不把 feature profile 变成所有命令族的兼容性测试（那部分已有差分/RESP/三客户端套件）。
- 不用随机长时运行替代定向回归（复制三件套、shutdown、RESP shape 仍单独跑）。

## 2. 分工作包

### P0-A：基础清理与严格判据（小，先做）

**改动点**：
- `setupSoakReplication.cleanup` 增加 `StopSlaveReplication`（如已启动）→ 关 listener/client →
  `masterHandler.Shutdown()` / `slaveHandler.Shutdown()` → `backup.Wait()` → DB.Close；
  不再只 Close 资源而绕过 Handler 的连接/goroutine 收束（对齐 `AGENTS.md` shutdown invariant）。
- `TestSoakReplication` 支持 `SOAK_REPL_STRICT_CONVERGENCE=1`：
  `waitReplicationConvergence` 返回 false 时 `t.Errorf`（不再仅 Log warning）。
- `TestSoakReplication` 支持 `SOAK_REPL_FULL_COMPARE=1`：
  `compareDatasets` 不限制 2000 采样，改为全部 common keys；`strict` 必须强制 value/type/missing/extra 全判死。
- `TestSoakReplicationShortStrict` 同样使用正确 cleanup，并保留严格全量比对。
- `runSoakReplLifecycle` 增加 seed 记录：`SOAK_REPL_SEED` 固定 seed（默认 time.Now().UnixNano()），
  日志打印 seed 与 chaos 事件序号/时间；区分 `GET error` / `value mismatch` / `timeout`，
  发版 profile 对 timeout 也判死，不把 pending 当通过。
- `cluster` 健康评分在未采集 cluster 信息时不应声称“集群已验证”：报告新增 `cluster_scope`（
  `standalone|cluster|not-collected`）；无 cluster 数据时 cluster health 标 `not-collected`，
  不改写 Overall 算法，只让报告明确含义。
- 清理未使用/易误读字段：`GoroutineDeltaFailWindows/GoroutineDeltaWarnWindows/MonotonicWarnRatio`
  标 deprecated 注释或移出实际判据说明，不再让人以为仍生效。

**pre-fix 判别**：
- 注入假收敛失败场景（从节点停写）必须使 `STRICT_CONVERGENCE=1` 红、默认旧行为不因此变严格；
- 超过 2000 keys 的数据集在 full compare 下比较数量等于 common keys 数；
- 用泄漏型 fake handler/goroutine 验证新 cleanup 能收束，原 cleanup 存在残留；
- lifecycle 用固定 seed 记录同一事件序列（结果可复现）。

### P0-B：feature-enabled profile（中，发版前必跑）

新增独立 fixture/入口（建议 `cmd/integration/soak_feature_test.go` 或 `soak_profile.go`），
**不修改默认 `TestSoak`/`TestSoakReplication` 的默认参数语义**：

| 特性 | 启用方式与负载 |
|---|---|
| CLIENT TRACKING | 多组真实 RESP3 连接：`TRACKING ON`（读追踪）+ `BCAST PREFIX soak:*` + `OPTIN CACHING YES`；写者持续 SET/DEL/EXPIRE，客户端持续 GET/断线重连；断言 push key 集包含实际写 key、flush null、TTL 自然过期失效、无丢失通知 |
| maxmemory | `maxmemory-policy=allkeys-lru`（并发验证 `volatile-ttl` 可选）、`maxmemory-samples=5`；通过 `used_memory` 基线压到使淘汰持续发生但可服务，不能简单 `maxmemory=1` 造成全 OOM 空转 |
| maxmemory-clients | 启用 `maxmemory-clients=1mb`（或按底噪计算），大 MULTI 排队/大响应客户端与大追踪结构交错，断言最大内存客户端断连、普通连接可 PING、`evicted_clients` 递增、NO-EVICT 连接不被驱逐 |
| save 自动 BGSAVE | `save = "1 1"`（1s/1 change）启动 runtime config；断言周期性 `rdb_saves` 增长、RDB 文件落盘、dirty 基线不清错并发写、失败注入后 5s 重试（小型 fixture 可缩短 retry） |
| 复制 | 主从同时启用淘汰（策略只主节点触发）+ tracking；断言主节点 `evicted_keys>0`、副本 key 集一致、副本 `evicted_keys=0`、DEL 经复制传播、无回环/FULLRESYNC 风暴；副本 tracking 客户端收到主节点 apply/TTL 失效 |
| 关闭 | 关闭前停在途 BGSAVE/淘汰/驱逐状态，执行 listener→replication→handler→backup→DB，等待在途保存，断言无 goroutine 泄漏、无 DB close 后访问 |

**参数建议**：
- smoke：standalone 3m + replication 2m + strict 1m，验证 fixture/断言本身；
- 发版 feature soak：standalone **1–2h** + short-strict **15m** + replication **30m**；
- 资源压力选项：SOAK_FEATURE_CLIENTS=50、SOAK_FEATURE_MAXMEMORY=auto（按 INFO used_memory 压至约 70–85%）、
  SOAK_FEATURE_SAVE="1 1"、SOAK_FEATURE_CLIENT_MEM="1mb"、SOAK_REPL_SEED 固定值记录。
- 禁止把 maxmemory 设到当前 Alloc 底噪以下，避免“所有写都 OOM”形成空转测试。

### P0-C：脚本/报告/清理与版本证据（小-中）

- 新脚本入口（建议 `scripts/run_feature_soak.sh`，保留 `run_nightly_soak.sh` 兼容）：
  显式参数 `--profile feature|basic`（或只提供 feature 脚本），输出 `profile`、`features`、`seed`、
  实际 `server.Version`（由 INFO/build ldflags 读取，不依赖 rsync 后的 `.git`）、
  `strict_dataset_comparison=full`、`strict_convergence=on`、样本数、清理状态、真实退出码。
- 每阶段独立 data/test-bin/report 路径，避免与其他 soak 并行覆盖；长时统一 `setsid nohup`。
- 失败时保留完整阶段日志/seed/最后 100 行上下文；成功后保留 report/summary/jsonl，
  清掉 `.test` 二进制与 Badger 临时数据、临时启动脚本（不全局 `pkill`、不清别的项目目录）。
- 全量 feature soak 使用合适的 timeout 上限（如 standalone 2h 给 3h timeout），防脚本比测试早死。
- 文档在 summary 首页区分「基础 soak」与「feature profile」，禁止把默认非严格复制对比写成
  “严格一致性已验证”。

## 3. 验证阶梯

1. **P0-A 定向测试**（pre-fix 红 → post-fix 绿）：cleanup、full compare、strict convergence、
   seed/timeout 判据、cluster scope；`internal/monitor` 与相关 integration 全包 `-race`。
2. **P0-B feature smoke**：standalone 3m + strict 1m + replication 2m，必须全部通过；
   验证淘汰确实发生、自动保存确实发生、tracking 推送确实收到、客户端驱逐确实发生，
   不允许“负载开着但特性没有实际触发”的假 PASS。
3. **P0-C 定向回归**：复制三件套 + shutdown + tracking/maxmemory/save 相关 Go 测试；
   三语言套件保持全绿（若改 RESP/清理逻辑则必须重跑）。
4. **发版 feature soak**：1–2h standalone + 15m short-strict + 30m replication，PASS 后再进入
   C=12h 基础 soak / D=8h（是否 feature 版由剩余窗口决定；至少保留一份 feature PASS）。
5. **最终发版门禁**：最新代码全量 `-race -p=1` + 静态门禁 + govulncheck + feature soak 记录
   + B/C/D 报告，全部就绪后 tag/GHA/双机部署巡检。

## 4. 时间安排（36h 窗口内）

- B（当前基础 soak）继续，完成后先 P0-A/P0-B/P0-C 的实现 + smoke；
- 预计实现+smoke 约 1–2h（不含失败修复），随后 feature soak 1–2h；
- C/D 仍按计划，若时间不够可缩短 D，但不能压缩 feature 触发断言、修复与部署巡检。

## 5. 交付物

- `cmd/integration/` feature fixture + P0-A/P0-B 测试；
- `scripts/run_feature_soak.sh`（或独立 profile 入口）与报告字段；
- `docs/audits/soak-feature-profile-<date>.md`（实测/验证记录）；
- `docs/plans/TODO.md` 与 `docs/plans/remaining-roadmap.md` 更新；
- `docs/replication/verification.md`、`docs/nightly-soak-prompt.md`、`AGENTS.md` 说明基础 vs feature 边界与运行方式。

## 6. 声明边界

- feature profile 只验证 C1/C2/C3 及其与复制/关闭/背压的组合，不替代所有命令族差分。
- maxmemory 的 Alloc 口径/近似 LRU/近似客户端内存仍是声明偏差，不把采样压力当精确 Redis 行为对照。
- 不把随机 chaos 当形式化证明；记录 seed、固定关键阶段覆盖，并保留定向回归。
- 新脚本必须避免“配置未启用/未触发”造成假 PASS，触发断言本身是门禁的一部分。
