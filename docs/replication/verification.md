# Replication Verification

Replication correctness verification is split into three tiers to keep
lifecycle/offset correctness separate from long-run stability analysis
(the former duplicate-window boundary is now closed — Issue #3).

## Tier 1: Short Strict Soak (5-15m)

```bash
SOAK_REPL_DURATION=10m go test -race -timeout 15m ./cmd/integration/ \
  -run TestSoakReplicationShortStrict
```

| Property | Value |
|----------|-------|
| Strict equality | ON (`t.Errorf` on any divergence) |
| Focus | Reconnect lifecycle, PSYNC CONTINUE gap-fill, deterministic command replay (SPOP, XADD, EXPIRE), offset correctness under chaos |
| Writers | 4-8 goroutines, moderate throughput |
| Lifecycle chaos | Aggressive (30% tick chance, random partitions) |
| Pass criteria | Zero structural corruption, bounded goroutine delta, strict dataset match |
| When to run | After any replication, PSYNC, or handler change |

## Tier 2: Long Non-Strict Soak (6h / overnight)

```bash
SOAK_REPL_DURATION=6h SOAK_REPL_WRITERS=4 go test -race -timeout 7h \
  ./cmd/integration/ -run TestSoakReplication
```

| Property | Value |
|----------|-------|
| Strict equality | OFF by default (informational); use `SOAK_REPL_STRICT_EQUALITY=1` for strict check (now meaningful — zero window) |
| Focus | L0 score trajectory, retry semaphore bounds, goroutine plateau, reconnect stability, health score, basin analysis, cross-run evolution |
| Writers | 4 goroutines, sustained throughput |
| Lifecycle chaos | Moderate (reduced to prevent FULLRESYNC thrash) |
| Pass criteria | Degradation invariants hold (see below), health score stable, no regime shift |
| When to run | Nightly CI soak pipeline, pre-release stability validation |

## Tier 3: Duplicate-Window Regression (30-60s) — now zero-window

```bash
go test -race -timeout 60s ./cmd/integration/regressions/ \
  -run TestRegressionDuplicateWindowMeasurement
```

| Property | Value |
|----------|-------|
| Purpose | Assert zero duplicate window (linearizable FULLRESYNC) |
| Mechanism | High-concurrency writers + forced FULLRESYNC → post-convergence delta |
| Pass criteria | INCR gap == 0, LPUSH duplicate ratio == 0%, ZSET/HSET exact match |
| When to run | CI on every replication change |

### Why Three Tiers

The dual-timeline architecture (Badger MVCC snapshot vs replication offset) is
now **linearized** by `store.snapshotMu` (Issue #3): FULLRESYNC holds a write
lock across offset capture + `View`, while normal writes hold a read lock via
`retryUpdate`. The former duplicate window is closed; the three tiers now
separate lifecycle/offset correctness from long-run stability analysis:

- **Tier 1/3:** strict equality (`t.Errorf` on any divergence)
- **Tier 2:** degradation invariants (L0, backpressure, goroutine, compaction)

## Regression Tests

```bash
# 在 118 工作区执行；完整 regressions 历史约 1000s，600s 预算不足。
go test -race -timeout 1800s -p=1 ./cmd/integration/regressions/...
```

完整 `cmd/integration` 使用 1800s 预算并在 118 远端 detach；2026-12-27 最终
验证为 1089.226s PASS。短超时可辅助定向诊断，但不能作为全包通过/失败结论。

Key replication regression tests:

| Test | What it verifies |
|------|-----------------|
| `TestRegressionSnapshotFullresyncOffset` | FULLRESYNC convergence probe (offset catch-up); not a certificate of Issue #3 |
| `TestRegressionPsyncReconnectNoLoss` | Zero data loss after PSYNC CONTINUE + FULLRESYNC cycles |
| `TestRegressionDuplicateWindowMeasurement` | INCR/LIST multiset probe + send_drop/apply_skip; Issue #3 window is proven separately by `TestFullresyncBoundary_CommittedButUnpropagatedWrite` |

## Degradation Invariants

These invariants are checked by `PressureMonitor.CheckDegradation()` in soak tests.
Violation means replication entered a positive-feedback collapse:

- **FULLRESYNC frequency must not continuously increase** — Reconnect count
  must be below `MaxReconnectCount`. Escalating reconnects mean replication
  is thrashing.
- **Replication lag must converge** — After a disconnect spike,
  `master_repl_offset - slave_repl_offset` must converge to near zero.
  Persistent divergence = unrecoverable degradation.

## Nightly Pipeline (Replication)

The nightly soak pipeline includes 30 minutes of replication soak. GitHub Actions 的定时 soak 已移除（GHA 不再跑定期测试）。
**所有 Go 测试与 soak 固定在 118 编译容器（`ssh -p 2222 -i ~/.ssh/id_rsa root@10.1.4.118`），
2.16 只部署、绝不运行测试**（当前 2026-12-22+ 规则；不要直接调用默认探测 2.16 的
`remote-nightly-soak.sh`/`remote-test.sh`/`release-check.sh`）。

```bash
# 在 118 工作区运行（rsync 源码、按 AGENTS 清理残留后）
./scripts/run_nightly_soak.sh

# Quick smoke (10min + 5min)
SOAK_DURATION=10m SOAK_REPL_DURATION=5m ./scripts/run_nightly_soak.sh

# 长时运行必须 detach（setsid nohup）；产物目录 /tmp/bolt-nightly
#（standalone / replication summary + jsonl，按本次 SOAK_* 环境变量配置）。
```

Replication-specific artifacts:

```
/tmp/bolt-nightly/
├── jsonl/
│   └── soak-{timestamp}.jsonl              # Raw timeline
├── report/
│   ├── history/
│   │   └── replication-{date}-{time}.json  # Cross-run evolution archive
│   ├── replication-summary.json            # Last run summary
│   ├── replication-report.md               # Markdown report
│   └── replication-evolution.md            # Cross-run trend (≥2 runs)
```

Evolution analysis:

```bash
# Full report
go run ./cmd/evolution/ -dir=/tmp/bolt-nightly/report

# Specific prefix
go run ./cmd/evolution/ -dir=/tmp/bolt-nightly/report -prefix=replication

# JSON gate result (CI consumption)
go run ./cmd/evolution/ -dir=/tmp/bolt-nightly/report -json

# Drift report (last run vs trailing 3-run avg)
go run ./cmd/evolution/ -dir=/tmp/bolt-nightly/report -drift
```

Signals to watch in evolution reports:

| Signal | What it means |
|--------|---------------|
| Drift delta > 0.05 in health or basin depth | Drift detected |
| healthy→stressed→degraded basin | Regime shift ⚠️ |
| >50% runs show limit cycle | Oscillation degrading |
| Permanent basin type change | Regime shift warning |
| Recovery capability declining | Escalating degradation |

## Feature-enabled Soak (C1/C2/C3)

基础 nightly 与 feature profile 分离：前者验证默认配置的存储/复制稳定性，后者显式启用
RESP3 tracking、maxmemory 淘汰、maxmemory-clients 和自动 BGSAVE，并断言真实触发计数。

```bash
# 118 工作区；smoke：3m standalone + 1m short-strict + 2m replication
FEATURE_SOAK_ROOT=/root/soak/BoltDB-feature-smoke \
FEATURE_STANDALONE_DURATION=3m SOAK_REPL_SHORT_DURATION=1m FEATURE_REPLICATION_DURATION=2m \
FEATURE_SOAK_CLIENTS=10 FEATURE_SOAK_SAVE='1 1' FEATURE_SOAK_CLIENT_MEM=200kb \
FEATURE_SOAK_MEMORY_HEADROOM_BYTES=67108864 SOAK_REPL_SEED=424242 \
./scripts/run_feature_soak.sh

# 发版 profile：1h + 15m + 30m（长时必须 setsid nohup detach）
FEATURE_SOAK_ROOT=/root/soak/BoltDB-feature-release ./scripts/run_feature_soak.sh
```

硬判据：无负载 OOM；tracking invalidation、`evicted_keys`、`evicted_clients`、自动
`rdb_saves`/RDB 文件、主从淘汰传播、真实 slave 断连恢复均必须出现；复制等待收敛并做
全量 key/type/value 比对；完整清理后才判 goroutine 泄漏。发版默认 `clients=2`、
headroom=`64MiB`。Feature 测试会先写入/清库 70k×1KB 预热 Badger memtable/缓存，再以
稳态 `used_memory + headroom` 设置 maxmemory：冷启动 `used + 128MiB≈317MB` 会低于稳态
基线（实测 GC 后 394–461MB），导致删光 key 仍超限并持续 OOM；热身后的限额避免该夹具
误判，BGSAVE/GC 瞬时分配仍会跨过限额触发真实淘汰。主从阶段在启动复制前分别本地热身，
控制面使用 30s 读超时，负载首个硬错误即取消（fail-fast）。负载 OOM 始终为硬失败。
失败保留全部日志与 seed，成功保留 summary/report/jsonl，仅清测试二进制和临时 Badger 数据。

`cluster_scope=not-collected` 表示未采集集群健康数据，不代表集群已验证。报告示例：
`118:/root/soak/BoltDB-feature-smoke-admit/summary.md`（2026-12-26，三阶段 PASS）。

## Failover Oscillation (Nightly)

The nightly pipeline runs `TestRegressionFailoverOscillation` as a
continue-on-error job:

```bash
INCLUDE_FAILOVER=1 ./scripts/run_nightly_soak.sh
```

- Output archived to `failover-oscillation-{timestamp}.log`
- Summary reports extract `OSCILLATION DETECTED` signal
- Scenario A: single failover + heal, Scenario B: chain failover
- Pass criteria: no post-convergence agreement drops, monotonic convergence
