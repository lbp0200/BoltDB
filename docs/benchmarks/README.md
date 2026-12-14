# Benchmark Baselines

This directory stores benchmark baseline data used by `scripts/guard_bench.sh` for performance regression detection.

## Files

| File | Source Package | Benchmarks | Baseline Frequency |
|------|---------------|------------|--------------------|
| `bench_baseline_proto.txt` | `internal/proto` | RESP protocol parsing | Update on protocol changes |
| `bench_baseline_store.txt` | `internal/store` | String (Set/Get/MGet), ZSet (ZAdd/ZRange/ZRank at 100/1K/10K; 100K excluded from CI guard, run manually) | Update on storage engine changes |
| `bench_baseline_server.txt` | `internal/server` | Command execution (PING/SET/GET/INCR/DEL/MGET/Pipeline), ParseScore, ResponseTypes | Update on handler dispatch changes |

## Updating Baselines

Baselines are cached in `testdata/` and referenced by `guard_bench.sh`. Update after intentional performance changes:

```bash
# Update all baselines
./scripts/guard_bench.sh --update          # proto
./scripts/guard_bench.sh --store --update   # store
./scripts/guard_bench.sh --server --update  # server
```

## Regression Guard

The `guard_bench.sh` script compares current benchmark results against the cached baseline using `benchstat`. It fails if any benchmark regresses more than 10% (configurable via `GUARD_THRESHOLD`). Run it manually (e.g. before a release); GitHub Actions no longer runs tests/benchmarks.

Baselines are copied here from `testdata/` for documentation and version tracking. The authoritative copies live in `testdata/` (referenced by `guard_bench.sh`).

## Badger 参数扫描（2026-12-15，1.251）

基准：`BenchmarkStringSet` / `BenchmarkStringGet` / `BenchmarkZAdd_1K` / `BenchmarkZRange_1K`（`-benchtime=500ms -count=3`，aarch64 Linux）。

| 变体 | StringSet | StringGet | ZAdd_1K | ZRange_1K |
|------|-----------|-----------|---------|-----------|
| base（NumMemtables=7, BlockCache=128MB, IndexCache=100MB, ZSTD） | 38.7µs | 6.48µs | 64.6µs | 528µs |
| NumMemtables=3 | 37.9µs（−2%） | 6.02µs（−7%） | 62.8µs（−3%） | 531µs（+1%） |
| Badger 默认缓存（BlockCache=256MB, IndexCache=0） | 38.7µs（0%） | 6.06µs（−6%） | 63.7µs（−1%） | 525µs（−1%） |
| Compression=Snappy（=1） | 38.1µs（−2%） | 6.91µs（+7%） | 63.2µs（−2%） | 530µs（0%） |

结论：单组差异均在噪声量级（±5–7%），无明确胜出者 → **保持现默认值**。大数
据集/混合负载（`BenchmarkZAdd_100K` + soak）的扫描未做，如需改参数以那份数据为准。