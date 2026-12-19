# Backpressure (Write Throttling)

BoltDB implements write throttling to prevent L0 compaction from spiraling under heavy write load.

## Mechanism

- `retryUpdate` checks L0 score before each write, using `BotreonStore.preWriteCheck()`
- Soft threshold (default 8.0): delay proportional to score, max 1s (`MaxPreDelay`)
- Hard threshold (default 20.0): reject writes with an error (`write rejected: L0 score ... exceeds hard threshold ...`)
- Global semaphore (`writeSlot`) limits concurrent `retryUpdate` goroutines (default 50)
- L0 score is read from BadgerDB levels and cached for 100ms (`l0CacheInterval`)

## Threshold Interpretation

| L0 Score | Behavior |
|----------|----------|
| 1–5 | Normal |
| 5–10 | Mild pre-delay |
| 10–20 | Significant delay |
| >20 | Writes rejected |

## Metrics

Exported per store via `(*BotreonStore).GetRetryMetrics()`:

- `ActiveRetries` — concurrent retry goroutines
- `TotalRetries` — cumulative retry count
- `WritesBlocked` — writes blocked waiting for a write slot
- `L0Rejected` — writes rejected by hard threshold
- `L0Delayed` — writes delayed by soft threshold
- `Conflicts` — BadgerDB transaction conflicts retried
- `LastL0Score` — most recently cached L0 score
- `SlowWrite10ms` / `SlowWrite50ms` / `SlowWrite100ms` — slow `db.Update` attempt buckets

## Configuration

```go
// Per-store method (not a package-level function).
db.SetBackpressureConfig(store.BackpressureConfig{
    Enabled:             true,
    MaxConcurrentWrites: 50,
    L0SoftThreshold:     8.0,
    L0HardThreshold:     20.0,
    MaxPreDelay:         time.Second,
})
```

Defaults come from `store.DefaultBackpressureConfig()`. `GetBackpressureConfig()` returns the
current values.

## Related

- `internal/store/backpressure.go` — implementation
- `internal/store/define.go` — `SetBackpressureConfig` / `GetBackpressureConfig`
- `docs/failures/l0-collapse.md` — failure mode analysis
- `docs/monitoring.md` — Prometheus metrics for backpressure events
