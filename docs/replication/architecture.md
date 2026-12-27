# Replication Architecture

## Overview

BoltDB implements Redis-compatible master-replica replication using the PSYNC protocol.
A BoltDB instance can act as a replica of a Redis master (or another BoltDB master) via
`SLAVEOF` / `REPLICAOF`.

## Replication Log (ts domain)

Replication uses a **ts-domain feed** backed by BadgerDB, not an in-memory ring buffer.
The write path commits the *propagation log entry* in the same Badger transaction as
the data change:

```
REPLLOG_<8-byte big-endian ts> → RESP-encoded command
```

- Each write command gets a commit timestamp `ts` and writes `REPLLOG_<ts>` **in the
  same managed transaction** as the data change (log-in-commit, kvrocks-style).
- Key order = ts order, so a prefix scan drains in ts order.
- `ReplLogCurrentTS()` is the max log ts (master watermark);
  `GetMasterReplOffset()` returns that ts. Since 2026-12-27 the current watermark
  is cached in memory after the first storage read and advanced only after an actual
  REPLLOG/NOOP commit; `ClearAllData` invalidates it. This keeps ROLE/INFO from
  repeatedly reverse-iterating deleted log history without changing the ts domain.
- `ReplLogStartTS()` is the min log ts (range lower bound for PSYNC CONTINUE).
- `ReplLogDoneTS()` is the contiguous completed watermark (`tsSource.done`); the
  feed reader uses it as the read upper bound so in-flight ts values are never
  observed as a hole (`ReplLogEntriesRange(since, done)`).
- NOOP tombstones (`*1 NOOP`) occupy a ts when a write allocated a ts but produced
  no replayable frame (empty SPOP, aborted attempt) — feed ts continuity requires
  exactly one log key per allocated ts.

The propagation log is persisted in Badger and is **not trimmed** except by
FLUSHDB/FLUSHALL. This retired the old fixed-size backlog ring (A4 S2, `476d6d9`)
and therefore the wrap/`offset too old` FULLRESYNC failure mode.

### Dual-timeline note (historical)

Earlier versions had two independent timelines: Badger MVCC snapshot vs a
byte-offset backlog ring. That design is gone (feed-only, ts domain):
`PropagateCommand` now drives `FeedSlave`, which reads `REPLLOG_` entries and
sends them to each `Ready` slave. See the corrected snapshot-consistency note
below — the durable ordering invariant is:

```
store.Set() (badger commit, same txn as REPLLOG_<ts>)
```

Any write committed before a `ReplLogCurrentTS()` read is visible in the
snapshot; writes committed after are covered by the `REPLLOG_` log.

### What actually makes the snapshot consistent (corrected 2026-09-05)

The store runs BadgerDB in **managed mode** (`OpenManaged`, since S1-A2 `b9083a3`).
In that mode `db.View()` is *not* a point-in-time snapshot read: Badger's `View`
falls through to `NewTransactionAt(math.MaxUint64, false)` (badger v4.9.6
`txn.go:786-794`, whose own doc comment says "If View is used with managed
transactions, it would assume a read timestamp of MaxUint64"). A reader at
`readTs = MaxUint64` sees **each key's newest version at the moment the iterator
reaches that key**, so the row above ("MVCC snapshot") describes a timeline that the
RDB generator does not use, and `GenerateRDB` gets **zero isolation from MVCC**.

Consistency therefore rests entirely on one thing: the `snapshotMu` **write lock**,
held by the FULLRESYNC handler across `snapshotTS` capture → the whole RDB iteration
→ the flush (`replication_handler.go:64`). The matching read fence is taken in exactly
one place — `processRequest` (`handler_core.go:738-739`) around commit → Propagate.
Two consequences that are easy to get wrong:

- The direction that *is* safe: anything committed before the watermark read is
  visible (a MaxUint64 reader never misses committed data).
- The direction that is **not** protected by MVCC: any store write that reaches
  Badger without going through `processRequest` is unfenced and can land *in the
  middle* of the RDB iteration, yielding a torn snapshot (key A read before the
  write, key B after). Static scan on 2026-09-05 found no such concurrent writer
  (`NextStartup` runs only at startup — `cmd/boltDB/main.go:260`; no `h.Db.*` writes
  outside `*_commands.go`), so this is a **structural dependency, not an observed
  defect**. Whether a *fenced* writer's multi-key commit is published atomically to a
  MaxUint64 reader is unverified — tracked as the "torn RDB" candidate in
  `docs/plans/TODO.md` §6.

`GenerateRDBWithOffset`'s inline comment ("这是 View 内的一个时间点，不一定是 MVCC
快照的实际边界") was already honest about this; the prose above and the `AGENTS.md`
"GenerateRDB Invariants" line previously claimed the opposite.

## Handshake Sequence

When a BoltDB replica connects to a master:

```
PING                          → PONG
REPLCONF listening-port <p>   → OK
REPLCONF capa eof             → OK
REPLCONF capa psync2          → OK
PSYNC <replid> <offset>       → FULLRESYNC | CONTINUE
```

### PSYNC CONTINUE

`PSYNC <replid> <offset> [ts]` (the 3rd argument is the replica's `lastAppliedTS`;
old replicas omit it and use byte mode). The master replies `+CONTINUE <replid>` when
the replica's replid matches and its `ts` is within `[ReplLogStartTS(), ReplLogCurrentTS()]`;
otherwise it falls back to FULLRESYNC.

**Gap-fill mechanism:** `AddSlave` is followed by
`CatchUpAndEnableSlaveTS(slave, resumeTS)` which streams `[resumeTS+1, currentTS]`
from the `REPLLOG_` log via `FeedSlave`, then marks the slave `Ready`. All feed
sends for one slave serialize on a per-slave `feedMu` cursor (`feedSinceTS`) so
live push and catch-up cannot send the same ts range twice (the slave has **no**
ts-based dedup — apply executes unconditionally).

### PSYNC FULLRESYNC

If the replica has `ts == 0`, a different replid, or a ts outside the log
range, a FULLRESYNC is triggered:

```
+FULLRESYNC <replid> <offset> <snapshotTS>
<RDB binary data>
<REPLLOG_ entries from snapshotTS+1 to currentTS>
```

`snapshotTS` is this master's `ReplLogCurrentTS()` read *inside* the `snapshotMu`
write lock (same critical section as the RDB iteration) — the 4-field response is
backward-compatible: old peers read the 3rd field (offset) and ignore the 4th.

**snapshotOffset** is captured BEFORE `db.View()`, not after. This eliminates
the lost-write window that was present in earlier versions (see
[failure-modes.md](failure-modes.md)).

The `snapshotMu` write lock is held across **snapshotTS capture and RDB generation**
(not across the network send). `processRequest` writes are fenced during the whole
Badger `View` iteration: managed mode has no MVCC isolation, so the write lock is the
only source of snapshot consistency. Once the lock drops, concurrent writes commit
with `ts > snapshotTS` and append frames to the persistent `REPLLOG_` log in Badger;
`CatchUpAndEnableSlaveTS(snapshotTS)` then streams `[snapshotTS+1, currentTS]` to the
replica before live push takes over.

History: the lock used to be held through the RDB **send** because releasing it let
concurrent writes wrap the 1 MB backlog ring past `snapshotOffset` (`offset too old`
FULLRESYNC loop under load — `TestRegressionConcurrentFullresyncWriteStorm`). The
backlog ring was retired in S2 (TODO「已收口」索引——A4 阶段 2); the replication log is now persisted in
Badger (`REPLLOG_` keys) and is not trimmed except by FLUSHDB/FLUSHALL, so sending
without the lock no longer has a wrap/`offset too old` failure mode. A FLUSH during a
slow send can drop log frames and forces a clean FULLRESYNC retry.

If `CatchUpAndEnableSlaveTS` fails after the RDB (or `+CONTINUE`) is already
on the wire, the master must **not** write `-ERR` (the replica's `ReadRESP`
would desync on the extra error) and must **not** leave the slave installed.
Returning nil closes the TCP connection so the replica reconnects. The code
removes the slave (`RemoveSlave`) and returns `nil` so the connection is closed.

## Replication Log Range (was: Backlog)

There is no in-memory backlog ring anymore. The replication log lives in Badger
(`REPLLOG_` keys). A replica whose ts is below `ReplLogStartTS()` (e.g. the master
restarted with an empty log, or FLUSHDB cleared the log) gets a FULLRESYNC.

Key interactions:
- `FLUSHDB`/`FLUSHALL` clears the log → forcing a clean FULLRESYNC retry
- Long disconnections no longer exhaust a 1 MB ring; the log persists on disk
- FULLRESYNC under sustained write + reconnect cycling is tracked by soak
  invariants (see [failure-modes.md](failure-modes.md) and [verification.md](verification.md))

## Replica Watermark Tracking

The replica tracks two cursors:

- `lastAppliedTS` — the ts of the last `REPLLOG_` entry applied (primary cursor;
  sent as the 3rd `PSYNC` argument on reconnect and reported in `ACK`).
- `lastOffset` — a byte-offset shadow kept for wire compatibility with Redis-format
  peers; it may drift in feed mode and is not the resume truth.

**Commands NOT counted in the log (by either master or slave):**
- PING
- REPLCONF GETACK
- SELECT

These are excluded because the master only logs data-changing commands. Counting
them on the replica would drift the watermark and force spurious FULLRESYNCs.

After a FULLRESYNC, the replica's `lastAppliedTS`, `lastReplId` and `lastOffset`
are taken from the `+FULLRESYNC <replid> <offset> <snapshotTS>` response (the 4th
field), but are committed **only after the RDB payload has been loaded
successfully** (`applyFullResyncHeader`). Until then the previous cursors stay
in place: an RDB read/load failure therefore cannot leave a replica advertising
the unloaded snapshot's ts (which would let a reconnect CONTINUE past the whole
snapshot).

## RDB Snapshot (GenerateRDB)

RDB generation for FULLRESYNC follows these invariants:

- The caller holds the `snapshotMu` write lock across the WHOLE RDB iteration
  (FULLRESYNC: `SnapshotMuLock` across snapshotTS capture + `GenerateRDB`; BGSAVE /
  `RDBBackupManager.Backup` / `BackupWithCompression`: `SnapshotMuLock` across
  `GenerateRDBToWriter`/`GenerateRDB`). Without the write fence concurrent write or
  eviction-delete (RLocked) tears the snapshot (observed BGSAVE `Key not found`).

- All reads happen in a single `db.View` transaction → consistent point-in-time snapshot
  *(managed mode: the View reads at `MaxUint64`, so this property is provided by the
  `snapshotMu` write lock, **not** by MVCC — see
  [What actually makes the snapshot consistent](#what-actually-makes-the-snapshot-consistent-corrected-2026-09-05))*
- `PrefetchValues: false` on the TYPE_ iterator → no prefetch memory pressure
- Value keys and list/hash/set/zset data are read with explicit `txn.Get()` /
  sub-iterators from the same transaction
- TOCTOU eliminated: TYPE_ record and corresponding value data are never read
  in separate transactions
- List last node may lack `:next` key; `readListInTxn` handles `ErrKeyNotFound`
  gracefully (break iteration)

### Stream RDB (consumer groups)

`WriteStreamKeyValue` uses RDB type **15** and encodes stream **entries plus**
consumer groups, consumers, and PEL. Legacy type **5** (entries only) is still
loadable for older snapshots.

After FULLRESYNC with type-15 RDB, `XGROUP` / PEL state is restored via
`XGroupRestore`.

## Shutdown Lifecycle

Shutdown contract involving replication (enforced by `Handler.Shutdown()` + `main.go`):

```
close listener → ServeTCP returns
→ replMgr.Stop()       (close slave TCP connections → unblock reads)
→ cancel()             (cancel root context → all goroutines see Done)
→ handler.Shutdown()   (close all client TCP conns + WaitGroup.Wait)
→ backupMgr.Wait()     (wait for in-flight BGSAVE goroutine → no DB access after)
→ db.Close()           (deferred — guaranteed: 0 goroutines accessing DB)
```

- `handleSlaveReplicationConnection` is tracked in `Handler.wg`; its TCP connection
  is closed by `replMgr.Stop()`
- `reconnectLoop` is tracked in `SlaveReconnector.wg`; `replMgr.Stop()` closes
  `stopCh` + master connection
- NO goroutine should call any DB method after `backupMgr.Wait()` returns

### Replica-side reconnector (contract was previously unimplemented)

The second bullet above did **not** hold until 2026-08-30: `replMgr.Stop()` never
touched `slaveReconnector`. Only `StopSlaveReplication` (i.e. `SLAVEOF NO ONE`)
closed `stopCh`, so a server shutting down **while it was a replica** left
`reconnectLoop` running forever — `DefaultReconnectConfig.MaxRetries == 0` means
unbounded retries with a 1s base backoff — and each attempt reaches
`LoadRDB`/`executeReplicatedCommand`, i.e. the store after `db.Close()`.
Observed in regressions as a backoff ladder continuing ~30s after the test's
`Close()` had already run.

The reconnector's own tests did not catch it because they call `sr.Stop()`
explicitly, which proves the reconnector *can* be stopped, not that shutdown
stops it. `TestReplicationManagerStopStopsSlaveReconnector` now asserts the
contract through `ReplicationManager.Stop()` (fails pre-fix: attempts 1 → 3
after `Stop()`; passes post-fix).

Ordering constraint when stopping: `SlaveReconnector.Stop()` does `wg.Wait()`,
and `reconnectLoop` acquires `rm.mu`, so `Stop()` must release `rm.mu` before
waiting. Worst-case shutdown latency added is one `dialMaster` timeout (5s) plus
an in-flight RDB apply.
