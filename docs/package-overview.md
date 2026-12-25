# Package Overview

## Server Entry Points

| Entry | Description |
|-------|-------------|
| `cmd/boltDB/` | Main server binary. CLI flags: `-addr`, `-dir`, `-log-level`, `-cluster`, `-replicaof`, `-skip-startup-cleanup`, `-config`, `-dump-config`, `-metrics-addr`, `-pprof`, `-pprof-user`, `-pprof-pass`, `-client-output-buffer-limit`, `-maxclients`, `-timeout`, `-proto-max-bulk-len`, `-max-input-bytes`, `-tls-cert`, `-tls-key`, `-tls-ca`, `-tls-require`, `-gossip-interval`, `-query-budget-max-scan` |
| `cmd/sentinel/` | Standalone sentinel binary (`cmd/sentinel/main.go`) |
| `cmd/benchmark/` | Standalone benchmark tool |
| `cmd/evolution/` | Evolution trend analysis for soak results |
| `cmd/benchclean/` | Benchmark cleanup helper |
| `cmd/debug/` | Debug client tool |
| `cmd/integration/` | Integration/soak/regression test suite (shared-server harness) |
| `cmd/scale-data-filler/` | Data filler for scale validation runs |

## Internal Packages

| Package | Responsibility |
|---------|----------------|
| `internal/server/` | Redis protocol handler — dispatch/ACL, client state, pub/sub, monitor, RESP3 CLIENT TRACKING, Lua (gopher-lua), maxmemory/eviction/save scheduling |
| `internal/store/` | BadgerDB storage layer — all data types (string, list, hash, set, zset, geo, stream, JSON, timeseries, HLL, vector set) |
| `internal/replication/` | PSYNC replication — RDB snapshot, ts-domain `REPLLOG_` feed, watermark tracking |
| `internal/cluster/` | Redis Cluster — 16384 slots, CRC-16/XModem, gossip, config persistence |
| `internal/sentinel/` | Built-in sentinel — gossip, failover, master monitoring |
| `internal/proto/` | RESP protocol parser |
| `internal/logger/` | Zerolog structured logging |
| `internal/metrics/` | Prometheus HTTP endpoint, periodic snapshots |
| `internal/monitor/` | Pressure/degradation monitoring for soak tests |
| `internal/backup/` | Live backup — RDB + Badger BGSAVE, SAVE/BGSAVE 互斥与保存状态统计 |
| `internal/acl/` | ACL users/rules/selectors/serialization — 由 server 统一鉴权 |
| `internal/helper/` | Byte/interface conversion helpers used by store |
| `internal/testutil/` | Test-only helpers (`Poll`, etc.) |

## Environment Variables

| Variable | Description | Default |
|----------|-------------|---------|
| `BOLTDB_DIR` | Data directory path | temp dir |
| `BOLTDB_ADDR` | Listen address | `:6337` |
| `BOLTDB_LOG_LEVEL` | Log level | `WARNING` |
| `BOLTDB_LOG_FILE` | Log file path (empty = console) | empty |
| `BOLTDB_PASSWORD` | AUTH password | empty (no auth) |
| `BOLTDB_PPROF_USER` / `BOLTDB_PPROF_PASS` | Basic-auth credentials for pprof | empty |
| `GOMEMLIMIT` | Go heap soft limit (overrides auto-derived) | auto-derived |

## Storage Key Prefixes

BadgerDB key prefixes, defined in `internal/store/define.go`, `zset_types.go`, `geospatial.go` and `stream_types.go`:

`STRING`, `LIST`, `HASH`, `SET`, `JSON`, `TIMESERIES`, `STREAM`, `zset` (SortedSet), `geo:`, `hll:`

> `geo:` / `hll:` / `STREAM` 的内部类型键为 `GEOHASH` / `hyperloglog` / `STREAM`（见 `store.KeyType*`），与前缀一一对应；近期已补齐 `getKeyValueKey` 与 `TYPE`/`COPY`/`DUMP`/`RESTORE` 全链路覆盖，避免 TTL 与迁移盲区。
> 注意：`GEO` 为双前缀类型（`geo:` + `zset:` 索引），`RENAME`/`DEL`/`COPY`/`NextStartup` 均需同步清理双前缀，避免 `zset:` 孤儿残留；`TIMESERIES`（`TS:`）与 `STREAM`（`stream:`）同理需按前缀闭环处理。

## Deployment

- Docker: `deploy/docker/Dockerfile` (multi-stage, builds `./cmd/boltDB`; image on Docker Hub: `lbp0200/boltdb`)
- Systemd: `docs/deployment/systemd.md`
- Docs: `docs/deployment/` — Ubuntu, CentOS, Docker, Homebrew guides
- Release workflow: `.github/workflows/go.yml` (lint + release; binary assets embed the tag, e.g. `boltDB-v8.62.0-linux-amd64`)

## 持久化 / 运行时能力（2026-12-25 状态）

- BadgerDB 持久化为主；`save` 规则自动 BGSAVE（C3，默认 `3600 1 300 100 60 10000`）写
  `<dir>/backup/dump_<timestamp>.rdb`；`SAVE/BGSAVE/LASTSAVE` + INFO persistence；AOF 明确不做。
- `maxmemory`/`maxmemory-policy`（noeviction + lru/random/ttl；LFU 不做）、
  `maxmemory-clients`、CLIENT TRACKING（RESP3 推送）、Lua/FUNCTION 均已实现；偏差见
  `docs/dev/compatibility.md` 与 `docs/plans/remaining-roadmap.md`。
- 任务/发版/部署说明以 `docs/plans/remaining-roadmap.md` 为准；所有 Go 测试固定在 118 容器，
  2.16 只部署。
