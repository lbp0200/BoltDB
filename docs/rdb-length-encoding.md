# RDB Length Encoding Guard

File: `internal/replication/rdb_length_test.go` — 15 tests covering `readLength`/`writeLength` consistency at every boundary of the 6/14/32-bit encoding scheme.

## Boundary values

| Value | Encoding |
|-------|----------|
| 63 | max 6-bit |
| 64 | min 14-bit |
| 16383 | max 14-bit |
| 16384 | min 32-bit |
| 100000 | large 32-bit |

## Test pattern

Each test: store data → `GenerateRDB` → `LoadRDBWithStore` → verify data integrity. Covers string values, set members, list elements, hash fields, hash field values, and zset members at each boundary.

## Run

```bash
# 在 118 编译容器工作区执行（2.16 不跑测试；不要直接用 remote-test.sh 默认主机）
ssh -p 2222 -i ~/.ssh/id_rsa root@10.1.4.118 \
  'cd /root/agent-workspaces/BoltDB && export GOTOOLCHAIN=go1.27.5 GOTMPDIR=/root/tmp/BoltDB GOGC=100 GOMEMLIMIT=4GiB && \
   go test -race -timeout 120s -run TestRDBLengthEncoding ./internal/replication/...'
```
