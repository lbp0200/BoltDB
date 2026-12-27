#!/usr/bin/env bash
set -euo pipefail
# Functional test for scripts/rdb_snapshot.sh. Run on a workspace with Go available:
#   bash scripts/rdb_snapshot_test.sh
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
REPO_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

mkdir -p "$work/backup"
printf 'old' > "$work/backup/dump_20000101_000000.rdb"
printf 'new' > "$work/backup/dump_20000102_000000.rdb"
printf 'manual' > "$work/backup/manual.rdb"
printf 'ignored' > "$work/backup/.dump-x.rdb.tmp"

touch -t 202001010000 "$work/backup/dump_20000101_000000.rdb"
touch -t 202001020000 "$work/backup/dump_20000102_000000.rdb"
touch -t 202001030000 "$work/backup/manual.rdb"

list_out="$("$REPO_DIR/scripts/rdb_snapshot.sh" list "$work/backup")"
if ! grep -q "dump_20000102_000000.rdb" <<<"$list_out"; then
  echo "FAIL: list missing latest snapshot: $list_out" >&2
  exit 1
fi
if grep -q "manual.rdb\|.dump-x.rdb.tmp" <<<"$list_out"; then
  echo "FAIL: list included unmanaged file: $list_out" >&2
  exit 1
fi
latest="$("$REPO_DIR/scripts/rdb_snapshot.sh" latest "$work/backup")"
if [[ "$latest" != "$work/backup/dump_20000102_000000.rdb" ]]; then
  echo "FAIL: latest=$latest" >&2
  exit 1
fi

# Build a real snapshot for the validation path; list/latest above are pure filesystem checks.
cd "$REPO_DIR"
export GOTOOLCHAIN="${GOTOOLCHAIN:-go1.27.5}"
export GOMEMLIMIT=4GiB
bin="$work/boltDB"
go build -o "$bin" ./cmd/boltDB/
port=$(python3 -c 'import socket;s=socket.socket();s.bind(("127.0.0.1",0));print(s.getsockname()[1]);s.close()')
data_dir="$work/data"
mkdir -p "$data_dir"
"$bin" -addr="127.0.0.1:$port" -dir="$data_dir" -log-level=ERROR >"$work/server.log" 2>&1 &
pid=$!
cleanup() { kill -TERM "$pid" 2>/dev/null || true; wait "$pid" 2>/dev/null || true; }
trap 'cleanup; rm -rf "$work"' EXIT
for _ in $(seq 1 80); do
  if python3 - "$port" <<'PY'
import socket,sys
try:
    s=socket.create_connection(("127.0.0.1",int(sys.argv[1])),timeout=0.2)
    s.sendall(b"*1\r\n$4\r\nPING\r\n")
    print(s.recv(32).decode())
    s.close()
except OSError:
    raise SystemExit(1)
PY
  then break; fi
  sleep 0.1
done
python3 - "$port" <<'PY'
import socket,sys
p=int(sys.argv[1]); s=socket.create_connection(("127.0.0.1",p),timeout=2)
for cmd in [(b"SET",b"rdbcheck:key",b"value"),(b"SAVE",)]:
    payload=b"*%d\r\n"%len(cmd)+b"".join(b"$%d\r\n%s\r\n"%(len(x),x) for x in cmd)
    s.sendall(payload); s.recv(128)
s.close()
PY
kill -TERM "$pid"; wait "$pid" || true
pid=''
real_snapshot="$(find "$data_dir/backup" -maxdepth 1 -type f -name 'dump_*.rdb' | head -1)"
if [[ -z "$real_snapshot" ]]; then
  echo "FAIL: no real snapshot generated" >&2
  exit 1
fi
validate_out="$("$REPO_DIR/scripts/rdb_snapshot.sh" validate "$real_snapshot")"
if [[ "$validate_out" != OK* ]]; then
  echo "FAIL: validate output=$validate_out" >&2
  exit 1
fi
corrupt="$work/corrupt.rdb"
printf 'REDIS0009broken' > "$corrupt"
if "$REPO_DIR/scripts/rdb_snapshot.sh" validate "$corrupt" >/dev/null 2>&1; then
  echo "FAIL: corrupt snapshot validated" >&2
  exit 1
fi
echo "RDB_SNAPSHOT_SCRIPT_OK"
