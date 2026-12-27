#!/usr/bin/env bash
# rdb_snapshot.sh — read-only operational helper for BoltDB RDB snapshots.
#
# Usage:
#   scripts/rdb_snapshot.sh list [backup_dir]
#   scripts/rdb_snapshot.sh latest [backup_dir]
#   scripts/rdb_snapshot.sh validate <path|latest> [backup_dir]
#
# The script never modifies snapshots or the running database. Set RDBCHECK_BIN
# to a prebuilt cmd/rdbcheck binary to avoid compiling it on each invocation.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"

if [[ "${1:-}" == "" || "${1:-}" == "help" || "${1:-}" == "-h" || "${1:-}" == "--help" ]]; then
	cat <<'USAGE'
Usage: rdb_snapshot.sh <command> [args]

Commands:
  list [backup_dir]                 List managed RDB snapshots (newest first)
  latest [backup_dir]               Print the newest managed RDB snapshot path
  validate <path|latest> [backup_dir]
                                    Validate an RDB snapshot by loading it into a
                                    temporary Badger store (read-only)
  help                              Show this help

Default backup_dir: $BOLTDB_BACKUP_DIR, or ./backup when unset.
USAGE
	[[ "${1:-}" == "" ]] && exit 2
	exit 0
fi

if [[ -n "${RDBCHECK_BIN:-}" ]]; then
	exec "$RDBCHECK_BIN" "$@"
fi

if ! command -v go >/dev/null 2>&1; then
	echo "rdb_snapshot.sh: go not found; set RDBCHECK_BIN to a prebuilt cmd/rdbcheck binary" >&2
	exit 127
fi

tmpdir="$(mktemp -d)"
trap 'rm -rf "$tmpdir"' EXIT
(cd "$REPO_DIR" && go build -o "$tmpdir/rdbcheck" ./cmd/rdbcheck)
"$tmpdir/rdbcheck" "$@"
