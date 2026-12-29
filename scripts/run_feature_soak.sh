#!/usr/bin/env bash
# run_feature_soak.sh — C1/C2/C3 feature-enabled release soak.
#
# Stages:
#   1. TestSoakFeature              (standalone tracking/eviction/client-eviction/BGSAVE)
#   2. TestSoakReplicationShortStrict (lifecycle chaos + strict full dataset comparison)
#   3. TestSoakFeatureReplication   (replica apply tracking + propagated eviction DEL + BGSAVE)
#
# Default is the release profile (1h + 15m + 30m, 2 clients, 64MiB headroom above the
# warmed steady-state baseline). Feature tests warm Badger memtable/cache overhead
# before setting maxmemory; cold-start used + headroom is below the steady baseline
# and leads to evicting every key then OOM. BGSAVE/GC transients still cross the
# limit and trigger real evictions, with any load OOM remaining a hard failure.
# Smoke example (10 clients / 64MiB headroom above warmed baseline):
#   FEATURE_STANDALONE_DURATION=3m FEATURE_REPLICATION_DURATION=2m \
#   SOAK_REPL_SHORT_DURATION=1m FEATURE_SOAK_SAVE='1 1' \
#   FEATURE_SOAK_MEMORY_HEADROOM_BYTES=67108864 \
#   FEATURE_SOAK_ROOT=/tmp/bolt-feature-smoke ./scripts/run_feature_soak.sh
#
# Run long jobs detached (on the 118 build container):
#   setsid nohup ./scripts/run_feature_soak.sh > /tmp/feature-soak-launch.log 2>&1 < /dev/null &
#
# Every stage writes its own build/test logs and uses independent data/tmp/report/jsonl
# paths. Test binaries run directly (not `go test -v`) so hours of output are not buffered
# in memory. Stage exit codes come from the .test binary itself, never from a pipeline.

set -uo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
REPO_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
TIMESTAMP="$(date '+%Y%m%d-%H%M%S')"

OUT_ROOT="${FEATURE_SOAK_ROOT:-/tmp/bolt-feature-soak-${TIMESTAMP}}"
STANDALONE_DURATION="${FEATURE_STANDALONE_DURATION:-1h}"
SHORT_STRICT_DURATION="${SOAK_REPL_SHORT_DURATION:-15m}"
REPLICATION_DURATION="${FEATURE_REPLICATION_DURATION:-30m}"
STANDALONE_TIMEOUT="${FEATURE_STANDALONE_TIMEOUT:-3h}"
SHORT_STRICT_TIMEOUT="${SHORT_STRICT_TIMEOUT:-30m}"
REPLICATION_TIMEOUT="${FEATURE_REPLICATION_TIMEOUT:-2h}"
CLIENTS="${FEATURE_SOAK_CLIENTS:-2}"
SAVE_RULE="${FEATURE_SOAK_SAVE:-1 1}"
CLIENT_MEM="${FEATURE_SOAK_CLIENT_MEM:-200kb}"
MEMORY_HEADROOM_BYTES="${FEATURE_SOAK_MEMORY_HEADROOM_BYTES:-67108864}"
SEED="${SOAK_REPL_SEED:-$(date '+%s')}"

export GOTOOLCHAIN="${GOTOOLCHAIN:-go1.27.5}"
export GOGC="${GOGC:-100}"
export GOMEMLIMIT="${GOMEMLIMIT:-4GiB}"
export SOAK_REPL_SEED="$SEED"

LOG_DIR="$OUT_ROOT/logs"
REPORT_DIR="$OUT_ROOT/report"
JSONL_DIR="$OUT_ROOT/jsonl"
DATA_DIR="$OUT_ROOT/data"
TMP_ROOT="$OUT_ROOT/tmp"
DRIVER_LOG="$OUT_ROOT/driver.log"
SUMMARY_FILE="$OUT_ROOT/summary.md"
mkdir -p "$LOG_DIR" "$REPORT_DIR" "$JSONL_DIR" "$DATA_DIR" "$TMP_ROOT" || exit 1

log() {
    printf '[%s] %s\n' "$(date '+%Y-%m-%d %H:%M:%S')" "$*" | tee -a "$DRIVER_LOG"
}

run_stage() {
    local name="$1"
    local test_match="$2"
    local duration="$3"
    local timeout="$4"
    local stage_data="$DATA_DIR/$name"
    local stage_tmp="$TMP_ROOT/$name"
    local stage_report="$REPORT_DIR/$name"
    local stage_jsonl="$JSONL_DIR/$name"
    local build_log="$LOG_DIR/${name}-build.log"
    local test_log="$LOG_DIR/${name}.log"
    local test_bin="$stage_data/integration.test"

    mkdir -p "$stage_data" "$stage_tmp" "$stage_report" "$stage_jsonl" || return 1
    log "=== BUILD $name: $test_match ==="
    (
        cd "$REPO_DIR" || exit 1
        env GOTMPDIR="$stage_tmp" go test -race -c -o "$test_bin" ./cmd/integration/
    ) > "$build_log" 2>&1
    local ec=$?
    if [ "$ec" -ne 0 ]; then
        tail -n 100 "$build_log" > "$REPORT_DIR/${name}-build-failure-tail.txt"
        log "FAILED BUILD $name (exit=$ec); see $build_log"
        return "$ec"
    fi

    log "=== RUN $name: duration=$duration timeout=$timeout seed=$SEED ==="
    (
        cd "$REPO_DIR" || exit 1
        env \
            TMPDIR="$stage_tmp" \
            GOTMPDIR="$stage_tmp" \
            SOAK_DATA_DIR="$stage_data" \
            SOAK_REPORT_DIR="$stage_report" \
            SOAK_JSONL_DIR="$stage_jsonl" \
            SOAK_FEATURE_ENABLE=1 \
            SOAK_FEATURE_DURATION="$duration" \
            SOAK_FEATURE_CLIENTS="$CLIENTS" \
            SOAK_FEATURE_SAVE="$SAVE_RULE" \
            SOAK_FEATURE_MAXMEMORY_CLIENTS="$CLIENT_MEM" \
            SOAK_FEATURE_MAXMEMORY_HEADROOM_BYTES="$MEMORY_HEADROOM_BYTES" \
            SOAK_REPL_DURATION="$duration" \
            SOAK_REPL_STRICT_EQUALITY=1 \
            SOAK_REPL_FULL_COMPARE=1 \
            SOAK_REPL_STRICT_CONVERGENCE=1 \
            SOAK_REPL_STRICT_LIFECYCLE=1 \
            "$test_bin" -test.run "$test_match" -test.v -test.timeout "$timeout"
    ) > "$test_log" 2>&1
    ec=$?
    printf 'STAGE_EXIT:%d\n' "$ec" >> "$test_log"
    if [ "$ec" -ne 0 ]; then
        tail -n 100 "$test_log" > "$REPORT_DIR/${name}-failure-tail.txt"
        log "FAILED $name (exit=$ec); see $test_log"
        return "$ec"
    fi
    log "PASSED $name"
    return 0
}

log "========================================"
log "BoltDB feature soak (profile=feature)"
log "Root: $OUT_ROOT"
log "Durations: standalone=$STANDALONE_DURATION short_strict=$SHORT_STRICT_DURATION replication=$REPLICATION_DURATION"
log "Features: RESP3 tracking + maxmemory allkeys-lru + maxmemory-clients + auto BGSAVE + replication"
log "Memory headroom: $MEMORY_HEADROOM_BYTES bytes above warmed baseline (OOM remains a hard failure)"
log "Strict: full key/type/value comparison; convergence/lifecycle failures are fatal"
log "========================================"

overall_exit=0
stage_rows=""
run_one() {
    local name="$1"
    local match="$2"
    local duration="$3"
    local timeout="$4"
    if run_stage "$name" "$match" "$duration" "$timeout"; then
        stage_rows="${stage_rows}| $name | PASS | [log](logs/$name.log) |"$'\n'
        return 0
    else
        local ec=$?
        stage_rows="${stage_rows}| $name | FAIL (exit=$ec) | [log](logs/$name.log) |"$'\n'
        overall_exit="$ec"
        return 1
    fi
}

run_one "standalone" '^TestSoakFeature$' "$STANDALONE_DURATION" "$STANDALONE_TIMEOUT" || true
if [ "$overall_exit" -eq 0 ]; then
    run_one "short-strict" '^TestSoakReplicationShortStrict$' "$SHORT_STRICT_DURATION" "$SHORT_STRICT_TIMEOUT" || true
fi
if [ "$overall_exit" -eq 0 ]; then
    run_one "replication" '^TestSoakFeatureReplication$' "$REPLICATION_DURATION" "$REPLICATION_TIMEOUT" || true
fi

server_version="$(awk 'match($0,/server_version=[^ ]+/){v=substr($0,RSTART+15,RLENGTH-15)} END{print v}' "$LOG_DIR"/*.log 2>/dev/null)"
if [ -z "$server_version" ]; then
    server_version="not-collected"
fi

cleanup_status="not-run (failed artifacts retained)"
if [ "$overall_exit" -eq 0 ]; then
    case "$OUT_ROOT" in
        ""|/|.)
            cleanup_status="refused unsafe path"
            overall_exit=1
            ;;
        *)
            rm -rf -- "$DATA_DIR" "$TMP_ROOT"
            cleanup_status="PASS (test binaries and temporary Badger data removed; logs/reports/jsonl retained)"
            ;;
    esac
fi

{
    echo "# BoltDB Feature Soak Summary"
    echo
    echo "- **Date**: $(date '+%Y-%m-%d %H:%M:%S %Z')"
    echo "- **Profile**: feature (C1/C2/C3; distinct from basic nightly stability soak)"
    echo "- **Server Version**: $server_version"
    echo "- **Seed**: $SEED"
    echo "- **Standalone Duration**: $STANDALONE_DURATION"
    echo "- **Short Strict Duration**: $SHORT_STRICT_DURATION"
    echo "- **Replication Duration**: $REPLICATION_DURATION"
    echo "- **Clients**: $CLIENTS"
    echo "- **Features**: RESP3 tracking (ON/OPTIN/BCAST/REDIRECT/TTL/FLUSH), allkeys-lru, maxmemory-clients/NO-EVICT, auto BGSAVE, replica apply invalidation"
    echo "- **Save Rule**: \`$SAVE_RULE\`"
    echo "- **Maxmemory Clients**: $CLIENT_MEM"
    echo "- **Maxmemory Headroom**: $MEMORY_HEADROOM_BYTES bytes above warmed steady-state baseline"
    echo "- **OOM Policy**: any load OOM is a hard failure"
    echo "- **Strict Dataset Comparison**: full key set + type + value (no 2000-key cap)"
    echo "- **Strict Convergence/Lifecycle**: on"
    echo "- **Cleanup**: $cleanup_status"
    echo "- **Overall**: $([ "$overall_exit" -eq 0 ] && echo PASS || echo FAIL)"
    echo
    echo "## Stages"
    echo
    echo "| Stage | Result | Evidence |"
    echo "|---|---|---|"
    printf '%s' "$stage_rows"
    echo
    echo "## Feature Trigger Evidence"
    echo
    echo '```text'
    grep -h -E 'feature (soak|replication) (soak:|triggers:|lifecycle:)|datasets fully consistent|goroutine delta' "$LOG_DIR"/*.log 2>/dev/null || true
    echo '```'
    echo
    echo "## Reports / Samples"
    echo
    find "$REPORT_DIR" "$JSONL_DIR" -type f -print 2>/dev/null | sort
    echo
    echo "Raw stage logs: \`$LOG_DIR\`; driver log: \`$DRIVER_LOG\`."
} > "$SUMMARY_FILE"

log "Summary: $SUMMARY_FILE"
if [ "$overall_exit" -eq 0 ]; then
    log "Feature soak complete: PASS"
else
    log "Feature soak complete: FAIL (exit=$overall_exit)"
fi
exit "$overall_exit"
