#!/bin/bash
# 清理内网测试机上的测试残留（把 remote-test.sh 的手动清理流程固化）。
#
# 清理内容：
#   1. 残留测试二进制进程（/tmp/go-build*/…/*.test，如 integration.test /
#      regressions.test）——上次被 kill / Ctrl-C / 超时留下的，会占端口/内存；
#   2. /tmp/go-build* 临时构建目录（仅在确认没有 go test 在跑时删除）；
#   3. 可选 --soak：删除远端 ~/soak（nightly soak 产物，默认保留）。
#
# 用法：
#   bash scripts/remote-cleanup.sh            # 自动选主机（同 remote-test.sh）
#   bash scripts/remote-cleanup.sh --soak     # 同时删远端 ~/soak
#
# remote-test.sh 会在开始前与 EXIT 时自动调用本脚本（保留原退出码）。
set -euo pipefail

HOST_CONFIGS=(
    "10.1.2.16:elex-gm0135:$HOME/.ssh/google_compute_engine:/home/elex-gm0135/projects/bolt:/usr/local/go/bin"
    "192.168.1.251:lbp:$HOME/.ssh/id_rsa:/media/hdd4t/projects/boltdb:/usr/local/go/bin"
    "10.1.15.22:elex:$HOME/.ssh/id_rsa.test:/Users/elex/Projects/boltDB:/Users/elex/go/go/bin"
)

SOAK=false
for arg in "$@"; do
    case "$arg" in
        --soak) SOAK=true ;;
        *)
            echo "unknown arg: $arg" >&2
            exit 2
            ;;
    esac
done

PROBE_OPTS="-o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ConnectTimeout=2 -o BatchMode=yes"
SSH_OPTS="-o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ConnectTimeout=10 -o BatchMode=yes"

REMOTE_HOST=""
REMOTE_USER=""
REMOTE_KEY=""
for entry in "${HOST_CONFIGS[@]}"; do
    IFS=':' read -r host user key dir go <<< "$entry"
    if ssh $PROBE_OPTS -i "$key" -l "$user" "$host" "exit" &>/dev/null; then
        REMOTE_HOST="$host"
        REMOTE_USER="$user"
        REMOTE_KEY="$key"
        break
    fi
done

if [ -z "$REMOTE_HOST" ]; then
    echo "=== Cleanup: no remote host reachable (skipped)"
    exit 0
fi

SOAK_HOME="${SOAK_REMOTE_HOME:-}"
ssh $SSH_OPTS -i "$REMOTE_KEY" -l "$REMOTE_USER" "$REMOTE_HOST" \
    "SOAK_HOME='${SOAK_HOME}' SOAK_CLEAN='${SOAK}' bash -s" <<'REMOTE_EOF'
set -u
killed=0
# 1) 残留测试二进制进程（/tmp/go-build*/.../*.test）。脚本经 stdin 传给远端
#    bash -s，自身命令行不含该模式文本，pgrep -f 不会自匹配。
pat="/tmp/go-build[0-9]*/[^ ]*\.test"
if pids=$(pgrep -f "$pat" 2>/dev/null); then
    killed=$(printf '%s\n' "$pids" | wc -l | tr -d ' ')
    pkill -TERM -f "$pat" 2>/dev/null || true
    sleep 1
    if pgrep -f "$pat" >/dev/null 2>&1; then
        pkill -KILL -f "$pat" 2>/dev/null || true
    fi
fi
if [ "$killed" -gt 0 ]; then
    echo "=== Cleanup: killed ${killed} leftover test process(es)"
fi
# 2) /tmp/go-build* 临时构建目录（无 go test 在跑才删）
if ! pgrep -f "[g]o test" >/dev/null 2>&1; then
    ndirs=$(ls -d /tmp/go-build* 2>/dev/null | wc -l | tr -d ' ')
    if [ "$ndirs" -gt 0 ]; then
        rm -rf /tmp/go-build* 2>/dev/null || true
        echo "=== Cleanup: removed ${ndirs} stale /tmp/go-build* dir(s)"
    fi
fi
# 3) 可选：nightly soak 产物
if [ "$SOAK_CLEAN" = "true" ]; then
    soak_dir="${SOAK_HOME:-$HOME/soak}"
    if [ -d "$soak_dir" ]; then
        rm -rf "$soak_dir"
        echo "=== Cleanup: removed ${soak_dir}"
    fi
fi
REMOTE_EOF

echo "=== Cleanup: done on ${REMOTE_HOST}"
