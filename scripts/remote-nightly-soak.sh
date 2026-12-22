#!/bin/bash
# 在内网 Linux 主机上跑 nightly soak（替代已关闭的 GitHub Actions nightly cron）。
#
# GitHub Actions 不再跑定期测试（runner 资源不足，长 soak/集成常超时）。
# 在能连内网的机器（通常是本机 Mac）执行本脚本：rsync 最新代码到远程主机，
# 再在远程主机上启动 scripts/run_nightly_soak.sh。
#
# 主机自动探测与 remote-test.sh 共用同一份 HOST_CONFIGS（按顺序探测，选第一台
# 可达的）：10.1.2.16（2.16）→ 192.168.1.251（1.251）→ 10.1.15.22。
# 也可用 SOAK_REMOTE_HOST / SOAK_REMOTE_USER / SOAK_REMOTE_KEY / SOAK_REMOTE_DIR
# 强制指定。
#
# 用法：
#   bash scripts/remote-nightly-soak.sh                # 默认 1h + 1h，远程后台启动
#   SOAK_DURATION=10m SOAK_REPL_DURATION=5m bash scripts/remote-nightly-soak.sh
#   bash scripts/remote-nightly-soak.sh --wait         # 前台等待（ssh 实时输出）
#
# 远程产物（远程主机 $HOME/soak 下）：
#   ~/soak/log/nightly-latest.log      # 最新日志（符号链接）
#   ~/soak/report/                     # summary / report / evolution
#   ~/soak/jsonl/                      # 时间线 JSONL
#   ~/soak/data/                       # soak 数据目录
#
# 清理产物/残留：
#   bash scripts/remote-cleanup.sh          # 清残留测试进程 + /tmp/go-build*
#   bash scripts/remote-cleanup.sh --soak   # 同时删远端 ~/soak 产物
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"

# 与 remote-test.sh 保持一致：(host:user:key:remote_dir:go_bin)
HOST_CONFIGS=(
    "10.1.2.16:elex-gm0135:$HOME/.ssh/google_compute_engine:/home/elex-gm0135/projects/bolt:/usr/local/go/bin"
    "192.168.1.251:lbp:$HOME/.ssh/id_rsa:/media/hdd4t/projects/boltdb:/usr/local/go/bin"
    "10.1.15.22:elex:$HOME/.ssh/id_rsa.test:/Users/elex/Projects/boltDB:/Users/elex/go/go/bin"
)

SOAK_DURATION="${SOAK_DURATION:-1h}"
SOAK_REPL_DURATION="${SOAK_REPL_DURATION:-1h}"
SOAK_REPL_SHORT_DURATION="${SOAK_REPL_SHORT_DURATION:-15m}"
SOAK_TEST_TIMEOUT="${SOAK_TEST_TIMEOUT:-2h}"
SOAK_REPL_TIMEOUT="${SOAK_REPL_TIMEOUT:-2h}"
SHORT_STRICT_TIMEOUT="${SHORT_STRICT_TIMEOUT:-20m}"

WAIT=false
[ "${1:-}" == "--wait" ] && WAIT=true

PROBE_OPTS="-o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ConnectTimeout=2 -o BatchMode=yes -o PasswordAuthentication=no"
SSH_OPTS="-o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ConnectTimeout=10 -o BatchMode=yes"

REMOTE_HOST="${SOAK_REMOTE_HOST:-}"
REMOTE_USER="${SOAK_REMOTE_USER:-}"
REMOTE_KEY="${SOAK_REMOTE_KEY:-}"
REMOTE_DIR="${SOAK_REMOTE_DIR:-}"
GO_BIN="${SOAK_REMOTE_GO_BIN:-}"

if [ -n "$REMOTE_HOST" ]; then
    if [ -z "$REMOTE_USER" ] || [ -z "$REMOTE_KEY" ] || [ -z "$REMOTE_DIR" ]; then
        echo "Error: SOAK_REMOTE_HOST 需要同时指定 SOAK_REMOTE_USER / SOAK_REMOTE_KEY / SOAK_REMOTE_DIR" >&2
        exit 1
    fi
else
    for entry in "${HOST_CONFIGS[@]}"; do
        IFS=':' read -r host user key dir go <<< "$entry"
        if ssh $PROBE_OPTS -i "$key" -l "$user" "$host" "exit" &>/dev/null; then
            REMOTE_HOST="$host"
            REMOTE_USER="$user"
            REMOTE_KEY="$key"
            REMOTE_DIR="$dir"
            GO_BIN="$go"
            break
        fi
    done
fi

if [ -z "$REMOTE_HOST" ]; then
    echo "Error: No remote server reachable" >&2
    exit 1
fi

echo "=== Remote host: ${REMOTE_HOST} (${REMOTE_USER}) dir=${REMOTE_DIR}"

echo "=== Syncing code to ${REMOTE_HOST}:${REMOTE_DIR} ..."
rsync -az --delete \
    --exclude '.git' \
    --exclude 'build' \
    --exclude 'tmp' \
    --exclude '*.test' \
    --exclude '.pi' \
    --exclude '.qwen' \
    --exclude '.pi-bgrun' \
    -e "ssh ${SSH_OPTS} -i $REMOTE_KEY" \
    "$REPO_ROOT/" \
    "${REMOTE_USER}@${REMOTE_HOST}:${REMOTE_DIR}/"

# 远程命令模板：路径/时长/等待模式在本地替换，$HOME 等留给远端展开。
REMOTE_CMD=$(cat <<'REMOTE_EOF'
set -euo pipefail
if [ -n "__GO_BIN__" ]; then export PATH="__GO_BIN__:$PATH"; fi
cd "__DIR__"
SOAK_HOME="${SOAK_HOME:-$HOME/soak}"
export CI_NIGHTLY_SOAK=1
export SOAK_DURATION="__DUR__"
export SOAK_REPL_DURATION="__REPL__"
export SOAK_REPL_SHORT_DURATION="__SHORT_DUR__"
export SOAK_TEST_TIMEOUT="__SOAK_TIMEOUT__"
export SOAK_REPL_TIMEOUT="__REPL_TIMEOUT__"
export SHORT_STRICT_TIMEOUT="__SHORT_TIMEOUT__"
export SOAK_DATA_DIR="$SOAK_HOME/data"
export SOAK_REPORT_DIR="$SOAK_HOME/report"
export SOAK_JSONL_DIR="$SOAK_HOME/jsonl"
mkdir -p "$SOAK_HOME"/{log,report,jsonl,data}
if [ "__WAIT__" = "1" ]; then
    exec bash scripts/run_nightly_soak.sh
fi
TS=$(date +%Y%m%d-%H%M%S)
LOG="$SOAK_HOME/log/nightly-$TS.log"
ln -sfn "$LOG" "$SOAK_HOME/log/nightly-latest.log"
nohup bash scripts/run_nightly_soak.sh > "$LOG" 2>&1 < /dev/null &
echo "PID=$! LOG=$LOG"
REMOTE_EOF
)
REMOTE_CMD="${REMOTE_CMD//__GO_BIN__/$GO_BIN}"
REMOTE_CMD="${REMOTE_CMD//__DIR__/$REMOTE_DIR}"
REMOTE_CMD="${REMOTE_CMD//__DUR__/$SOAK_DURATION}"
REMOTE_CMD="${REMOTE_CMD//__REPL__/$SOAK_REPL_DURATION}"
REMOTE_CMD="${REMOTE_CMD//__SHORT_DUR__/$SOAK_REPL_SHORT_DURATION}"
REMOTE_CMD="${REMOTE_CMD//__SOAK_TIMEOUT__/$SOAK_TEST_TIMEOUT}"
REMOTE_CMD="${REMOTE_CMD//__REPL_TIMEOUT__/$SOAK_REPL_TIMEOUT}"
REMOTE_CMD="${REMOTE_CMD//__SHORT_TIMEOUT__/$SHORT_STRICT_TIMEOUT}"
if [ "$WAIT" = true ]; then
    REMOTE_CMD="${REMOTE_CMD//__WAIT__/1}"
else
    REMOTE_CMD="${REMOTE_CMD//__WAIT__/0}"
fi

if [ -n "${SOAK_REMOTE_HOME:-}" ]; then
    REMOTE_CMD="export SOAK_HOME='${SOAK_REMOTE_HOME}'; ${REMOTE_CMD}"
fi

echo "=== Starting nightly soak on ${REMOTE_HOST} (${SOAK_DURATION} + ${SOAK_REPL_DURATION}, wait=${WAIT}) ==="
ssh $SSH_OPTS -i "$REMOTE_KEY" -l "$REMOTE_USER" "$REMOTE_HOST" "$REMOTE_CMD"

if [ "$WAIT" != true ]; then
    echo "=== Nightly soak started. Follow logs with:"
    echo "    ssh -i ${REMOTE_KEY} ${REMOTE_USER}@${REMOTE_HOST} 'tail -f \$HOME/soak/log/nightly-latest.log'"
fi
