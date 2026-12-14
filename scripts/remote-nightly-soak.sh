#!/bin/bash
# 在内网 2.16 上跑 nightly soak（替代已关闭的 GitHub Actions nightly cron）。
#
# GitHub Actions 不再跑定期测试（runner 资源不足，长 soak/集成常超时）。
# 在能连内网的机器（通常是本机 Mac）执行本脚本：rsync 最新代码到 2.16，
# 再在 2.16 上启动 scripts/run_nightly_soak.sh。
#
# 用法：
#   bash scripts/remote-nightly-soak.sh                # 默认 1h + 1h，远程后台启动
#   SOAK_DURATION=10m SOAK_REPL_DURATION=5m bash scripts/remote-nightly-soak.sh
#   bash scripts/remote-nightly-soak.sh --wait         # 前台等待（ssh 实时输出）
#
# 远程产物（2.16 上）：
#   /home/elex-gm0135/soak/log/nightly-latest.log      # 最新日志（符号链接）
#   /home/elex-gm0135/soak/report/                     # summary / report / evolution
#   /home/elex-gm0135/soak/jsonl/                      # 时间线 JSONL
#   /home/elex-gm0135/soak/data/                       # soak 数据目录
#
# 也可以直接在 2.16 上配 cron（代码由本脚本或 remote-test.sh 同步后）：
#   0 2 * * * cd /home/elex-gm0135/projects/bolt && CI_NIGHTLY_SOAK=1 \
#     SOAK_DURATION=1h SOAK_REPL_DURATION=1h \
#     SOAK_DATA_DIR=$HOME/soak/data SOAK_REPORT_DIR=$HOME/soak/report \
#     SOAK_JSONL_DIR=$HOME/soak/jsonl \
#     ./scripts/run_nightly_soak.sh >> $HOME/soak/log/nightly-$(date +\%Y\%m\%d).log 2>&1
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"

REMOTE_HOST="${SOAK_REMOTE_HOST:-10.1.2.16}"
REMOTE_USER="${SOAK_REMOTE_USER:-elex-gm0135}"
REMOTE_KEY="${SOAK_REMOTE_KEY:-$HOME/.ssh/google_compute_engine}"
REMOTE_DIR="${SOAK_REMOTE_DIR:-/home/elex-gm0135/projects/bolt}"
REMOTE_SOAK_DIR="${SOAK_REMOTE_HOME:-/home/elex-gm0135/soak}"

SOAK_DURATION="${SOAK_DURATION:-1h}"
SOAK_REPL_DURATION="${SOAK_REPL_DURATION:-1h}"

WAIT=false
[ "${1:-}" == "--wait" ] && WAIT=true

SSH_OPTS=(-o StrictHostKeyChecking=no -o ConnectTimeout=10 -o BatchMode=yes)
SSH_CMD=(ssh "${SSH_OPTS[@]}" -i "$REMOTE_KEY" "${REMOTE_USER}@${REMOTE_HOST}")

echo "=== Syncing code to ${REMOTE_HOST}:${REMOTE_DIR} ..."
rsync -az --delete \
    --exclude '.git' \
    --exclude 'build' \
    --exclude 'tmp' \
    --exclude '*.test' \
    --exclude '.pi' \
    --exclude '.qwen' \
    --exclude '.pi-bgrun' \
    -e "ssh ${SSH_OPTS[*]} -i $REMOTE_KEY" \
    "$REPO_ROOT/" \
    "${REMOTE_USER}@${REMOTE_HOST}:${REMOTE_DIR}/"

ENV_PREFIX="CI_NIGHTLY_SOAK=1 SOAK_DURATION=${SOAK_DURATION} SOAK_REPL_DURATION=${SOAK_REPL_DURATION} SOAK_DATA_DIR=${REMOTE_SOAK_DIR}/data SOAK_REPORT_DIR=${REMOTE_SOAK_DIR}/report SOAK_JSONL_DIR=${REMOTE_SOAK_DIR}/jsonl"

if [ "$WAIT" = true ]; then
    echo "=== Running nightly soak on ${REMOTE_HOST} (foreground: ${SOAK_DURATION} + ${SOAK_REPL_DURATION}) ==="
    "${SSH_CMD[@]}" "cd ${REMOTE_DIR} && mkdir -p ${REMOTE_SOAK_DIR}/{log,report,jsonl,data} && ${ENV_PREFIX} bash scripts/run_nightly_soak.sh"
    echo "=== Nightly soak finished on ${REMOTE_HOST} ==="
    exit 0
fi

echo "=== Starting nightly soak on ${REMOTE_HOST} in background (${SOAK_DURATION} + ${SOAK_REPL_DURATION}) ==="
"${SSH_CMD[@]}" "cd ${REMOTE_DIR} && mkdir -p ${REMOTE_SOAK_DIR}/{log,report,jsonl,data} && TS=\$(date +%Y%m%d-%H%M%S) && LOG=${REMOTE_SOAK_DIR}/log/nightly-\${TS}.log && ln -sfn \"\${LOG}\" ${REMOTE_SOAK_DIR}/log/nightly-latest.log && nohup env ${ENV_PREFIX} bash scripts/run_nightly_soak.sh > \"\${LOG}\" 2>&1 < /dev/null & echo \"PID=\$! LOG=\${LOG}\""

echo "=== Nightly soak started. Follow logs with:"
echo "    ssh -i ${REMOTE_KEY} ${REMOTE_USER}@${REMOTE_HOST} 'tail -f ${REMOTE_SOAK_DIR}/log/nightly-latest.log'"
