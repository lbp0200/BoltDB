#!/bin/bash
# 发版前检查：lint + 内网 2.16 全量测试。
#
# GitHub Actions 只跑 lint（push/PR）和 release（tag），不再跑测试
# （GHA runner 资源不足，全量测试经常超时/假阳性）。发版前在能连内网
# 的机器（通常是本机 Mac）执行本脚本：
#
#   bash scripts/release-check.sh
#
# 等价于：
#   golangci-lint run --timeout 5m
#   bash scripts/remote-test.sh --full   # 内网 10.1.2.16，-race，无 -short
#
# 额外参数会透传给 remote-test.sh（例如只重跑某个包）。
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$REPO_ROOT"

echo "=== [1/2] golangci-lint ==="
golangci-lint run --timeout 5m

echo "=== [2/2] 全量测试 on 内网 2.16 (remote-test.sh --full) ==="
bash scripts/remote-test.sh --full "$@"

echo "✅ 发版前检查通过（lint + 全量测试）"
