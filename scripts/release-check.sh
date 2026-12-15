#!/bin/bash
# 发版前检查：lint + govulncheck + 内网 2.16 全量测试。
#
# GitHub Actions 只跑 lint（push/PR）和 release（tag），不再跑测试
# （GHA runner 资源不足，全量测试经常超时/假阳性）。发版前在能连内网
# 的机器（通常是本机 Mac）执行本脚本：
#
#   bash scripts/release-check.sh
#
# 等价于：
#   golangci-lint run --timeout 5m
#   govulncheck ./...                    # 未安装则跳过（CI lint job 已跑）
#   bash scripts/remote-test.sh --full   # 内网 10.1.2.16，-race，无 -short
#
# 注意：发布二进制必须用 Go ≥1.27.5 构建（stdlib 漏洞修复；GHA/Docker 已钉）。
#
# 额外参数会透传给 remote-test.sh（例如只重跑某个包）。
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$REPO_ROOT"

echo "=== [1/3] golangci-lint ==="
golangci-lint run --timeout 5m

echo "=== [2/3] govulncheck ==="
if command -v govulncheck >/dev/null 2>&1; then
    govulncheck ./...
else
    echo "govulncheck 未安装 — 跳过（go install golang.org/x/vuln/cmd/govulncheck@latest）"
fi

echo "=== [3/3] 全量测试 on 内网 2.16 (remote-test.sh --full) ==="
bash scripts/remote-test.sh --full "$@"

echo "✅ 发版前检查通过（lint + govulncheck + 全量测试）"
