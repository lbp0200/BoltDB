# Nightly Soak 运行提示词

> **执行环境（强制）**：本文件的 `go test` 命令必须在 **118 编译容器**运行
>（`ssh -p 2222 -i ~/.ssh/id_rsa root@10.1.4.118`，工作区 `/root/agent-workspaces/BoltDB`）。
> 本机只 rsync，**2.16 只部署不测试**。不要直接运行默认探测 2.16 的
> `scripts/remote-nightly-soak.sh`；在 118 执行 `scripts/run_nightly_soak.sh`。
> 长任务必须 `setsid nohup` detach（SSH 断线不能杀 soak），bgrun 只负责轮询/取真实退出码，
> 不要给命令尾接 `| tail`。测试前后清理 `/root/tmp/BoltDB` 与遗留 `.test` 进程。

当你收到"晚上运行"或"运行 nightly soak"的指令时，执行以下操作：

## 步骤 1：运行 standalone soak

```bash
cd /root/agent-workspaces/BoltDB
export GOTOOLCHAIN=go1.27.5 GOTMPDIR=/root/tmp/BoltDB GOGC=100 GOMEMLIMIT=4GiB

CI_NIGHTLY_SOAK=1 \
SOAK_DURATION=1h \
SOAK_JSONL_DIR=/tmp/soak-data/jsonl \
SOAK_REPORT_DIR=/tmp/soak-data/report \
  go test -race -timeout 90m \
    ./cmd/integration/ -run TestSoak -v > /tmp/soak-data/test-output.txt 2>&1
# 真实退出码：ec=$? 直接取自 go test（勿用管道尾命令判绿）。
```

输出的信息（都在 `t.Log` 里）：
- `PressureMonitor` 采样（每 30s）
- `LogSummary` — 统计摘要
- `CheckDegradation` — 退化不变性断言
- `HealthScore` — 健康评分报告
- `TemporalAnalysis` — trajectory/oscillation/persistence/recovery
- `BasinAnalysis` — 吸引子盆地分析

保存的文件：
- `/tmp/soak-data/report/standalone-summary.json` — 结构化摘要，可用于跨 run 对比
- `/tmp/soak-data/report/standalone-report.md` — Markdown 报告
- `/tmp/soak-data/jsonl/soak-{timestamp}.jsonl` — 完整时间线

## 步骤 2：查看结果

```bash
# 查看汇总
cat /tmp/soak-data/report/standalone-report.md

# 对比两次 run 的 summary
cat /tmp/soak-data/report/standalone-summary.json

# 查看跨 run 演化趋势（需 ≥2 个历史 run）
cat /tmp/soak-data/report/standalone-evolution.md

# 查看历史存档
ls -la /tmp/soak-data/report/history/

# 查看原始输出（含 degradation 断言）
grep -E 'DEGRADATION|soak:|HEALTH|trajectory|basin' /tmp/soak-data/test-output.txt
```

## Feature profile（与基础 nightly 分开）

C1/C2/C3 发版验证使用 `scripts/run_feature_soak.sh`，不要把基础 nightly 的 PASS 当成
特性组合已验证。smoke 为 3m+1m+2m，发版默认 1h+15m+30m；`FEATURE_SOAK_ROOT` 指定独立
产物目录，`SOAK_REPL_SEED` 固定并记录 seed。长时同样 `setsid nohup` detach。

硬判据包括真实 tracking/淘汰/客户端驱逐/自动 BGSAVE/复制断连恢复计数、无负载 OOM、
全量复制数据一致与完整清理后的 goroutine 检查。详见 `docs/replication/verification.md`
与 `docs/audits/soak-feature-profile-2026-12-26.md`。

## 步骤 4：关注的关键指标

| 指标 | 健康 | 警告 | 失败 |
|------|------|------|------|
| trajectory | stable | degrading | stuck/oscillating |
| basin | healthy | stressed | degraded/collapsed |
| HealthScore | >0.85 | 0.70-0.85 | <0.70 |
| L0 velocity | ~0 或负 | 正 | 持续正 + 加速 |
| escapable | true | — | false |

## 步骤 3：Evolution Analysis（跨 run 长期演化）*

每次 nightly soak 运行后，系统自动执行演化趋势分析：

1. 当前 run 的 summary 存档到 `{SOAK_REPORT_DIR}/history/{name}-{timestamp}.json`
2. 分析所有历史存档，生成 `{name}-evolution.md`
3. 关键判断：

| 信号 | 含义 |
|------|------|
| Health 持续下降 (>0.005/run) | 存储/复制/集群维度正在退化 |
| Basin depth 持续加深 | 系统在吸引子盆地中越陷越深 |
| Oscillation 比例 >50% | 系统不稳定，可能在两个 basin 间振荡 |
| Regime shift 检测 | basin type 永久性转变（如 healthy→stressed） |
| Escalating degradation | 恢复力持续下降 |

*注意：history 目录在首次运行后为空。Evolution Analysis 从第 2 次 nightly run 开始才产生有意义的结果。

关注 `/tmp/soak-data/report/standalone-evolution.md` 中的 Warnings 区域。如果出现 Regime Shift 或 Escalating Degradation 告警，需深入分析 `docs/failures/` 中的失效模式。

## 参考

- `internal/monitor/evolution.go` — Evolution analysis 源码
- `internal/monitor/basin.go` — Basin analysis 源码
- `internal/monitor/temporal.go` — Temporal analysis 源码
- `docs/failures/` — 已知失败的退化模式
