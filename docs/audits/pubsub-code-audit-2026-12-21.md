# Pub/Sub 实现审核报告

- **日期**: 2026-12-21
- **审核对象**: `main` @ `f97635a`（HLL 审核修复后）
- **范围**: PUBLISH / SPUBLISH / SUBSCRIBE / PSUBSCRIBE / SSUBSCRIBE / UNSUBSCRIBE / PUNSUBSCRIBE / SUNSUBSCRIBE / PUBSUB（9 命令）+ 订阅生命周期 + RESP2/RESP3 形态
- **方法**: 全量静态阅读（`internal/store/pubsub.go` + 新增 `pubsub_counts.go`、`internal/server/pubsub_commands.go`、`pubsub_lifecycle.go`、`handler_core.go` 订阅循环）+ Redis 8.2.1 差分实测（探针 `/tmp/pubsub_probe.py`，9 组用例，RESP2/RESP3 各跑一遍）
- **差分环境复现**:
  ```bash
  redis-server --port 16379 --dir /tmp/redis-probe --save '' --appendonly no --daemonize yes
  GOTOOLCHAIN=go1.27.5 go build -o /tmp/boltdb-audit ./cmd/boltDB/
  /tmp/boltdb-audit -addr 127.0.0.1:16388 -dir /tmp/bolt-audit-set -log-level error
  python3 /tmp/pubsub_probe.py            # RESP2
  python3 /tmp/pubsub_probe.py --resp3    # RESP3
  ```

## 结论摘要

共确认 **11 项**问题（编号 P-01～P-11）。差分探针初始 **RESP2 9/9、RESP3 9/9 用例不一致**。修复后 **RESP3 0 差异、RESP2 1 项声明偏差**（多模式命中同一频道的投递顺序）。

**最关键的两个发现**：
1. **Redis 用两个独立订阅计数器**：普通订阅确认帧第三字段 = `频道数 + 模式数`，分片订阅确认帧第三字段 = `分片频道数`。旧实现只有"本次命令的第几个参数"计数，完全错误。
2. **RESP3 订阅后不受命令限制**：RESP3 有 push 帧类型，订阅消息以 push 投递、普通命令（GET/SET/MULTI/CLIENT…）照常执行；**只有 RESP2 才进入受限模式**。旧实现对两种协议一刀切地套用受限清单，且 RESET 被误拒、退订到 0 后不退出受限模式。

## 问题清单

| 编号 | 严重度 | 现象（实测锚点） | 修复 |
|---|---|---|---|
| P-01 | P1 | 订阅确认帧计数 = 本命令第几个参数（`i+1`）；SUBSCRIBE a 后 PSUBSCRIBE 又从 1 开始、SSUBSCRIBE 与普通订阅混算 | store 新增 `SubscribeCounted/PSubscribeCounted/SSubscribeCounted`，逐参数返回**全局计数**；普通 = 频道+模式，分片独立 |
| P-02 | P1 | 显式退订对不存在的频道/模式**不发确认帧**（`UNSUBSCRIBE a missing` 只回 1 帧） | `UnsubscribeCounted` 等对每个显式参数都回一帧，含 missing |
| P-03 | P2 | 无参数退订且该族无订阅时回**空字符串** channel | 改为 **nil bulk**（RESP2 `$-1` / RESP3 `_`） |
| P-04 | P1 | `RESET` 在订阅模式被拒；且旧实现退订不释放 subscriber | `handleRESET` 改为 `ClearSubscriptions`（清空但不关 MessageCh），连接保持存活，协议降回 RESP2 |
| P-05 | P1 | arity 文案大写（`'PUBLISH'`…）；PUBLISH/SPUBLISH 多余参数被忽略 | 全部小写 + 精确 2 参数 |
| P-06 | P1 | `PUBSUB NUMSUB` 计数回 **BulkString**（应 Integer）；`NUMSUB` 无参数报错（应空数组）；无 `SHARDNUMSUB`；`NUMPAT x`/`CHANNELS a b` arity 文案不符；未知子命令缺 `Try PUBSUB HELP.` | 逐子命令对齐；新增 `SHARDNUMSUB` + store `GetShardSubscriberCount` |
| P-07 | P2 | `PUBSUB CHANNELS ""` 返回**全部**频道（空 pattern 被当成"全部"） | 空 pattern 只匹配名为 `""` 的频道（Redis 语义），默认 `"*"` 才是全部 |
| P-08 | P1 | 受限模式错误文案为 `ERR only (P)SUBSCRIBE...`（Redis 为 `ERR Can't execute 'get': only (P|S)SUBSCRIBE ... / RESET ...`，含命令名小写与 `client|id` 形式）；RESET 被误拒；未知命令误回受限文案 | 重写 `processPubSubCommand`：RESP2 受限清单 + Redis 原文案 + 未知命令走标准 unknown command |
| P-09 | P1 | **退订到 0 后不退出受限模式**（UNSUBSCRIBE 全部后 GET 仍报错），连接卡死 | RESP2 按"当前活跃订阅总数"判定：退订到 0 后走完整分发；subscriber 保留在连接上（单 reader，无拆除竞态） |
| P-10 | P1 | 普通 `PING` 恒回 `+PONG`（带参数被忽略、多参数不报错） | `PING`→`+PONG`、`PING msg`→`$msg`、≥2 参数→arity 错误（跨连接族顺带修复） |
| P-11 | P2 | `CLIENT LIST flags=P` 与 pubsub 客户端计数只看 `subscriber != nil` | 改为看**活跃订阅总数**（退订到 0 后 flags=N、不计入） |

### 协议语义澄清（实测确认）

- **RESP2**：有活跃订阅即受限——仅允许 `(P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET`；`PING` 回数组 `[pong, arg-or-empty]`；`EXEC`（无 MULTI）回 `EXECABORT ... Can't execute 'exec' ...`；未知命令回标准 unknown command。
- **RESP3**：**不受限**，普通命令经完整分发执行（含复制传播 + MONITOR 广播），订阅消息以 push 帧投递。
- **RESP2 退订到 0**：恢复普通命令处理。

## 架构决策：单 subscriber / 单 reader

订阅连接一旦建立 subscriber 便保留到连接关闭，不再"退订到 0 就拆除订阅循环回到普通循环"。原因：主循环与订阅循环共享同一个 `bufio.Reader`，来回切换会产生**双 reader 竞态**。改为：订阅循环常驻，RESP2 在订阅总数为 0 时直接落入完整分发（`executePubSubNormal`）。RESET 用 `ClearSubscriptions` 清空但不关 channel。

## 已声明偏差

| 项 | Redis 8.2.1 | BoltDB | 原因 |
|---|---|---|---|
| 多模式命中同一频道的 `pmessage` 投递顺序 | 按 Redis 内部模式字典序 | Go map 迭代序（不确定） | 顺序未在 Redis 协议中约定，客户端不依赖；逐项内容一致 |
| 已订阅连接上的 `CLIENT REPLY OFF/SKIP`、idle-timeout read deadline | 主循环处理 | 订阅循环不处理 | 订阅连接为长连接推送场景；边缘管理命令，不影响 Pub/Sub 语义 |

## 回归守卫

- `internal/store/pubsub_counts_test.go`：`TestPubSubCounted_TwoCounters`（P-01）、`TestPubSubCounted_UnsubPerArg`（P-02）、`TestPubSubCounted_NoArgEmptyNil`（P-03）、`TestPubSubClearSubscriptions`（P-04）。
- `internal/server/pubsub_audit_fixes_test.go`：`TestPubSubAudit_ArityLowercase`（P-05）、`TestPubSubAudit_PubsubSubcommands`（P-06）、`TestPubSubAudit_ChannelsEmptyPattern`（P-07）、`TestPubSubAudit_ConfirmCounts`（P-01/02）、`TestPubSubAudit_RESP2Restricted`（P-08）、`TestPubSubAudit_UnsubExitMode`（P-09）、`TestPubSubAudit_NormalPing`（P-10）、`TestPubSubAudit_ClientListFlagsAfterUnsub`（P-11）。

## 差分汇总

| 探针 | 用例组 | 修复前 | 修复后 |
|---|---|---|---|
| `pubsub_probe.py`（RESP2） | 9 | 9 不一致 | 1（pattern-delivery 顺序，声明偏差） |
| `pubsub_probe.py --resp3` | 9 | 9 不一致 | **0** |

> 探针每组用例前后 `FLUSHALL`，避免跨用例污染共享键空间。
