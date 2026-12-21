# RESP 形态终审（2026-12-22）

## 范围与基线

- 参考实现：Redis **8.2.1**（`127.0.0.1:16379`）。
- BoltDB：本轮最终代码的新二进制、全新数据目录（`127.0.0.1:16401`）。
- 范围：Redis 核心命令的 RESP2/RESP3 线上形态、`internal/proto` 共享序列化、嵌套空值、Map/Set/Double/Verbatim/Push，以及事务内的嵌套响应。
- JSON / TimeSeries 不在本轮：它们需要另行确定 RedisJSON / RedisTimeSeries 模块基线。
- 本轮是在前 14 个命令/复制族审核之上的交叉终审，不代替各族的语义差分。

探针使用独立 raw-RESP 递归解析器，完整消费 `$`、`=`、`!` 的长度前缀 payload，并处理
`*`、`%`、`~`、`>`、`_`、`,`、`#`、`(` 等类型。形态比较递归检查容器类型、空值、长度与嵌套层级；
不把动态标量值差异伪装成协议差异。另用受控场景检查 TRACKINGINFO flags、redirect、prefixes 等实际内容。

## 差分结果

| 矩阵 | RESP2 修复前 → 修复后 | RESP3 修复前 → 修复后 | 修复后剩余性质 |
|---|---:|---:|---|
| 主矩阵（119 / 120 场景） | 9 → 3 | 12 → 4 | COMMAND 简化元数据、vectorset 架构边界、SLOWLOG 动态条目数 |
| 补充边界矩阵（各 34 场景） | 16 → **0** | 19 → **0** | 无 |
| 受控 SLOWLOG（threshold=0） | **0** | **0** | 条目类型与嵌套完全一致 |

总计 **311 个线上对比场景**（RESP2 155、RESP3 156）。修复后没有未归类的形态差异。

主矩阵中 SLOWLOG 的“空数组 vs 一条记录”只是是否达到慢日志阈值：将两边
`slowlog-log-slower-than` 设为 0 后，条目六元素、参数数组与字段类型均一致；测试后已恢复 10000。

## 修复清单（15 项）

| ID | 位置 | 修复 |
|---|---|---|
| R-01 | `internal/proto/resp.go` | 统一 value/pointer `Double` 的 `WriteRESP` 与 `String()` 格式化；特殊值严格输出 `inf` / `-inf` / `nan`，不再出现 `+Inf` / `NaN`。 |
| R-02 | LCS | `LCS ... IDX` 在 RESP3 从 field/value 数组改为 **Map**；RESP2 保持原嵌套 matches/ranges/len 结构。 |
| R-03 | HRANDFIELD | `HRANDFIELD key count WITHVALUES` 在 RESP3 改为 **[field,value] 对数组**；RESP2 保持平铺。 |
| R-04 | LPOP/RPOP | `count=0` 区分键是否存在：存在的 list 回**空数组**，缺失键仍回 nil array / RESP3 Null；不弹元素。 |
| R-05 | GEOPOS | 缺失成员在 RESP2 从空数组改为 **nil array**，RESP3 保持 Null。以 Redis 8.2.1 实测纠正旧 GEO-07 断言。 |
| R-06 | XRANGE/XREVRANGE | `COUNT 0` 区分流是否存在：存在的流回 nil array / RESP3 Null，缺失流回空数组；两条路径统一。 |
| R-07 | XPENDING | summary 无 consumers 时 RESP2 从空数组改为 **nil array**，RESP3 保持 Null。 |
| R-08 | ZADD INCR | RESP3 成功时从 bulk score 改为 **Double**；NX/XX/GT/LT 未应用时从 nil bulk 改为 **Null**。 |
| R-09 | COMMAND INFO | 未知命令在 RESP2 改为 nil bulk、RESP3 改为 Null（不再使用 nil array）。 |
| R-10 | COMMAND INFO flags | flags 的元素改为 **SimpleString**；RESP2 为数组、RESP3 为 **Set**。扩展 key-spec/docs 元数据仍按声明简化。 |
| R-11 | ACL GETUSER | default 用户在 RESP3 改为 **Map**，flags 改为 **Set**；不存在用户改为 nil bulk / Null。 |
| R-12 | CLIENT TRACKING(INFO) | TRACKINGINFO 返回真实 `on/off/optin/optout/bcast/noloop/caching-yes/caching-no`；RESP3 flags 为 Set；OFF 的 redirect=-1；支持 BCAST PREFIX 列表；REDIRECT 校验目标存在且失败不污染状态；CACHING YES/NO 分别限定 OPTIN/OPTOUT。 |
| R-13 | MEMORY STATS | 补齐 Redis 标准字段与 `db.0` 嵌套结构；计数为 Integer，百分比/ratio 在 RESP2 为 bulk、RESP3 为 Double，RESP3 顶层与 db.0 为 Map。BadgerDB 指标仍以 0 占位。 |
| R-14 | LOLWUT | RESP3 从 bulk string 改为 **verbatim string（txt）**，与 INFO/CLIENT INFO 等文本报告共用路径。 |
| R-15 | XCLAIM/XAUTOCLAIM | 调用即创建消费者并刷新 seen-time（即使无条目可认领，`inactive=-1`）；成功认领才刷新 active-time；`XINFO CONSUMERS` 因而包含全部真实消费者。 |

## 回归守卫

新增 `internal/server/resp_audit_fixes_test.go`：

- 7 项 `TestRESPShape_Audit_*`，全部进入既有 `TestRESPShape` 门禁与 `internal/server` short/full 套件。
- 覆盖 Map/Set/Double/Verbatim、嵌套对、RESP2/RESP3 空值、COUNT 0 的存在性、COMMAND/ACL 未知名称、
  MEMORY STATS 字段类型、TRACKINGINFO 状态、XCLAIM/XAUTOCLAIM 消费者生命周期。
- `internal/proto/resp_test.go` 增加 value/pointer Double 的 `inf`、`-inf`、`nan` 线上字节断言。
- 更新旧测试中基于错误观测编写的 LPOP/RPOP、GEOPOS、XRANGE、COMMAND INFO、ACL GETUSER 断言；
  CACHING 测试改为 Redis 实际的 OPTIN=YES、OPTOUT=NO 规则。

运行：

```bash
go test -short -run 'TestRESPShape_Audit|TestRESP3_Write' ./internal/server ./internal/proto
bash scripts/remote-test.sh -race -timeout 30s -run TestRESPShape ./internal/server/...
```

## 声明差异 / 非缺陷剩余

1. **COMMAND INFO/DOCS 元数据简化**：BoltDB 不提供 Redis 完整 ACL categories、key-spec、参数文档与摘要；
   本轮已对齐全部已输出基础字段的 RESP 类型及未知命令 Null 形态，不伪造完整文档。
2. **HELLO modules**：Redis 8.2.1 内置 `vectorset` 模块；BoltDB 按已决策架构边界不实现 Vector Set，
   modules 为空数组。
3. **SLOWLOG 条目数**：由实际执行耗时与阈值决定，不是固定形态；受控 threshold=0 的双协议形态差分为 0。

## 验证记录

- 最终新二进制主矩阵与补充矩阵：见上表；补充矩阵 RESP2/RESP3 均 0 差异。
- `internal/server` + `internal/store` + `internal/proto` 全量 short：通过。
- gofmt / `go fix -diff` / `go vet` / internal 全包 short：全部通过。
- production lint / test lint：`0 issues`；govulncheck：通过。
- 本地全量 `cmd/integration`：**0 FAIL，197.718s**。
- 远程 `-race --full`：**0 FAIL**；`cmd/integration` 1219.486s、regressions 1091.101s，internal 全包通过（server 28.375s、store 99.521s、proto 1.020s）。
