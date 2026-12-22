# TimeSeries 命令族审核报告（2026-12-22）

## 范围与基线

- 命令：TS.CREATE / ADD / GET / RANGE / REVRANGE / DEL / INFO / LEN / MGET / MRANGE / MREVRANGE / QUERYINDEX / MADD / INCRBY / CREATERULE / DELETERULE，共 16 条。
- 模块基线：`redis/redis-stack-server:7.4.0-v8@sha256:798ab84d…742a`，Redis 7.4.7、RedisTimeSeries 1.12.6。
- 差分：RESP2 + RESP3，174 个场景、454 次命令。初版 329 处差异，最终 **0 处非声明差异**（动态当前时间戳归一化，TS.LEN 作为项目扩展单独记录）。

## 主要修复

| 类别 | 修复 |
|---|---|
| 重复样本 | 默认 BLOCK；支持 FIRST/LAST/MIN/MAX/SUM；`ON_DUPLICATE` 只覆盖当前调用，`DUPLICATE_POLICY` 才持久化；重复样本不重复计数 |
| 标签 | CREATE/ADD/INCRBY 支持 LABELS；保留声明顺序；QUERYINDEX 真实按标签过滤，RESP3 返回 Set |
| 点与 range | GET/RANGE/REVRANGE 改为嵌套 `[timestamp,value]`，RESP3 value 为 Double；缺失 key/空 series 分开处理；数值时间戳排序；COUNT、FILTER_BY_TS、FILTER_BY_VALUE、AGGREGATION 生效 |
| 多 series | MGET/MRANGE/MREVRANGE 支持 FILTER、WITHLABELS、SELECTED_LABELS、COUNT 与聚合；RESP2 数组与 RESP3 Map/aggregators 元数据对齐 |
| INCRBY | 省略 TIMESTAMP 使用当前时间；以最新样本值为基数写新时间戳；新 series 自动创建；同 timestamp 累加不受 BLOCK 限制 |
| Compaction | 规则校验与持久化；写入时真实聚合源桶；仅输出已闭合桶；CREATERULE 只收 5 参、DELETERULE 只收 source/dest；INFO 带 rules/sourceKey |
| INFO | 完整 totalSamples/memoryUsage/timestamps/retention/chunk/duplicatePolicy/labels/sourceKey/rules/ignore 字段；RESP2 数组与 RESP3 Map 对齐 |
| 持久化 | meta TTL 保留；新增扩展类型 16，同时保存 labels、retention、policy、rules 与样本；旧类型 8 仍可读；COPY/DUMP/RDB 共用元数据恢复 |

## 回归守卫

- `internal/server/timeseries_audit_fixes_test.go`：重复策略、标签/Set、RANGE 聚合、INCRBY、闭合桶、TTL、DUMP 元数据。
- `internal/replication/timeseries_rdb_audit_test.go`：扩展 RDB 元数据与 compaction 回环。
- 临时差分探针：`/tmp/p3_ts_probe.py` + `/tmp/p3_resp_client.py`（2.16 隔离实例）。

## 声明差异与边界

- `TS.LEN` 是项目扩展，RedisTimeSeries 无此命令；不计入 Redis 差异。
- `memoryUsage`、chunkCount/chunkSize 为估算值，不与模块真实内存布局一致；差分只校验相关字段形态。
- 标签过滤支持等值与基础列表匹配，不宣称完整 `!=`、集合表达式或 key glob 语义。
- 未实现的 LATEST、GROUPBY/REDUCE、ALIGN、BUCKETTIMESTAMP 等选项不伪造支持；现有命令面不额外扩展 ALTER/DECRBY。
- 扩展 RDB 类型 16 是项目自有格式，不与真实 Redis RDB 互操作；旧类型 8 仅含样本时按旧行为恢复。
- 聚合当前桶只在后续样本使其闭合后输出，与模块一致。

## 验证证据

- 最终差分：174 场景、454 命令，RESP2/RESP3 均 0 非声明差异。
- `go test ./internal/...` 全绿；新增 TS/RDB/DUMP 守卫通过。
- 远程 `bash scripts/remote-test.sh --full`：`cmd/integration` 1215.116s、`regressions` 1013.289s，全部通过。
- 兼容套件：Python 247/247、Node 122/122、redis-cli 93/93。
- gofmt、`go fix -diff`、vet、生产/测试双 lint 均 0 issues；govulncheck 无可达漏洞。
