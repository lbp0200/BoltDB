# JSON 命令族审核报告（2026-12-22）

## 范围与基线

- 命令：JSON.SET / GET / DEL / TYPE / MGET / ARRAPPEND / ARRLEN / OBJKEYS / NUMINCRBY / NUMMULTBY / CLEAR / DEBUG，共 12 条。
- 模块基线：`redis/redis-stack-server:7.4.0-v8@sha256:798ab84d…742a`，Redis 7.4.7、RedisJSON 2.8.9。
- 共享核心语义继续沿用 Redis 8.2.1；模块专属语义以 RedisJSON 2.8.9 为准。
- 差分：RESP2 + RESP3，204 个场景、446 次命令。初版 211 处差异，最终 **0 处非声明差异**。

## 主要修复

| 类别 | 修复 |
|---|---|
| JSONPath | 支持根路径、字段、数组下标、负下标与直接子级通配符；区分 legacy path 与 `$` JSONPath；嵌套 SET/GET/DEL/TYPE/数组与对象操作统一路径引擎 |
| 返回形态 | JSON.GET 单/多路径、多路径对象；TYPE、ARRAPPEND、ARRLEN、OBJKEYS、NUM* 的 JSONPath 数组与 Null；RESP3 TYPE 外层数组、NUM 的 Int/Double |
| 条件与错误 | SET NX/XX 空转返回 Null、NX+XX/未知选项报 syntax error；小写 arity；RedisJSON 专用 wrong-type、缺失 key/path 与参数错误文案 |
| 数组语义 | ARRAPPEND 校验每个 JSON 值；ARRLEN/OBJKEYS 非目标类型在 JSONPath 下返回 Null；DEL 数组下标真正压缩元素而非写 null；多 path DEL 与 2.8 行为一致 |
| 数值 | `json.Number` 保留大整数；整数路径按 64 位尾数避免 float64 截断，浮点路径按 double 算术；0.1+0.2 与 9007199254740993+1 均逐值对齐 |
| CLEAR / DEBUG | CLEAR 对象→`{}`、数组→`[]`、数值→0；DEBUG MEMORY 缺失 key=0、JSONPath 返回数组 |
| 跨路径 | 保留 TTL；COPY 不再把根文档多包一层数组；直接命令与复制重放共用实现；RESP2/RESP3 均覆盖 |

## 回归守卫

- `internal/server/json_audit_fixes_test.go`：路径形态、NX/XX、数组删除、数值、RESP3、TTL、错误与 DUMP/重放。
- 更新旧 store/server/integration 断言，保留旧 store API 与 go-redis RESP3 Map 兼容检查。
- 临时差分探针：`/tmp/p3_json_probe.py` + `/tmp/p3_resp_client.py`（2.16 隔离实例）。

## 声明差异与边界

- 路径引擎覆盖本项目命令所需的字段、下标、负下标与直接子级通配符；不宣称完整实现递归下降、过滤表达式、slice/union、脚本化 JSONPath 或任意引号字段名。
- `JSON.DEBUG MEMORY` 是 BoltDB 自有序列化长度估算，不与 RedisJSON 的内存字节数一致；只保证返回形态与路径语义。
- 对象字段输出顺序不作为兼容契约；多路径 GET 按 JSON 对象语义比较，不依赖键顺序。
- DUMP/RDB 仍为项目自有格式，不与真实 Redis 互操作。
- 当前审核范围是现有 12 条命令，不扩展 ARRINSERT/ARRPOP/STRAPPEND 等未实现命令面。

## 验证证据

- 最终差分：204 场景、446 命令，RESP2/RESP3 均 0 非声明差异。
- `go test ./internal/...` 全绿；新增 JSON/复制/DUMP 守卫通过。
- 远程 `bash scripts/remote-test.sh --full`：`cmd/integration` 1215.116s、`regressions` 1013.289s，全部通过。
- 兼容套件：Python 247/247、Node 122/122、redis-cli 93/93。
- gofmt、`go fix -diff`、vet、生产/测试双 lint 均 0 issues；govulncheck 无可达漏洞。
