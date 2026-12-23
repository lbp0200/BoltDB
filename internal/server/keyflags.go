package server

import "github.com/lbp0200/BoltDB/internal/acl"

// COMMAND GETKEYSANDFLAGS 的 key-spec 访问模式元数据层。
//
// 设计约束（与 ACL 权限模型的根本区别，勿互推）：
//   - ACL 的 NeedRead/NeedWrite 来自命令的 readonly/write flag，是**鉴权**视角；
//   - 本层的访问模式 RO/OW/RW/RM 与行为 access/update/insert/delete 是 Redis
//     key-spec 元数据，描述对 key 的实际访问。二者不同：HSET 鉴权只需 write，
//     但访问模式是 RW；ZADD 鉴权 write-only，访问模式也是 RW update（非 OW）。
//
// 复用策略：key 定位与 src/dest 角色复用 commandCatalog.keyRequirements（含
// SORT STORE/XREAD STREAMS/GEORADIUS STORE 等动态提取器），以 req 的
// NeedRead/NeedWrite 组合作为**角色索引**（readOnly/writeOnly/readWrite/any），
// 但 flags 值由各命令在下表独立定义，不从 ACL 推导。
type keyAccessFlag struct {
	mode      string   // "RO" | "OW" | "RW" | "RM"
	behaviors []string // "access" | "update" | "insert" | "delete"
}

// keyFlagRule 给出命令的 key flags。uniform 非零时所有 key 统一（单 key 命令或
// 多 key 同 flag 命令，与 ACL 的 read/write 角色无关）；否则按 key 在命令中的角色
// （ro=readOnly，wo=writeOnly，rw=readWrite，any=未分类）区分 src/dest。
// 零值（mode==""）表示未定义，回落默认。
type keyFlagRule struct {
	uniform         keyAccessFlag
	ro, wo, rw, any keyAccessFlag
}

// 常用 flag 组合（值语义，可被多命令共享，不可原地修改 behaviors）。
var (
	kfROAccess = keyAccessFlag{"RO", []string{"access"}}
	kfROOnly   = keyAccessFlag{"RO", nil}
	kfOWUpdate = keyAccessFlag{"OW", []string{"update"}}
	kfOWInsert = keyAccessFlag{"OW", []string{"insert"}}
	kfRWUpdate = keyAccessFlag{"RW", []string{"update"}}
	kfRWInsert = keyAccessFlag{"RW", []string{"insert"}}
	kfRWDelete = keyAccessFlag{"RW", []string{"delete"}}
	kfRWAccess = keyAccessFlag{"RW", []string{"access"}}
	kfRWAccUpd = keyAccessFlag{"RW", []string{"access", "update"}}
	kfRWAccDel = keyAccessFlag{"RW", []string{"access", "delete"}}
	kfRWAccIns = keyAccessFlag{"RW", []string{"access", "insert"}}
	kfRMDelete = keyAccessFlag{"RM", []string{"delete"}}
)

// ruleU：单 key 命令或多 key 同 flag 命令，所有 key 统一 flags。
func ruleU(f keyAccessFlag) keyFlagRule { return keyFlagRule{uniform: f} }

// storeRule：dest 覆盖写 + 源只读（SINTERSTORE/BITOP/ZRANGESTORE/COPY 等）。
func storeRule(dest keyAccessFlag) keyFlagRule {
	return keyFlagRule{wo: dest, ro: kfROAccess}
}

// moveRule：src 读删 + dest 写（LMOVE/RENAME/SMOVE 等）。
func moveRule(dest keyAccessFlag) keyFlagRule {
	return keyFlagRule{rw: kfRWAccDel, wo: dest}
}

// commandKeyFlagRules 是按命令（leaf）的访问模式元数据表。
var commandKeyFlagRules = map[string]keyFlagRule{
	// ---- String ----
	"get": ruleU(kfROAccess), "mget": ruleU(kfROAccess),
	"getrange": ruleU(kfROAccess), "substr": ruleU(kfROAccess),
	"strlen": ruleU(kfROOnly), "lcs": ruleU(kfROAccess),
	"set":      {wo: kfOWUpdate, rw: kfRWAccUpd}, // SET ... GET 时 readWrite
	"setnx":    ruleU(kfOWInsert),
	"setex":    ruleU(kfOWUpdate),
	"psetex":   ruleU(kfOWUpdate),
	"mset":     ruleU(kfOWUpdate),
	"msetnx":   ruleU(kfOWInsert),
	"getset":   ruleU(kfRWAccUpd),
	"getdel":   ruleU(kfRWAccDel),
	"getex":    ruleU(kfRWAccUpd),
	"append":   ruleU(kfRWInsert),
	"setrange": ruleU(kfRWUpdate),
	"incr":     ruleU(kfRWAccUpd), "decr": ruleU(kfRWAccUpd),
	"incrby": ruleU(kfRWAccUpd), "decrby": ruleU(kfRWAccUpd),
	"incrbyfloat": ruleU(kfRWAccUpd),

	// ---- Bitmap ----
	"setbit": ruleU(kfRWAccUpd), "getbit": ruleU(kfROAccess),
	"bitcount": ruleU(kfROAccess), "bitpos": ruleU(kfROAccess),
	"bitlen":      ruleU(kfROAccess),
	"bitop":       storeRule(kfOWUpdate),
	"bitfield":    {ro: kfROAccess, wo: kfRWAccUpd, rw: kfRWAccUpd},
	"bitfield_ro": ruleU(kfROAccess),

	// ---- Generic / keyspace ----
	"del": ruleU(kfRMDelete), "unlink": ruleU(kfRMDelete),
	"exists": ruleU(kfROOnly), "type": ruleU(kfROOnly), "touch": ruleU(kfROOnly),
	"expire": ruleU(kfRWUpdate), "pexpire": ruleU(kfRWUpdate),
	"expireat": ruleU(kfRWUpdate), "pexpireat": ruleU(kfRWUpdate),
	"persist": ruleU(kfRWUpdate),
	"ttl":     ruleU(kfROAccess), "pttl": ruleU(kfROAccess),
	"expiretime": ruleU(kfROAccess), "pexpiretime": ruleU(kfROAccess),
	"dump":            ruleU(kfROAccess),
	"restore":         ruleU(kfOWUpdate),
	"move":            ruleU(kfRWAccUpd),
	"rename":          moveRule(kfOWUpdate),
	"renamenx":        moveRule(kfOWInsert),
	"copy":            storeRule(kfOWUpdate),
	"sort":            storeRule(kfOWUpdate),
	"sort_ro":         ruleU(kfROAccess),
	"migrate":         ruleU(kfRWAccDel),
	"object|encoding": ruleU(kfROOnly), "object|refcount": ruleU(kfROOnly),
	"object|freq": ruleU(kfROOnly), "object|idletime": ruleU(kfROOnly),
	"memory|usage": ruleU(kfROOnly),

	// ---- Hash ----
	"hset": ruleU(kfRWUpdate), "hmset": ruleU(kfRWUpdate),
	"hsetnx": ruleU(kfRWInsert), "hsetex": ruleU(kfRWUpdate),
	"hdel": ruleU(kfRWDelete), "hgetdel": ruleU(kfRWAccDel),
	"hgetex":  ruleU(kfRWAccUpd),
	"hincrby": ruleU(kfRWAccUpd), "hincrbyfloat": ruleU(kfRWAccUpd),
	"hexpire": ruleU(kfRWUpdate), "hpexpire": ruleU(kfRWUpdate),
	"hexpireat": ruleU(kfRWUpdate), "hpexpireat": ruleU(kfRWUpdate),
	"hpersist": ruleU(kfRWUpdate),
	"hget":     ruleU(kfROAccess), "hmget": ruleU(kfROAccess),
	"hgetall": ruleU(kfROAccess), "hkeys": ruleU(kfROAccess),
	"hvals": ruleU(kfROAccess), "hlen": ruleU(kfROOnly),
	"hexists": ruleU(kfROOnly), "hrandfield": ruleU(kfROAccess),
	"hscan":   ruleU(kfROAccess),
	"hstrlen": ruleU(kfROOnly),
	"httl":    ruleU(kfROAccess), "hpttl": ruleU(kfROAccess),
	"hexpiretime": ruleU(kfROAccess), "hpexpiretime": ruleU(kfROAccess),

	// ---- List ----
	"lpush": ruleU(kfRWInsert), "rpush": ruleU(kfRWInsert),
	"lpushx": ruleU(kfRWInsert), "rpushx": ruleU(kfRWInsert),
	"lpop": ruleU(kfRWAccDel), "rpop": ruleU(kfRWAccDel),
	"blpop": ruleU(kfRWAccDel), "brpop": ruleU(kfRWAccDel),
	"lset":    ruleU(kfRWUpdate),
	"linsert": ruleU(kfRWInsert),
	"lrem":    ruleU(kfRWDelete), "ltrim": ruleU(kfRWDelete),
	"lmove":      moveRule(kfRWInsert),
	"rpoplpush":  moveRule(kfRWInsert),
	"blmove":     moveRule(kfRWInsert),
	"brpoplpush": moveRule(kfRWInsert),
	"lmpop":      {rw: kfRWAccDel}, "blmpop": {rw: kfRWAccDel},
	"llen": ruleU(kfROOnly), "lrange": ruleU(kfROAccess),
	"lindex": ruleU(kfROAccess), "lpos": ruleU(kfROAccess),

	// ---- Set ----
	"sadd": ruleU(kfRWInsert), "srem": ruleU(kfRWDelete),
	"spop": ruleU(kfRWAccDel), "smove": moveRule(kfRWInsert),
	"smembers": ruleU(kfROAccess), "sismember": ruleU(kfROOnly),
	"smismember": ruleU(kfROAccess), "scard": ruleU(kfROOnly),
	"srandmember": ruleU(kfROAccess), "sscan": ruleU(kfROAccess),
	"sinter": ruleU(kfROAccess), "sunion": ruleU(kfROAccess),
	"sdiff": ruleU(kfROAccess), "sintercard": ruleU(kfROAccess),
	"sinterstore": storeRule(kfOWUpdate),
	"sunionstore": storeRule(kfOWUpdate),
	"sdiffstore":  storeRule(kfOWUpdate),

	// ---- Sorted Set ----
	"zadd": ruleU(kfRWUpdate), "zincrby": ruleU(kfRWAccUpd),
	"zrem":           ruleU(kfRWDelete),
	"zremrangebylex": ruleU(kfRWDelete), "zremrangebyrank": ruleU(kfRWDelete),
	"zremrangebyscore": ruleU(kfRWDelete),
	"zpopmin":          ruleU(kfRWAccDel), "zpopmax": ruleU(kfRWAccDel),
	"bzpopmin": ruleU(kfRWAccDel), "bzpopmax": ruleU(kfRWAccDel),
	"zmpop": {rw: kfRWAccDel}, "bzmpop": {rw: kfRWAccDel},
	"zscore": ruleU(kfROAccess), "zmscore": ruleU(kfROAccess),
	"zcard": ruleU(kfROOnly), "zcount": ruleU(kfROAccess),
	"zlexcount": ruleU(kfROAccess), "zrank": ruleU(kfROAccess),
	"zrevrank": ruleU(kfROAccess), "zrandmember": ruleU(kfROAccess),
	"zscan":  ruleU(kfROAccess),
	"zrange": ruleU(kfROAccess), "zrangebylex": ruleU(kfROAccess),
	"zrangebyscore": ruleU(kfROAccess), "zrevrange": ruleU(kfROAccess),
	"zrevrangebylex": ruleU(kfROAccess), "zrevrangebyscore": ruleU(kfROAccess),
	"zdiff": ruleU(kfROAccess), "zinter": ruleU(kfROAccess),
	"zunion": ruleU(kfROAccess), "zintercard": ruleU(kfROAccess),
	"zunionstore": storeRule(kfOWUpdate), "zinterstore": storeRule(kfOWUpdate),
	"zdiffstore": storeRule(kfOWUpdate), "zrangestore": storeRule(kfOWUpdate),

	// ---- Stream ----
	"xadd": ruleU(kfRWUpdate), "xread": ruleU(kfROAccess),
	"xreadgroup": ruleU(kfROAccess),
	"xdel":       ruleU(kfRWDelete), "xdelex": ruleU(kfRWDelete),
	"xtrim": ruleU(kfRWDelete),
	"xack":  ruleU(kfRWUpdate), "xackdel": ruleU(kfRWDelete),
	"xclaim": ruleU(kfRWUpdate), "xautoclaim": ruleU(kfRWDelete),
	"xsetid": ruleU(kfRWUpdate),
	"xlen":   ruleU(kfROOnly),
	"xrange": ruleU(kfROAccess), "xrevrange": ruleU(kfROAccess),
	"xpending":              ruleU(kfROAccess),
	"xgroup|create":         ruleU(kfRWInsert),
	"xgroup|setid":          ruleU(kfRWUpdate),
	"xgroup|destroy":        ruleU(kfRWDelete),
	"xgroup|createconsumer": ruleU(kfRWInsert),
	"xgroup|delconsumer":    ruleU(kfRWDelete),
	"xinfo|stream":          ruleU(kfROAccess),
	"xinfo|groups":          ruleU(kfROAccess),
	"xinfo|consumers":       ruleU(kfROAccess),

	// ---- HyperLogLog ----
	"pfadd": ruleU(kfRWInsert),
	// PFCOUNT 的 key-spec 为 RW access（可能规范化的缓存表示，Redis 实测如此）。
	"pfcount": ruleU(kfRWAccess),
	"pfmerge": {rw: kfRWAccIns, ro: kfROAccess},
	"pfinfo":  ruleU(kfROAccess),

	// ---- Geo ----
	"geoadd":  ruleU(kfRWUpdate),
	"geodist": ruleU(kfROAccess), "geohash": ruleU(kfROAccess),
	"geopos": ruleU(kfROAccess), "geosearch": ruleU(kfROAccess),
	"georadius": storeRule(kfOWUpdate), "georadiusbymember": storeRule(kfOWUpdate),
	"georadius_ro": ruleU(kfROAccess), "georadiusbymember_ro": ruleU(kfROAccess),
	"geosearchstore": storeRule(kfOWUpdate),

	// ---- JSON（BoltDB 内置扩展；标准 Redis 无模块，以下为声明性语义，无法实测差分）----
	"json.set": ruleU(kfRWUpdate), "json.del": ruleU(kfRWDelete),
	"json.clear": ruleU(kfRWUpdate), "json.arrappend": ruleU(kfRWInsert),
	"json.numincrby": ruleU(kfRWAccUpd), "json.nummultby": ruleU(kfRWAccUpd),
	"json.get": ruleU(kfROAccess), "json.type": ruleU(kfROAccess),
	"json.arrlen": ruleU(kfROAccess), "json.objkeys": ruleU(kfROAccess),
	"json.mget": ruleU(kfROAccess), "json.debug": ruleU(kfROAccess),

	// ---- TimeSeries（BoltDB 内置扩展；声明性语义，无法实测差分）----
	"ts.create": ruleU(kfOWUpdate), "ts.add": ruleU(kfRWUpdate),
	"ts.incrby": ruleU(kfRWAccUpd), "ts.del": ruleU(kfRWDelete),
	"ts.get": ruleU(kfROAccess), "ts.range": ruleU(kfROAccess),
	"ts.revrange": ruleU(kfROAccess), "ts.info": ruleU(kfROAccess),
	"ts.len": ruleU(kfROAccess),

	// ---- BoltDB 扩展 Stream ----
	"xcfgset": ruleU(kfRWUpdate), "xnack": ruleU(kfRWAccUpd),
}

// defaultKeyFlag 是表未覆盖命令/角色的保守回落（差分驱动补全，不应长期依赖）。
func defaultKeyFlag(req acl.KeyRequirement) keyAccessFlag {
	switch {
	case req.NeedRead && req.NeedWrite:
		return kfRWAccUpd
	case req.NeedWrite:
		return kfRWUpdate
	default:
		return kfROAccess
	}
}

// selectKeyFlag 先取 uniform（单 key/同 flag 命令），否则按 req 的角色
// （NeedRead/NeedWrite 组合）在规则中选 src/dest flags。
func (r keyFlagRule) selectKeyFlag(req acl.KeyRequirement) keyAccessFlag {
	if r.uniform.mode != "" {
		return r.uniform
	}
	var f keyAccessFlag
	switch {
	case req.Any:
		f = r.any
	case req.NeedRead && req.NeedWrite:
		f = r.rw
	case req.NeedWrite:
		f = r.wo
	case req.NeedRead:
		f = r.ro
	}
	if f.mode == "" {
		f = defaultKeyFlag(req)
	}
	return f
}
