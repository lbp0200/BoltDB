package server

import (
	"fmt"
	"strings"

	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/lbp0200/BoltDB/internal/replication"
)

// allDispatchCommands 包含 handler_dispatch.go switch 中所有已注册的命令。
// 用于启动时校验 isWriteCommand 一致性。
var allDispatchCommands = map[string]bool{
	"PING": true, "COMMAND": true, "QUIT": true, "ROLE": true, "ECHO": true,
	"ACL": true, "CLIENT": true, "AUTH": true, "HELLO": true,
	"SET": true, "GET": true, "GETDEL": true, "GETEX": true,
	"SETEX": true, "PSETEX": true, "SETNX": true, "GETSET": true,
	"MGET": true, "MSET": true, "MSETNX": true,
	"INCR": true, "INCRBY": true, "DECR": true, "DECRBY": true,
	"INCRBYFLOAT": true, "APPEND": true, "STRLEN": true,
	"SETBIT": true, "GETBIT": true, "BITCOUNT": true, "BITOP": true,
	"BITFIELD": true, "BITFIELD_RO": true, "BITPOS": true, "BITLEN": true,
	"GETRANGE": true, "SETRANGE": true, "SUBSTR": true,
	"UNLINK": true, "DEL": true, "EXISTS": true,
	"PFADD": true, "PFCOUNT": true, "PFMERGE": true, "PFINFO": true,
	"TYPE": true, "DUMP": true, "RESTORE": true, "OBJECT": true,
	"EXPIRE": true, "EXPIREAT": true, "PEXPIRE": true, "PEXPIREAT": true,
	"TTL": true, "PTTL": true, "EXPIRETIME": true, "PEXPIRETIME": true, "PERSIST": true,
	"RENAME": true, "RENAMENX": true, "COPY": true, "SWAPDB": true,
	"TOUCH": true, "SHUTDOWN": true,
	"KEYS": true, "SCAN": true, "RANDOMKEY": true,
	"LPUSH": true, "RPUSH": true, "LPOP": true, "RPOP": true,
	"LLEN": true, "LINDEX": true, "LRANGE": true, "LSET": true,
	"LTRIM": true, "LINSERT": true, "LPOS": true, "LCS": true, "LREM": true,
	"RPOPLPUSH": true, "LMOVE": true, "BLMOVE": true,
	"LPUSHX": true, "RPUSHX": true, "BLPOP": true, "BRPOP": true, "BRPOPLPUSH": true,
	"HSET": true, "HGET": true, "HDEL": true, "HLEN": true,
	"HGETALL": true, "HEXISTS": true, "HKEYS": true, "HVALS": true,
	"HMSET": true, "HMGET": true, "HSETNX": true,
	"HINCRBY": true, "HINCRBYFLOAT": true, "HSTRLEN": true,
	"HRANDFIELD": true,
	"HTTL":       true, "HPTTL": true, "HEXPIRETIME": true, "HPEXPIRETIME": true,
	"HEXPIRE": true, "HPEXPIRE": true, "HEXPIREAT": true, "HPEXPIREAT": true,
	"HPERSIST": true, "HGETDEL": true, "HSETEX": true, "HGETEX": true,
	"SADD": true, "SREM": true, "SCARD": true, "SISMEMBER": true,
	"SMEMBERS": true, "SPOP": true, "SRANDMEMBER": true, "SMOVE": true,
	"SINTER": true, "SUNION": true, "SDIFF": true, "SINTERSTORE": true,
	"SMISMEMBER": true, "SINTERCARD": true, "SUNIONSTORE": true, "SDIFFSTORE": true, "SSCAN": true,
	"HSCAN": true,
	"ZADD":  true, "ZREM": true, "ZREMRANGEBYRANK": true, "ZREMRANGEBYSCORE": true,
	"ZPOPMAX": true, "ZPOPMIN": true, "BZPOPMAX": true, "BZPOPMIN": true,
	"ZCARD": true, "ZSCORE": true, "ZRANK": true, "ZREVRANK": true,
	"ZCOUNT": true, "ZMSCORE": true,
	"ZRANGE": true, "ZREVRANGE": true, "ZRANGEBYSCORE": true, "ZREVRANGEBYSCORE": true,
	"ZINCRBY": true, "ZRANDMEMBER": true,
	"LMPOP": true, "ZMPOP": true, "BZMPOP": true, "BLMPOP": true,
	"ZUNIONSTORE": true, "ZINTERSTORE": true, "ZDIFFSTORE": true,
	"ZDIFF": true, "ZINTER": true, "ZINTERCARD": true, "ZUNION": true,
	"ZLEXCOUNT": true, "ZRANGEBYLEX": true, "ZREVRANGEBYLEX": true,
	"ZREMRANGEBYLEX": true, "ZSCAN": true,
	"ASKING": true, "CLUSTER": true, "CONFIG": true,
	"REPLICAOF": true, "SLAVEOF": true, "REPLCONF": true, "INFO": true,
	"SAVE": true, "BGSAVE": true, "BGREWRITEAOF": true, "LASTSAVE": true, "DBSIZE": true, "TIME": true,
	"RESET": true, "WAITAOF": true,
	"FAILOVER":       true,
	"RESTORE-ASKING": true,
	"PSYNC":          true, "SYNC": true,
	"FLUSHDB": true, "FLUSHALL": true, "SELECT": true, "MOVE": true,
	"WAIT": true, "SLOWLOG": true, "MEMORY": true, "MODULE": true,
	"LOLWUT": true, "LATENCY": true, "READONLY": true, "READWRITE": true,
	"ZRANGESTORE": true, "PUBLISH": true,
	"SUBSCRIBE": true, "PSUBSCRIBE": true, "UNSUBSCRIBE": true,
	"PUNSUBSCRIBE": true, "PUBSUB": true,
	"SSUBSCRIBE": true, "SUNSUBSCRIBE": true, "SPUBLISH": true,
	"MULTI": true, "EXEC": true, "DISCARD": true, "WATCH": true, "UNWATCH": true,
	"GEOADD": true, "GEOPOS": true, "GEOHASH": true, "GEODIST": true,
	"GEORADIUS": true, "GEOSEARCH": true, "GEOSEARCHSTORE": true,
	"GEORADIUS_RO": true, "GEORADIUSBYMEMBER": true, "GEORADIUSBYMEMBER_RO": true,
	"SORT_RO": true,
	"XADD":    true, "XLEN": true, "XREAD": true, "XRANGE": true, "XREVRANGE": true,
	"XDEL": true, "XACK": true, "XACKDEL": true, "XDELEX": true,
	"XNACK": true, "XSETID": true, "XCFGSET": true, "XGROUP": true,
	"XREADGROUP": true, "XCLAIM": true, "XAUTOCLAIM": true,
	"XPENDING": true, "XINFO": true, "XTRIM": true,
	"SORT":     true,
	"JSON.SET": true, "JSON.GET": true, "JSON.DEL": true, "JSON.TYPE": true,
	"JSON.MGET": true, "JSON.ARRAPPEND": true, "JSON.ARRLEN": true,
	"JSON.OBJKEYS": true, "JSON.NUMINCRBY": true, "JSON.NUMMULTBY": true,
	"JSON.CLEAR": true, "JSON.DEBUG": true,
	"TS.CREATE": true, "TS.ADD": true, "TS.GET": true, "TS.RANGE": true,
	"TS.DEL": true, "TS.INFO": true, "TS.LEN": true,
	"TS.MGET": true, "TS.REVRANGE": true, "TS.MRANGE": true, "TS.MREVRANGE": true,
	"TS.QUERYINDEX": true, "TS.MADD": true, "TS.INCRBY": true,
	"TS.CREATERULE": true, "TS.DELETERULE": true,
	"VADD": true, "VREM": true, "VSIM": true, "VDIM": true, "VCARD": true,
	"VEMB": true, "VLINKS": true, "VINFO": true, "VSETATTR": true, "VGETATTR": true,
	"VRANDMEMBER": true, "VISMEMBER": true,
	"EVAL": true, "EVALSHA": true, "EVAL_RO": true, "EVALSHA_RO": true, "SCRIPT": true,
	"FUNCTION": true, "FCALL": true, "FCALL_RO": true,
	"MIGRATE": true, "DEBUG": true, "MONITOR": true,
}

// ValidateWriteCommandConsistency 启动时校验 isWriteCommand 与 dispatch switch 一致性。
// 如果 isWriteCommand 中的命令在 dispatch switch 中不存在，说明该命令永远不会被复制——panic。
func ValidateWriteCommandConsistency() error {
	writeCmds := getWriteCommandSet()
	missing := []string{}
	for cmd := range writeCmds {
		if !allDispatchCommands[cmd] {
			missing = append(missing, cmd)
		}
	}
	if len(missing) > 0 {
		return fmt.Errorf("isWriteCommand contains commands not in dispatch switch (will never be replicated): %v", missing)
	}
	return nil
}

// isWriteCommand 检查是否是写命令
func isWriteCommand(cmd string) bool {
	return writeCommandSet[cmd]
}

// shouldPropagateCommand reports whether a successful write should enter the
// replication stream via processRequest/EXEC.
//
// Excluded:
//   - control/admin commands that are never stream-replicated
//   - SPOP: store logs canonical SREM of the actual popped members in the same
//     commitTS txn (single path) — raw SPOP would pop different members on slave
//   - commands in replication.ReplicatedCommandsExcluded (no slave handler yet,
//     or external side effects) — propagating them causes FULLRESYNC thrash
func shouldPropagateCommand(cmd string) bool {
	switch cmd {
	case "REPLICAOF", "PSYNC", "REPLCONF", "SPOP":
		return false
	}
	if _, excluded := replication.IsReplicationExcluded(cmd); excluded {
		return false
	}
	return true
}

// isErrorResponse reports whether resp is a Redis error reply.
// Failed master writes must not enter the backlog (see processRequest).
func isErrorResponse(resp proto.RESP) bool {
	if resp == nil {
		return true
	}
	switch resp.(type) {
	case *proto.Error, proto.Error:
		return true
	default:
		return false
	}
}

// isPositiveIntegerResp reports whether resp is a RESP integer reply with value
// 1 (a "successfully wrote" signal). Conditional EXPIRE/PEXPIRE (NX/XX/GT/LT)
// return 0 when the condition rejects the write; in that case the master did
// NOT set a TTL and must not propagate the canonicalized PEXPIREAT (which would
// force the rejected absolute expiry onto the replica).
func isPositiveIntegerResp(resp proto.RESP) bool {
	if resp == nil {
		return false
	}
	if intResp, ok := resp.(*proto.Integer); ok {
		return int64(*intResp) == 1
	}
	return false
}

// writeCommandSet 是写命令集合（与 isWriteCommand 相同）。
// 只读：isWriteCommand 在每条命令的热路径上会被调用多次，
// 以前每次调用都重新构造 ~100 项的 map（~6KB/op），改为包级只读表。
var writeCommandSet = map[string]bool{
	"SET": true, "SETEX": true, "PSETEX": true, "SETNX": true,
	"GETSET": true, "MSET": true, "MSETNX": true,
	"INCR": true, "INCRBY": true, "DECR": true, "DECRBY": true,
	"INCRBYFLOAT": true, "APPEND": true, "SETRANGE": true, "SETBIT": true,
	"GETDEL": true, "GETEX": true,
	"BITOP": true, "BITFIELD": true,
	"COPY": true,
	"DEL":  true, "UNLINK": true, "EXPIRE": true, "EXPIREAT": true,
	"PEXPIRE": true, "PEXPIREAT": true, "PERSIST": true,
	"RENAME": true, "RENAMENX": true,
	"LPUSH": true, "RPUSH": true, "LPOP": true, "RPOP": true,
	"LSET": true, "LTRIM": true, "LINSERT": true, "LREM": true,
	"RPOPLPUSH": true, "LPUSHX": true, "RPUSHX": true,
	"LMOVE": true, "BLMOVE": true, "BRPOPLPUSH": true,
	"BLPOP": true, "BRPOP": true, "BLMPOP": true,
	"HSET": true, "HDEL": true, "HMSET": true, "HSETNX": true,
	"HINCRBY": true, "HINCRBYFLOAT": true,
	"SADD": true, "SREM": true, "SMOVE": true, "SPOP": true,
	"SINTERSTORE": true, "SUNIONSTORE": true, "SDIFFSTORE": true,
	"ZADD": true, "ZREM": true, "ZINCRBY": true,
	"ZPOPMAX": true, "ZPOPMIN": true, "ZMPOP": true, "BZMPOP": true, "LMPOP": true,
	"ZREMRANGEBYRANK": true, "ZREMRANGEBYSCORE": true, "ZREMRANGEBYLEX": true,
	"ZUNIONSTORE": true, "ZINTERSTORE": true, "ZDIFFSTORE": true,
	"ZRANGESTORE": true,
	"PFADD":       true, "PFMERGE": true,
	"GEOADD": true, "GEOSEARCHSTORE": true,
	"XADD": true, "XDEL": true, "XACK": true,
	"XCLAIM": true, "XGROUP": true, "XTRIM": true,
	// XREADGROUP mutates PEL / LastDeliveredID — must replicate or XCLAIM/XACK diverge
	"XREADGROUP": true,
	"XACKDEL":    true, "XDELEX": true, "XNACK": true, "XSETID": true, "XCFGSET": true,
	"SWAPDB": true, "MOVE": true,
	"PUBLISH":  true,
	"JSON.SET": true, "JSON.DEL": true, "JSON.ARRAPPEND": true,
	"JSON.NUMINCRBY": true, "JSON.NUMMULTBY": true, "JSON.CLEAR": true,
	"TS.CREATE": true, "TS.ADD": true, "TS.DEL": true,
	"TS.MADD": true, "TS.INCRBY": true, "TS.CREATERULE": true, "TS.DELETERULE": true,
	"RESTORE": true, "RESTORE-ASKING": true, "MIGRATE": true, "FLUSHDB": true, "FLUSHALL": true,
	"XAUTOCLAIM": true, "SORT": true,
	"BZPOPMAX": true, "BZPOPMIN": true,
	"VADD": true, "VREM": true, "VSETATTR": true,
}

// getWriteCommandSet 返回写命令集合（与 isWriteCommand 相同）。
// 返回值只读，调用方不得修改。
func getWriteCommandSet() map[string]bool {
	return writeCommandSet
}

// handleFAILOVER 实现 FAILOVER 的 Redis 选项语法与副本前置条件。
//
// BoltDB 无哨兵/自动故障转移：ABORT 无进行中故障转移报错；有副本但无 TO
// 时返回不支持错误；TO host port 时当前 master 转为目标节点的副本（等价于
// REPLICAOF host port）。FORCE/TIMEOUT 被解析但不改变该简化模型。
func (h *Handler) handleFAILOVER(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if h.Replication == nil {
		return proto.NewError("ERR replication not enabled")
	}

	// ABORT 必须独占整个命令（Redis 语法）。
	for _, arg := range args {
		if strings.EqualFold(string(arg), "ABORT") {
			if len(args) != 1 {
				return proto.NewError("ERR syntax error")
			}
			return proto.NewError("ERR No failover in progress.")
		}
	}

	toHost, toPort := "", ""
	seenTO := false
	for len(args) > 0 {
		opt := strings.ToUpper(string(args[0]))
		args = args[1:]
		switch opt {
		case "TO":
			if seenTO || len(args) < 2 {
				return proto.NewError("ERR syntax error")
			}
			seenTO = true
			toHost = string(args[0])
			toPort = string(args[1])
			port, valid := parseRedisInteger(args[1])
			if !valid || port < 0 || port > 65535 {
				return proto.NewError("ERR value is not an integer or out of range")
			}
			args = args[2:]
		case "FORCE":
			// 简化故障转移模型中 FORCE 不改变行为。
		case "TIMEOUT":
			if len(args) < 1 {
				return proto.NewError("ERR syntax error")
			}
			timeout, valid := parseRedisInteger(args[0])
			if !valid {
				return proto.NewError("ERR value is not an integer or out of range")
			}
			if timeout <= 0 {
				return proto.NewError("ERR FAILOVER timeout must be greater than 0")
			}
			args = args[1:]
		default:
			return proto.NewError("ERR syntax error")
		}
	}

	if h.Replication.GetSlaveCount() == 0 {
		return proto.NewError("ERR FAILOVER requires connected replicas.")
	}
	if toHost == "" {
		return proto.NewError("ERR FAILOVER without TO is not supported (no sentinel/auto-failover)")
	}

	// 当前 master 转为新 master 的副本。
	if err := replication.StartSlaveReplication(h.Replication, h.Db, toHost+":"+toPort); err != nil {
		return wrapLogError(err)
	}
	return proto.OK
}
