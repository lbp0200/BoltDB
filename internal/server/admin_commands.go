package server

import (
	"crypto/rand"
	"encoding/hex"
	"slices"
	"strconv"
	"strings"

	"github.com/lbp0200/BoltDB/internal/proto"
)

// aclCategories 是 Redis ACL 的标准类别名（ACL CAT 无参时返回）。
var aclCategories = []string{
	"keyspace", "read", "write", "set", "sortedset", "list", "hash", "string",
	"bitmap", "hyperloglog", "geo", "stream", "pubsub", "admin", "fast", "slow",
	"blocking", "dangerous", "connection", "transaction", "scripting",
}

// aclNoACLFileErr 与 Redis 在未配置 aclfile 时对 ACL SAVE/LOAD 的报错一致。
const aclNoACLFileErr = "ERR This Redis instance is not configured to use an ACL file. You may want to specify users via the ACL SETUSER command and then issue a CONFIG REWRITE (assuming you have a Redis configuration file set) in order to store users in the Redis configuration."

// handleACL 实现 ACL 命令的基本子命令。
//
// BoltDB 为单隐式 default 用户、密码认证模型，无完整 ACL 子系统：
//   - 只读/自省子命令（WHOAMI/LIST/USERS/CAT/GENPASS/LOG/GETUSER）按 Redis 语义返回；
//   - 变更子命令（SETUSER/DELUSER/DRYRUN）返回形状一致的 no-op 响应（声明偏差）；
//   - SAVE/LOAD 返回与 Redis 未配置 aclfile 相同的错误。
func handleACL(state *connState, args [][]byte) proto.RESP {
	if len(args) < 1 {
		return arityError("acl")
	}

	subcommand := strings.ToUpper(string(args[0]))
	switch subcommand {
	case "WHOAMI":
		if len(args) != 1 {
			return arityError("acl|whoami")
		}
		return proto.NewBulkString([]byte("default"))
	case "LIST":
		return &proto.Array{Args: [][]byte{
			[]byte("user default on nopass ~* &* +@all"),
		}}
	case "USERS":
		return &proto.Array{Args: [][]byte{
			[]byte("default"),
		}}
	case "CAT":
		return aclCat(args)
	case "GENPASS":
		return aclGenpass(args)
	case "LOG":
		return aclLog(args)
	case "GETUSER":
		if len(args) != 2 {
			return arityError("acl|getuser")
		}
		return aclGetUser(string(args[1]), state != nil && state.respVersion == 3)
	case "SETUSER":
		if len(args) < 2 {
			return arityError("acl|setuser")
		}
		// 接受的 no-op（无 ACL 子系统）。
		return proto.OK
	case "DELUSER":
		if len(args) < 2 {
			return arityError("acl|deluser")
		}
		// 无持久用户表，恒返回 0（未删除任何用户）。
		return proto.NewInteger(0)
	case "DRYRUN":
		if len(args) < 3 {
			return arityError("acl|dryrun")
		}
		return proto.OK
	case "SAVE", "LOAD":
		return proto.NewError(aclNoACLFileErr)
	case "HELP":
		return &proto.Array{Args: [][]byte{
			[]byte("ACL <subcommand> [<arg> ...]. Subcommands are:"),
			[]byte("CAT [<category>]"),
			[]byte("DELUSER <username> [<username> ...]"),
			[]byte("DRYRUN <username> <command> [<arg> ...]"),
			[]byte("GENPASS [<bits>]"),
			[]byte("GETUSER <username>"),
			[]byte("HELP"),
			[]byte("LIST"),
			[]byte("LOAD"),
			[]byte("LOG [<count> | RESET]"),
			[]byte("SAVE"),
			[]byte("SETUSER <username> [<rule> ...]"),
			[]byte("USERS"),
			[]byte("WHOAMI"),
		}}
	default:
		return unknownSubcommand(string(args[0]), "ACL")
	}
}

// aclCat 实现 ACL CAT [category]。
func aclCat(args [][]byte) proto.RESP {
	if len(args) == 1 {
		out := make([][]byte, len(aclCategories))
		for i, c := range aclCategories {
			out[i] = []byte(c)
		}
		return &proto.Array{Args: out}
	}
	if len(args) != 2 {
		return arityError("acl|cat")
	}
	category := strings.ToLower(strings.TrimPrefix(string(args[1]), "@"))
	valid := slices.Contains(aclCategories, category)
	if !valid {
		return proto.NewError("ERR Unknown category '" + string(args[1]) + "'")
	}
	// 仅可按现有 flags 推导的类别返回真实成员；其余类别返回空数组（声明偏差）。
	var members [][]byte
	for _, c := range commandRegistry {
		if aclCategoryHas(c, category) {
			members = append(members, []byte(strings.ToLower(c.name)))
		}
	}
	return &proto.Array{Args: members}
}

// aclCategoryHas 按 cmdInfo flags 推导部分 ACL 类别成员。
func aclCategoryHas(c cmdInfo, category string) bool {
	has := func(f commandFlag) bool {
		return slices.Contains(c.flags, f)
	}
	switch category {
	case "write":
		return has(flagWrite)
	case "read":
		return has(flagReadonly)
	case "admin":
		return has(flagAdmin)
	case "pubsub":
		return has(flagPubSub)
	default:
		return false
	}
}

// aclGenpass 实现 ACL GENPASS [bits]：返回 bits/4 个十六进制字符（默认 256 位）。
func aclGenpass(args [][]byte) proto.RESP {
	bits := 256
	if len(args) >= 2 {
		b, err := strconv.Atoi(string(args[1]))
		if err != nil {
			return proto.NewError("ERR value is not an integer or out of range")
		}
		bits = b
	}
	if len(args) > 2 {
		return arityError("acl|genpass")
	}
	if bits < 1 || bits > 1024 {
		return proto.NewError("ERR ACL GENPASS argument must be the number of bits, between 1 and 1024")
	}
	// 4 位一个 hex 字符
	nchars := bits / 4
	buf := make([]byte, (nchars+1)/2)
	if _, err := rand.Read(buf); err != nil {
		return proto.NewError("ERR random source unavailable")
	}
	return proto.NewBulkString([]byte(hex.EncodeToString(buf)[:nchars]))
}

// aclLog 实现 ACL LOG [<count>|RESET]：BoltDB 无 ACL 拒绝日志，恒为空。
func aclLog(args [][]byte) proto.RESP {
	if len(args) == 1 {
		return &proto.Array{Args: [][]byte{}}
	}
	if len(args) != 2 {
		return arityError("acl|log")
	}
	if strings.EqualFold(string(args[1]), "RESET") {
		return proto.OK
	}
	if _, err := strconv.Atoi(string(args[1])); err != nil {
		return proto.NewError("ERR value is not an integer or out of range")
	}
	return &proto.Array{Args: [][]byte{}}
}

// aclGetUser 实现 ACL GETUSER <username>。
func aclGetUser(name string, resp3 bool) proto.RESP {
	if name != "default" {
		if resp3 {
			return &proto.Null{}
		}
		return proto.NewBulkString(nil)
	}
	flagElems := []proto.RESP{
		proto.NewBulkString([]byte("on")),
		proto.NewBulkString([]byte("nopass")),
		proto.NewBulkString([]byte("sanitize-payload")),
	}
	var flags proto.RESP = &proto.NestedArray{Elems: flagElems}
	if resp3 {
		flags = &proto.Set{Elems: flagElems}
	}
	elems := []proto.RESP{
		proto.NewBulkString([]byte("flags")),
		flags,
		proto.NewBulkString([]byte("passwords")),
		&proto.Array{Args: [][]byte{}},
		proto.NewBulkString([]byte("commands")),
		proto.NewBulkString([]byte("+@all")),
		proto.NewBulkString([]byte("keys")),
		proto.NewBulkString([]byte("~*")),
		proto.NewBulkString([]byte("channels")),
		proto.NewBulkString([]byte("&*")),
		proto.NewBulkString([]byte("selectors")),
		&proto.Array{Args: [][]byte{}},
	}
	if resp3 {
		return &proto.Map{Elems: elems}
	}
	return &proto.NestedArray{Elems: elems}
}

// handleExpireTime 实现 EXPIRETIME 命令
func (h *Handler) handleExpireTime(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) != 1 {
		return arityError("expiretime")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	expireTime, err := h.Db.ExpireTime(key)
	if err != nil {
		return proto.NewInteger(-2)
	}
	if expireTime == -2 {
		h.recordKeyspaceMiss()
	} else {
		h.recordKeyspaceHit()
	}
	return proto.NewInteger(expireTime)
}

// handlePExpireTime 实现 PEXPIRETIME 命令
func (h *Handler) handlePExpireTime(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) != 1 {
		return arityError("pexpiretime")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	pexpireTime, err := h.Db.PExpireTime(key)
	if err != nil {
		return proto.NewInteger(-2)
	}
	if pexpireTime == -2 {
		h.recordKeyspaceMiss()
	} else {
		h.recordKeyspaceHit()
	}
	return proto.NewInteger(pexpireTime)
}
