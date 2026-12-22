package server

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/lbp0200/BoltDB/internal/acl"
	"github.com/lbp0200/BoltDB/internal/proto"
)

// aclNoACLFileErr 与 Redis 在未配置 aclfile 时对 ACL SAVE/LOAD 的报错一致。
const aclNoACLFileErr = "ERR This Redis instance is not configured to use an ACL file. " +
	"You may want to specify users via the ACL SETUSER command and then issue a CONFIG REWRITE " +
	"(assuming you have a Redis configuration file set) in order to store users in the Redis configuration."

// handleACL 实现 ACL 命令族。
func (h *Handler) handleACL(state *connState, args [][]byte) proto.RESP {
	if len(args) < 1 {
		return arityError("acl")
	}
	subcommand := strings.ToUpper(string(args[0]))
	switch subcommand {
	case "WHOAMI":
		if len(args) != 1 {
			return arityError("acl|whoami")
		}
		name := h.currentUsername(state)
		return proto.NewBulkString([]byte(name))
	case "LIST":
		if len(args) != 1 {
			return arityError("acl|list")
		}
		users := h.ensureACL().Users()
		out := make([][]byte, 0, len(users))
		for _, u := range users {
			out = append(out, []byte(u.ListLine()))
		}
		return &proto.Array{Args: out}
	case "USERS":
		if len(args) != 1 {
			return arityError("acl|users")
		}
		users := h.ensureACL().Users()
		out := make([][]byte, 0, len(users))
		for _, u := range users {
			out = append(out, []byte(u.Name))
		}
		return &proto.Array{Args: out}
	case "CAT":
		return h.aclCat(args)
	case "GENPASS":
		return aclGenpass(args)
	case "LOG":
		return h.aclLog(args)
	case "GETUSER":
		if len(args) != 2 {
			return arityError("acl|getuser")
		}
		return aclGetUserRESP(h.ensureACL().GetUser(string(args[1])), state != nil && state.respVersion == 3)
	case "SETUSER":
		if len(args) < 2 {
			return arityError("acl|setuser")
		}
		rules := make([]string, len(args)-2)
		for i := 2; i < len(args); i++ {
			rules[i-2] = string(args[i])
		}
		if err := h.ensureACL().SetUser(string(args[1]), rules); err != nil {
			return proto.NewError("ERR " + err.Error())
		}
		h.reconcileUserSessions(string(args[1]), rules)
		return proto.OK
	case "DELUSER":
		if len(args) < 2 {
			return arityError("acl|deluser")
		}
		for _, arg := range args[1:] {
			if string(arg) == "default" {
				return proto.NewError("ERR The 'default' user cannot be removed")
			}
		}
		names := make([]string, 0, len(args)-1)
		for _, arg := range args[1:] {
			names = append(names, string(arg))
		}
		deleted := h.ensureACL().DeleteUsers(names)
		h.disconnectUserSessions(deleted)
		return proto.NewInteger(int64(len(deleted)))
	case "DRYRUN":
		return h.aclDryRun(args)
	case "SAVE":
		if len(args) != 1 {
			return arityError("acl|save")
		}
		if err := h.ensureACL().Save(); err != nil {
			return aclFileError(err)
		}
		return proto.OK
	case "LOAD":
		if len(args) != 1 {
			return arityError("acl|load")
		}
		if err := h.ensureACL().Load(); err != nil {
			return aclFileError(err)
		}
		return proto.OK
	case "HELP":
		return &proto.Array{Args: [][]byte{
			[]byte("ACL <subcommand> [<arg> [value] [opt] ...]. Subcommands are:"),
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

func aclFileError(err error) proto.RESP {
	if errors.Is(err, acl.ErrNoACLFile) {
		return proto.NewError(aclNoACLFileErr)
	}
	return proto.NewError("ERR " + err.Error())
}

func (h *Handler) aclCat(args [][]byte) proto.RESP {
	catalog := getACLCatalog()
	if len(args) == 1 {
		cats := catalog.Categories()
		out := make([][]byte, 0, len(cats))
		for _, c := range cats {
			out = append(out, []byte(c))
		}
		return &proto.Array{Args: out}
	}
	if len(args) != 2 {
		return arityError("acl|cat")
	}
	raw := string(args[1])
	category := normalizeACLCategory(raw)
	if !catalog.CategoryExists(category) {
		return proto.NewError("ERR Unknown category '" + raw + "'")
	}
	members := catalog.CategoryCommands(category)
	sort.Strings(members)
	out := make([][]byte, 0, len(members))
	for _, m := range members {
		out = append(out, []byte(m))
	}
	return &proto.Array{Args: out}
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
	nchars := bits / 4
	buf := make([]byte, (nchars+1)/2)
	if _, err := rand.Read(buf); err != nil {
		return proto.NewError("ERR random source unavailable")
	}
	return proto.NewBulkString([]byte(hex.EncodeToString(buf)[:nchars]))
}

func (h *Handler) aclLog(args [][]byte) proto.RESP {
	reg := h.ensureACL()
	if len(args) == 1 {
		return aclLogEntriesRESP(reg.Log(), 10)
	}
	if len(args) != 2 {
		return arityError("acl|log")
	}
	if strings.EqualFold(string(args[1]), "RESET") {
		reg.Log().Reset()
		return proto.OK
	}
	count, err := strconv.Atoi(string(args[1]))
	if err != nil || count < 0 {
		return proto.NewError("ERR value is not an integer or out of range")
	}
	return aclLogEntriesRESP(reg.Log(), count)
}

func aclLogEntriesRESP(log *acl.Log, count int) proto.RESP {
	entries := log.List(count)
	if len(entries) == 0 {
		return &proto.Array{Args: [][]byte{}}
	}
	out := make([]proto.RESP, 0, len(entries))
	now := time.Now().UnixMilli()
	for _, e := range entries {
		age := float64(now-e.UpdatedMS) / 1000.0
		if age < 0 {
			age = 0
		}
		out = append(out, &proto.NestedArray{Elems: []proto.RESP{
			proto.NewBulkString([]byte("count")),
			proto.NewInteger(e.Count),
			proto.NewBulkString([]byte("reason")),
			proto.NewBulkString([]byte(e.Reason)),
			proto.NewBulkString([]byte("context")),
			proto.NewBulkString([]byte(e.Context)),
			proto.NewBulkString([]byte("object")),
			proto.NewBulkString([]byte(e.Object)),
			proto.NewBulkString([]byte("username")),
			proto.NewBulkString([]byte(e.Username)),
			proto.NewBulkString([]byte("age-seconds")),
			proto.NewBulkString([]byte(fmt.Sprintf("%.3f", age))),
			proto.NewBulkString([]byte("client-info")),
			proto.NewBulkString([]byte(e.ClientInfo)),
			proto.NewBulkString([]byte("entry-id")),
			proto.NewInteger(e.EntryID),
			proto.NewBulkString([]byte("timestamp-created")),
			proto.NewInteger(e.CreatedMS),
			proto.NewBulkString([]byte("timestamp-last-updated")),
			proto.NewInteger(e.UpdatedMS),
		}})
	}
	return &proto.NestedArray{Elems: out}
}

func aclGetUserRESP(user *acl.User, resp3 bool) proto.RESP {
	if user == nil {
		if resp3 {
			return &proto.Null{}
		}
		return proto.NewBulkString(nil)
	}
	flagElems := make([]proto.RESP, 0, 3)
	for _, f := range user.Flags() {
		flagElems = append(flagElems, proto.NewBulkString([]byte(f)))
	}
	var flags proto.RESP = &proto.NestedArray{Elems: flagElems}
	if resp3 {
		flags = &proto.Set{Elems: flagElems}
	}
	passwords := make([][]byte, 0)
	for _, h := range user.PasswordHexes() {
		passwords = append(passwords, []byte(h))
	}
	var selectors proto.RESP
	views := user.SelectorsView()
	if len(views) == 0 {
		selectors = &proto.Array{Args: [][]byte{}}
	} else {
		selElems := make([]proto.RESP, 0, len(views))
		for _, sel := range views {
			fields := []proto.RESP{
				proto.NewBulkString([]byte("commands")),
				proto.NewBulkString([]byte(sel.Commands)),
				proto.NewBulkString([]byte("keys")),
				proto.NewBulkString([]byte(sel.Keys)),
				proto.NewBulkString([]byte("channels")),
				proto.NewBulkString([]byte(sel.Channels)),
			}
			if resp3 {
				selElems = append(selElems, &proto.Map{Elems: fields})
			} else {
				selElems = append(selElems, &proto.NestedArray{Elems: fields})
			}
		}
		selectors = &proto.NestedArray{Elems: selElems}
	}
	elems := []proto.RESP{
		proto.NewBulkString([]byte("flags")),
		flags,
		proto.NewBulkString([]byte("passwords")),
		&proto.Array{Args: passwords},
		proto.NewBulkString([]byte("commands")),
		proto.NewBulkString([]byte(user.RootDescription())),
		proto.NewBulkString([]byte("keys")),
		proto.NewBulkString([]byte(user.KeysDescription())),
		proto.NewBulkString([]byte("channels")),
		proto.NewBulkString([]byte(user.ChannelsDescription())),
		proto.NewBulkString([]byte("selectors")),
		selectors,
	}
	if resp3 {
		return &proto.Map{Elems: elems}
	}
	return &proto.NestedArray{Elems: elems}
}

func (h *Handler) aclDryRun(args [][]byte) proto.RESP {
	if len(args) < 3 {
		return arityError("acl|dryrun")
	}
	user := h.ensureACL().GetUser(string(args[1]))
	if user == nil {
		return proto.NewError("ERR User '" + string(args[1]) + "' not found")
	}
	cmd := strings.ToUpper(string(args[2]))
	cmdArgs := args[3:]
	leaf, recognized, unknownSub := getACLCatalog().resolveACLLeaf(cmd, cmdArgs)
	if !recognized || unknownSub {
		return proto.NewError("ERR Invalid command specified")
	}
	msg := h.dryRunMessage(user, leaf, cmdArgs)
	if msg == "OK" {
		return proto.NewSimpleString("OK")
	}
	return proto.NewBulkString([]byte(msg))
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
