package server

import (
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/lbp0200/BoltDB/internal/replication"
	"github.com/lbp0200/BoltDB/internal/store"
)

func aclTestExec(t *testing.T, h *Handler, state *connState, args ...string) proto.RESP {
	t.Helper()
	bargs := make([][]byte, len(args))
	for i, a := range args {
		bargs[i] = []byte(a)
	}
	cmd := strings.ToUpper(args[0])
	return h.executeCommand(state, cmd, bargs[1:], "127.0.0.1:1")
}

func aclTestOK(resp proto.RESP) bool {
	ss, ok := resp.(*proto.SimpleString)
	return ok && string(*ss) == "OK"
}

func aclTestErrContains(t *testing.T, resp proto.RESP, want string) {
	t.Helper()
	errResp, ok := resp.(*proto.Error)
	if !ok {
		t.Fatalf("want error containing %q, got %#v", want, resp)
	}
	if !strings.Contains(string(*errResp), want) {
		t.Fatalf("want error containing %q, got %q", want, string(*errResp))
	}
}

func aclTestAuth(t *testing.T, h *Handler, user, pass string) *connState {
	t.Helper()
	state := &connState{clientInfo: &ClientInfo{ID: int64(len(user) + 100), Addr: "127.0.0.1:9"}}
	resp := aclTestExec(t, h, state, "AUTH", user, pass)
	if !aclTestOK(resp) {
		if b, ok := resp.(*proto.SimpleString); !ok || string(*b) != "OK" {
			t.Fatalf("AUTH %s failed: %#v", user, resp)
		}
	}
	return state
}

func newACLTestHandler(t *testing.T, aclFile string, inlineUsers []string) *Handler {
	t.Helper()
	db, err := store.NewBotreonStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewBotreonStore: %v", err)
	}
	h := &Handler{
		Db:             db,
		conns:          make(map[*connState]*connMeta),
		cmdCounters:    make(map[string]*atomic.Int64),
		slowlog:        newSlowlogState(),
		startTime:      time.Now(),
		ACLFile:        aclFile,
		ACLInlineUsers: inlineUsers,
	}
	return h
}

func TestACLBasicUserAndPermission(t *testing.T) {
	h, admin := setupTestHandler(t)
	defer h.Db.Close()

	if resp := aclTestExec(t, h, admin, "ACL", "WHOAMI"); resp.(*proto.BulkString) == nil {
		t.Fatal("ACL WHOAMI returned non-bulk")
	}
	if resp := aclTestExec(
		t, h, admin,
		"ACL", "SETUSER", "alice", "on", ">pw", "~foo:*", "+get",
	); !aclTestOK(resp) {
		t.Fatalf("ACL SETUSER: %#v", resp)
	}
	alice := aclTestAuth(t, h, "alice", "pw")
	if resp := aclTestExec(t, h, alice, "GET", "foo:1"); resp != nil {
		if _, isErr := resp.(*proto.Error); isErr {
			t.Fatalf("GET foo:1 should be allowed: %#v", resp)
		}
	}
	aclTestErrContains(
		t,
		aclTestExec(t, h, alice, "GET", "bar:1"),
		"NOPERM No permissions to access a key",
	)
	aclTestErrContains(
		t,
		aclTestExec(t, h, alice, "SET", "foo:1", "v"),
		"NOPERM User alice has no permissions to run the 'set' command",
	)
	aclTestErrContains(
		t,
		aclTestExec(t, h, alice, "ACL", "WHOAMI"),
		"NOPERM User alice has no permissions to run the 'acl|whoami' command",
	)

	// 非法规则必须整体回滚，不创建用户/不修改已有权限。
	aclTestErrContains(
		t,
		aclTestExec(t, h, admin, "ACL", "SETUSER", "alice", "+set", "NOT_A_RULE"),
		"Error in ACL SETUSER modifier 'NOT_A_RULE'",
	)
	aclTestErrContains(
		t,
		aclTestExec(t, h, alice, "SET", "foo:1", "v"),
		"no permissions to run the 'set' command",
	)

	// GETUSER 形状与内容
	gu, ok := aclTestExec(t, h, admin, "ACL", "GETUSER", "alice").(*proto.NestedArray)
	if !ok {
		t.Fatal("ACL GETUSER must be nested array in RESP2")
	}
	if !nestedContainsBulk(t, gu, "commands", "-@all +get") ||
		!nestedContainsBulk(t, gu, "keys", "~foo:*") {
		t.Fatalf("unexpected GETUSER fields: %s", gu.String())
	}
}

func nestedContainsBulk(t *testing.T, arr *proto.NestedArray, key, value string) bool {
	t.Helper()
	for i := 0; i+1 < len(arr.Elems); i += 2 {
		k, ok := arr.Elems[i].(*proto.BulkString)
		if !ok || string(*k) != key {
			continue
		}
		v, ok := arr.Elems[i+1].(*proto.BulkString)
		return ok && string(*v) == value
	}
	return false
}

func TestACLSelectorsAndKeyReadWrite(t *testing.T) {
	h, admin := setupTestHandler(t)
	defer h.Db.Close()

	resp := aclTestExec(
		t, h, admin,
		"ACL", "SETUSER", "u", "on", ">pw", "+@all", "~app1:*", "(+@read ~app2:*)",
	)
	if !aclTestOK(resp) {
		t.Fatalf("SETUSER u: %#v", resp)
	}
	u := aclTestAuth(t, h, "u", "pw")
	if resp := aclTestExec(t, h, u, "GET", "app2:k"); resp != nil {
		if _, isErr := resp.(*proto.Error); isErr {
			t.Fatalf("GET app2 via selector denied: %#v", resp)
		}
	}
	aclTestErrContains(
		t,
		aclTestExec(t, h, u, "SET", "app2:k", "v"),
		"NOPERM No permissions to access a key",
	)

	resp = aclTestExec(
		t, h, admin,
		"ACL", "SETUSER", "w", "on", ">pw", "+set", "+copy", "%W~w:*",
	)
	if !aclTestOK(resp) {
		t.Fatalf("SETUSER w: %#v", resp)
	}
	w := aclTestAuth(t, h, "w", "pw")
	if got := aclTestExec(t, h, w, "SET", "w:1", "v"); !aclTestOK(got) {
		t.Fatalf("SET with %%W failed: %#v", got)
	}
	aclTestErrContains(
		t,
		aclTestExec(t, h, w, "COPY", "w:1", "w:2"),
		"NOPERM No permissions to access a key",
	)

	// EXISTS 只要 R 或 W 任一权限。
	resp = aclTestExec(t, h, admin, "ACL", "SETUSER", "e", "on", ">pw", "+exists", "%W~e:*")
	if !aclTestOK(resp) {
		t.Fatalf("SETUSER e: %#v", resp)
	}
	e := aclTestAuth(t, h, "e", "pw")
	if intResp, ok := aclTestExec(t, h, e, "EXISTS", "e:1").(*proto.Integer); !ok || int64(*intResp) != 0 {
		t.Fatalf("EXISTS with %%W failed: %#v", intResp)
	}
}

func TestACLChannelsAndIntrospection(t *testing.T) {
	h, admin := setupTestHandlerWithPubSub(t)
	defer h.Db.Close()

	if resp := aclTestExec(
		t, h, admin,
		"ACL", "SETUSER", "pub", "on", ">pw", "&chan:*", "+publish", "+psubscribe",
		"+subscribe", "+pubsub",
	); !aclTestOK(resp) {
		t.Fatalf("SETUSER pub: %#v", resp)
	}
	pub := aclTestAuth(t, h, "pub", "pw")
	if intResp, ok := aclTestExec(t, h, pub, "PUBLISH", "chan:1", "m").(*proto.Integer); !ok || int64(*intResp) != 0 {
		t.Fatalf("PUBLISH chan:1: %#v", intResp)
	}
	aclTestErrContains(
		t,
		aclTestExec(t, h, pub, "PUBLISH", "other", "m"),
		"NOPERM No permissions to access a channel",
	)
	// PSUBSCRIBE 按允许 pattern 字面匹配。
	got := aclTestExec(t, h, pub, "PSUBSCRIBE", "chan:*")
	if _, ok := got.(*MultiResponse); !ok {
		if _, isErr := got.(*proto.Error); isErr {
			t.Fatalf("PSUBSCRIBE chan:* denied: %#v", got)
		}
	}
	aclTestErrContains(
		t,
		aclTestExec(t, h, pub, "PSUBSCRIBE", "*"),
		"NOPERM No permissions to access a channel",
	)

	// 准备不同 channel 的活跃订阅以校验 PUBSUB 自省过滤。
	adminSub := &connState{}
	if resp := aclTestExec(
		t, h, adminSub, "SUBSCRIBE", "chan:1", "other",
	); resp == nil {
		t.Fatal("admin SUBSCRIBE failed")
	}
	chResp := aclTestExec(t, h, pub, "PUBSUB", "CHANNELS")
	arr, ok := chResp.(*proto.Array)
	if !ok {
		t.Fatalf("PUBSUB CHANNELS type: %#v", chResp)
	}
	for _, ch := range arr.Args {
		if string(ch) == "other" {
			t.Fatal("PUBSUB CHANNELS leaked channel not allowed by ACL")
		}
	}
	nsResp := aclTestExec(t, h, pub, "PUBSUB", "NUMSUB", "other", "chan:1")
	ns, ok := nsResp.(*proto.NestedArray)
	if !ok {
		t.Fatalf("PUBSUB NUMSUB type: %#v", nsResp)
	}
	for i := 0; i+1 < len(ns.Elems); i += 2 {
		name := string(*ns.Elems[i].(*proto.BulkString))
		count := int64(*ns.Elems[i+1].(*proto.Integer))
		if name == "other" && count != 0 {
			t.Fatalf("NUMSUB other count = %d, want 0", count)
		}
	}
}

func TestACLTransactionRulesChanged(t *testing.T) {
	h, admin := setupTestHandler(t)
	defer h.Db.Close()

	if resp := aclTestExec(
		t, h, admin,
		"ACL", "SETUSER", "tx", "on", ">pw", "+multi", "+exec", "+get", "~foo:*",
	); !aclTestOK(resp) {
		t.Fatalf("SETUSER tx: %#v", resp)
	}
	tx := aclTestAuth(t, h, "tx", "pw")
	if resp := aclTestExec(t, h, tx, "MULTI"); !aclTestOK(resp) {
		t.Fatalf("MULTI: %#v", resp)
	}
	if resp := aclTestExec(t, h, tx, "GET", "foo:1"); resp == nil {
		t.Fatal("queued GET nil")
	} else if ss, ok := resp.(*proto.SimpleString); !ok || string(*ss) != "QUEUED" {
		t.Fatalf("queued GET: %#v", resp)
	}
	// 排队后撤销 get 权限，EXEC 必须返回规则变化专用 NOPERM。
	if resp := aclTestExec(t, h, admin, "ACL", "SETUSER", "tx", "-get"); !aclTestOK(resp) {
		t.Fatalf("revoke get: %#v", resp)
	}
	execResp, ok := aclTestExec(t, h, tx, "EXEC").(*proto.NestedArray)
	if !ok || len(execResp.Elems) != 1 {
		t.Fatalf("EXEC result: %#v", execResp)
	}
	aclTestErrContains(t, execResp.Elems[0], "ACLs rules changed")

	// 队列期无权限命令立即 NOPERM 并 EXECABORT。
	if resp := aclTestExec(t, h, admin, "ACL", "SETUSER", "tx2", "on", ">pw", "+multi", "+exec"); !aclTestOK(resp) {
		t.Fatalf("SETUSER tx2: %#v", resp)
	}
	tx2 := aclTestAuth(t, h, "tx2", "pw")
	_ = aclTestExec(t, h, tx2, "MULTI")
	aclTestErrContains(
		t,
		aclTestExec(t, h, tx2, "GET", "foo:1"),
		"no permissions to run the 'get' command",
	)
	aclTestErrContains(t, aclTestExec(t, h, tx2, "EXEC"), "EXECABORT")
}

func TestACLLogAndRedaction(t *testing.T) {
	h, admin := setupTestHandler(t)
	defer h.Db.Close()

	bad := &connState{clientInfo: &ClientInfo{ID: 42, Addr: "127.0.0.1:1234"}}
	aclTestErrContains(t, aclTestExec(t, h, bad, "AUTH", "nobody", "wrong"), "WRONGPASS")
	logResp, ok := aclTestExec(t, h, admin, "ACL", "LOG").(*proto.NestedArray)
	if !ok || len(logResp.Elems) == 0 {
		t.Fatalf("ACL LOG after failed auth: %#v", logResp)
	}
	entry, ok := logResp.Elems[0].(*proto.NestedArray)
	if !ok || !nestedContainsBulk(t, entry, "reason", "auth") {
		t.Fatalf("ACL LOG entry missing reason auth: %#v", logResp)
	}
	if !aclTestOK(aclTestExec(t, h, admin, "ACL", "LOG", "RESET")) {
		t.Fatal("ACL LOG RESET failed")
	}
	if arr, ok := aclTestExec(t, h, admin, "ACL", "LOG").(*proto.Array); !ok || len(arr.Args) != 0 {
		t.Fatalf("ACL LOG after reset not empty: %#v", arr)
	}

	mon := string(formatMonitorMessage("AUTH", [][]byte{[]byte("user"), []byte("s3cret")}, "addr"))
	if strings.Contains(mon, "s3cret") || !strings.Contains(mon, "(redacted)") {
		t.Fatalf("MONITOR did not redact AUTH: %s", mon)
	}
	mon = string(formatMonitorMessage("HELLO", [][]byte{
		[]byte("2"), []byte("AUTH"), []byte("default"), []byte("s3cret"),
	}, "addr"))
	if strings.Contains(mon, "s3cret") || !strings.Contains(mon, "(redacted)") {
		t.Fatalf("MONITOR did not redact HELLO AUTH: %s", mon)
	}
	mon = string(formatMonitorMessage("ACL", [][]byte{
		[]byte("SETUSER"), []byte("u"), []byte(">s3cret"),
	}, "addr"))
	if strings.Contains(mon, "s3cret") || !strings.Contains(mon, "(redacted)") {
		t.Fatalf("MONITOR did not redact ACL SETUSER password: %s", mon)
	}
	mon = string(formatMonitorMessage("MIGRATE", [][]byte{
		[]byte("h"), []byte("6337"), []byte("k"), []byte("0"), []byte("1000"),
		[]byte("AUTH"), []byte("s3cret"),
	}, "addr"))
	if strings.Contains(mon, "s3cret") || !strings.Contains(mon, "(redacted)") {
		t.Fatalf("MONITOR did not redact MIGRATE AUTH: %s", mon)
	}

	sl := h.ensureSlowlog()
	sl.setThreshold(0)
	h.maybeSlowlog(maybeSlowlogOptions{
		Start:      time.Now().Add(-time.Millisecond),
		State:      admin,
		Cmd:        "AUTH",
		Args:       [][]byte{[]byte("s3cret")},
		RemoteAddr: "127.0.0.1:1",
	})
	entries := sl.get(1)
	if len(entries) != 1 {
		t.Fatalf("slowlog entries = %d", len(entries))
	}
	for _, a := range entries[0].args {
		if strings.Contains(string(a), "s3cret") {
			t.Fatalf("slowlog leaked secret: %q", entries[0].args)
		}
	}
}

func TestACLAclFilePersistenceAndConfigInline(t *testing.T) {
	dir := t.TempDir()
	aclPath := filepath.Join(dir, "users.acl")
	content := "user default on nopass sanitize-payload ~* &* +@all\n" +
		"user alice on sanitize-payload #30c952fab122c3f9759f02a6d95c3758b246b4fee239957b2d4fee46e26170c4 ~foo:* resetchannels -@all +get\n"
	if err := os.WriteFile(aclPath, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
	h := newACLTestHandler(t, aclPath, nil)
	defer h.Db.Close()
	if err := h.InitACL(); err != nil {
		t.Fatalf("InitACL: %v", err)
	}
	admin := &connState{}
	if resp := aclTestExec(t, h, admin, "ACL", "USERS"); resp == nil {
		t.Fatal("ACL USERS failed")
	}
	if h.ensureACL().GetUser("alice") == nil {
		t.Fatal("alice not loaded from aclfile")
	}
	if resp := aclTestExec(t, h, admin, "ACL", "SETUSER", "bob", "on", ">pw", "+get"); !aclTestOK(resp) {
		t.Fatalf("SETUSER bob: %#v", resp)
	}
	if resp := aclTestExec(t, h, admin, "ACL", "SAVE"); !aclTestOK(resp) {
		t.Fatalf("ACL SAVE: %#v", resp)
	}
	saved, err := os.ReadFile(aclPath)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(saved), "user bob ") || strings.Contains(string(saved), ">pw") {
		t.Fatalf("ACL SAVE output unexpected: %s", saved)
	}
	// 损坏 aclfile 的 LOAD 必须失败且保留旧用户表。
	if err := os.WriteFile(aclPath, []byte("user bad +NOT_A_RULE\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if resp := aclTestExec(t, h, admin, "ACL", "LOAD"); resp == nil {
		t.Fatal("ACL LOAD with invalid file succeeded")
	} else if _, ok := resp.(*proto.Error); !ok {
		t.Fatalf("ACL LOAD invalid file should error: %#v", resp)
	}
	if h.ensureACL().GetUser("bob") == nil {
		t.Fatal("failed ACL LOAD dropped bob")
	}

	h2 := newACLTestHandler(t, "", []string{"user carol on >pw ~c:* +get"})
	defer h2.Db.Close()
	if err := h2.InitACL(); err != nil {
		t.Fatalf("InitACL inline: %v", err)
	}
	if h2.ensureACL().GetUser("carol") == nil {
		t.Fatal("inline ACL user not loaded")
	}
}

func TestACLClientUserAndKillUser(t *testing.T) {
	h, admin := setupTestHandler(t)
	defer h.Db.Close()
	admin.clientInfo = &ClientInfo{ID: 1, Addr: "127.0.0.1:1"}
	infoResp := h.handleCLIENT(admin, [][]byte{[]byte("INFO")}, "127.0.0.1:1")
	if !strings.Contains(infoResp.String(), "user=default") {
		t.Fatalf("CLIENT INFO missing user: %s", infoResp.String())
	}
	target := &connState{clientInfo: &ClientInfo{ID: 2, Addr: "127.0.0.1:2"}}
	target.principal = "alice"
	canceled := false
	target.cancel = func() { canceled = true }
	h.registerConnection(target, &mockConn{}, "127.0.0.1:2")
	defer h.unregisterConnection(target)
	resp := h.handleCLIENT(admin, [][]byte{[]byte("KILL"), []byte("USER"), []byte("alice")}, "127.0.0.1:1")
	if intResp, ok := resp.(*proto.Integer); !ok || int64(*intResp) != 1 || !canceled {
		t.Fatalf("CLIENT KILL USER: resp=%#v canceled=%v", resp, canceled)
	}

	kill := aclTestExec(t, h, admin, "ACL", "DELUSER", "default")
	aclTestErrContains(t, kill, "cannot be removed")
	aclTestErrContains(t, aclTestExec(t, h, admin, "ACL", "CAT", "badcat"), "Unknown category")
	if cat, ok := aclTestExec(t, h, admin, "ACL", "CAT", "json").(*proto.Array); !ok || len(cat.Args) == 0 {
		t.Fatalf("ACL CAT json: %#v", cat)
	}
}

func TestACLPubSubRestrictedPathChecksACL(t *testing.T) {
	h, admin := setupTestHandlerWithPubSub(t)
	defer h.Db.Close()
	if resp := aclTestExec(
		t, h, admin,
		"ACL", "SETUSER", "p", "on", ">pw", "&chan:*", "+subscribe", "+publish",
	); !aclTestOK(resp) {
		t.Fatalf("SETUSER p: %#v", resp)
	}
	p := aclTestAuth(t, h, "p", "pw")
	if got := aclTestExec(t, h, p, "SUBSCRIBE", "chan:1"); got == nil {
		t.Fatal("subscribe nil")
	}
	req := &proto.Array{Args: [][]byte{[]byte("PUBLISH"), []byte("other"), []byte("m")}}
	aclTestErrContains(
		t,
		h.processPubSubCommand(p, req, "127.0.0.1:1"),
		"No permissions to access a channel",
	)
	reqAllowed := &proto.Array{Args: [][]byte{[]byte("PUBLISH"), []byte("chan:1"), []byte("m")}}
	aclTestErrContains(
		t,
		h.processPubSubCommand(p, reqAllowed, "127.0.0.1:1"),
		"only (P|S)SUBSCRIBE",
	)
}

func TestACLConfigSetGetMasterAuth(t *testing.T) {
	h, admin := setupTestHandler(t)
	defer h.Db.Close()
	h.Replication = replication.NewReplicationManager(h.Db)

	readMaster := func() map[string]string {
		t.Helper()
		resp := aclTestExec(t, h, admin, "CONFIG", "GET", "master*")
		arr, ok := resp.(*proto.Array)
		if !ok {
			t.Fatalf("CONFIG GET master*: %#v", resp)
		}
		out := map[string]string{}
		for i := 0; i+1 < len(arr.Args); i += 2 {
			out[string(arr.Args[i])] = string(arr.Args[i+1])
		}
		return out
	}

	got := readMaster()
	if got["masteruser"] != "" || got["masterauth"] != "" {
		t.Fatalf("initial master config = %#v", got)
	}
	if resp := aclTestExec(t, h, admin, "CONFIG", "SET", "masterauth", "secret"); !aclTestOK(resp) {
		t.Fatalf("CONFIG SET masterauth: %#v", resp)
	}
	if resp := aclTestExec(t, h, admin, "CONFIG", "SET", "masteruser", "replica"); !aclTestOK(resp) {
		t.Fatalf("CONFIG SET masteruser: %#v", resp)
	}
	// ReplicationManager 是权威源：后续 REPLICAOF 握手 AUTH 直接读取。
	if u, p := h.Replication.GetMasterAuth(); u != "replica" || p != "secret" {
		t.Fatalf("rm.GetMasterAuth() = %q, %q", u, p)
	}
	got = readMaster()
	if got["masteruser"] != "replica" || got["masterauth"] != "secret" {
		t.Fatalf("CONFIG GET master* = %#v", got)
	}
	// 单参更新保留另一参数当前值（Redis 语义）。
	if resp := aclTestExec(t, h, admin, "CONFIG", "SET", "masterauth", "rotated"); !aclTestOK(resp) {
		t.Fatalf("CONFIG SET masterauth rotate: %#v", resp)
	}
	if u, p := h.Replication.GetMasterAuth(); u != "replica" || p != "rotated" {
		t.Fatalf("rotate rm.GetMasterAuth() = %q, %q", u, p)
	}
	// MONITOR 对 CONFIG SET masterauth 脱敏（redactConfig）。
	mon := string(formatMonitorMessage("CONFIG", [][]byte{
		[]byte("SET"), []byte("masterauth"), []byte("s3cret"),
	}, "addr"))
	if strings.Contains(mon, "s3cret") || !strings.Contains(mon, "(redacted)") {
		t.Fatalf("MONITOR did not redact CONFIG SET masterauth: %s", mon)
	}
}

func TestACLChannelRuleChangePerSubscriptionRecheck(t *testing.T) {
	h, admin := setupTestHandlerWithPubSub(t)
	defer h.Db.Close()

	if resp := aclTestExec(
		t, h, admin,
		"ACL", "SETUSER", "pub", "on", ">pw", "&c:*", "+subscribe", "+ping",
	); !aclTestOK(resp) {
		t.Fatalf("SETUSER pub: %#v", resp)
	}

	newSubConn := func(name string, channels ...string) (*connState, *bool) {
		sub := store.NewSubscriber(name)
		for _, ch := range channels {
			_ = h.PubSub.Subscribe(sub, ch)
		}
		canceled := new(bool)
		st := &connState{
			principal:  "pub",
			subscriber: sub,
			cancel:     func() { *canceled = true },
		}
		h.registerConnection(st, &mockConn{}, "127.0.0.1:9")
		return st, canceled
	}

	// A：全部订阅仍被允许（c:1）→ 存活；B：存在不再被允许的订阅（other:1）→ 断开。
	stA, canceledA := newSubConn("a", "c:1")
	defer h.unregisterConnection(stA)
	stB, canceledB := newSubConn("b", "c:1", "other:1")
	defer h.unregisterConnection(stB)
	if resp := aclTestExec(t, h, admin, "ACL", "SETUSER", "pub", "resetchannels", "&c:1"); !aclTestOK(resp) {
		t.Fatalf("narrow to &c:1: %#v", resp)
	}
	if *canceledA {
		t.Fatal("connection whose subscriptions all remain allowed was disconnected")
	}
	if !*canceledB {
		t.Fatal("connection with a now-disallowed subscription survived")
	}

	// 恢复 &c:* 后新连接存活；再收紧到 &other:* → 断开。
	if resp := aclTestExec(t, h, admin, "ACL", "SETUSER", "pub", "resetchannels", "&c:*"); !aclTestOK(resp) {
		t.Fatalf("restore &c:*: %#v", resp)
	}
	stC, canceledC := newSubConn("c", "c:1")
	defer h.unregisterConnection(stC)
	if resp := aclTestExec(t, h, admin, "ACL", "SETUSER", "pub", "resetchannels", "&other:*"); !aclTestOK(resp) {
		t.Fatalf("narrow to &other:*: %#v", resp)
	}
	if !*canceledC {
		t.Fatal("connection with now-disallowed subscription survived")
	}

	// PSUBSCRIBE 字面模式复核：模式仍在允许列表 → 存活；收紧后不在 → 断开。
	if resp := aclTestExec(t, h, admin, "ACL", "SETUSER", "pub", "resetchannels", "&c:*"); !aclTestOK(resp) {
		t.Fatalf("restore for psub: %#v", resp)
	}
	subP := store.NewSubscriber("p")
	_ = h.PubSub.PSubscribe(subP, "c:*")
	canceledP := new(bool)
	stP := &connState{
		principal:  "pub",
		subscriber: subP,
		cancel:     func() { *canceledP = true },
	}
	h.registerConnection(stP, &mockConn{}, "127.0.0.1:9")
	defer h.unregisterConnection(stP)
	if resp := aclTestExec(t, h, admin, "ACL", "SETUSER", "pub", "resetchannels", "&c:1"); !aclTestOK(resp) {
		t.Fatalf("narrow literal: %#v", resp)
	}
	if !*canceledP {
		t.Fatal("psubscribe connection with disallowed literal pattern survived")
	}

	// 未订阅的连接不受 channel 规则变更影响。
	stPlain := &connState{principal: "pub"}
	h.registerConnection(stPlain, &mockConn{}, "127.0.0.1:9")
	defer h.unregisterConnection(stPlain)
	if resp := aclTestExec(t, h, admin, "ACL", "SETUSER", "pub", "resetchannels"); !aclTestOK(resp) {
		t.Fatalf("resetchannels: %#v", resp)
	}
	stPlain.mu.Lock()
	alive := stPlain.principal == "pub"
	stPlain.mu.Unlock()
	if !alive {
		t.Fatal("non-subscribed connection affected by channel rule change")
	}
}

func TestACLFastPathCacheInvalidation(t *testing.T) {
	h, admin := setupTestHandler(t)
	defer h.Db.Close()

	// 默认用户全放行：先执行若干命令建立连接级快路径缓存。
	for range 3 {
		if resp := aclTestExec(t, h, admin, "PING"); resp == nil {
			t.Fatal("PING nil")
		}
	}
	// 创建受限用户并 AUTH 切换：principal 变化必须使缓存失效并真正 enforcement。
	if resp := aclTestExec(t, h, admin, "ACL", "SETUSER", "lim", "on", ">pw", "+get", "~ok:*"); !aclTestOK(resp) {
		t.Fatalf("SETUSER lim: %#v", resp)
	}
	lim := aclTestAuth(t, h, "lim", "pw")
	aclTestErrContains(t, aclTestExec(t, h, lim, "SET", "ok:1", "v"), "no permissions to run the 'set' command")
	aclTestErrContains(t, aclTestExec(t, h, lim, "GET", "no:1"), "No permissions to access a key")

	// generation 失效：admin 撤销 lim 的 get 后，已缓存的 lim 连接必须立即被拒。
	if resp := aclTestExec(t, h, lim, "GET", "ok:1"); resp != nil {
		if _, isErr := resp.(*proto.Error); isErr {
			t.Fatalf("GET ok:1 should be allowed before revoke: %#v", resp)
		}
	}
	if resp := aclTestExec(t, h, admin, "ACL", "SETUSER", "lim", "-get"); !aclTestOK(resp) {
		t.Fatalf("revoke get: %#v", resp)
	}
	aclTestErrContains(t, aclTestExec(t, h, lim, "GET", "ok:1"), "no permissions to run the 'get' command")

	// DELUSER 当前用户：GetUser 返回 nil → NOAUTH（缓存不得放行）。
	if resp := aclTestExec(t, h, admin, "ACL", "DELUSER", "lim"); resp == nil {
		t.Fatal("DELUSER nil")
	}
	aclTestErrContains(t, aclTestExec(t, h, lim, "PING"), "NOAUTH")
}
