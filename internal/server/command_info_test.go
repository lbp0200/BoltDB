package server

import (
	"slices"
	"strings"
	"testing"

	"github.com/lbp0200/BoltDB/internal/cluster"
	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/lbp0200/BoltDB/internal/store"
	"github.com/zeebo/assert"
)

func TestCommandRegistryCount(t *testing.T) {
	t.Parallel()
	assert.Equal(t, 297, len(commandRegistry))
	assert.Equal(t, 297, len(commandMap))
}

func TestCommandMapKeysMatchRegistry(t *testing.T) {
	t.Parallel()
	for _, c := range commandRegistry {
		m, ok := commandMap[c.name]
		if !ok {
			t.Fatalf("command %s missing from commandMap", c.name)
		}
		assert.Equal(t, c.arity, m.arity)
	}
}

func TestCommandRegistrySorted(t *testing.T) {
	t.Parallel()
	for i := 1; i < len(commandRegistry); i++ {
		if commandRegistry[i-1].name > commandRegistry[i].name {
			t.Fatalf(
				"commandRegistry not sorted at index %d: %s > %s",
				i,
				commandRegistry[i-1].name,
				commandRegistry[i].name,
			)
		}
	}
}

func TestHandleCommandNoArgs(t *testing.T) {
	t.Parallel()
	resp := handleCommand(nil, nil)
	na, ok := resp.(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 297, len(na.Elems))

	for _, elem := range na.Elems {
		cmdInfo, ok := elem.(*proto.NestedArray)
		assert.True(t, ok)
		assert.Equal(t, 6, len(cmdInfo.Elems))

		name, ok := cmdInfo.Elems[0].(*proto.BulkString)
		assert.True(t, ok)
		if len(string(*name)) == 0 {
			t.Fatal("empty command name")
		}
	}
}

func TestHandleCommandCount(t *testing.T) {
	t.Parallel()
	resp := handleCommand(nil, [][]byte{[]byte("COUNT")})
	integer, ok := resp.(*proto.Integer)
	assert.True(t, ok)
	assert.Equal(t, int64(297), int64(*integer))
}

func TestHandleCommandInfoExisting(t *testing.T) {
	t.Parallel()
	resp := handleCommand(nil, [][]byte{[]byte("INFO"), []byte("GET"), []byte("SET")})
	na, ok := resp.(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 2, len(na.Elems))

	getInfo := na.Elems[0].(*proto.NestedArray)
	getName := getInfo.Elems[0].(*proto.BulkString)
	assert.Equal(t, "GET", string(*getName))

	setInfo := na.Elems[1].(*proto.NestedArray)
	setName := setInfo.Elems[0].(*proto.BulkString)
	assert.Equal(t, "SET", string(*setName))
}

func TestHandleCommandInfoUnknown(t *testing.T) {
	t.Parallel()
	resp := handleCommand(nil, [][]byte{[]byte("INFO"), []byte("UNKNOWNCMD")})
	na, ok := resp.(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 1, len(na.Elems))
	shapeIsNilBulk(t, na.Elems[0])
}

func TestHandleCommandInfoMixed(t *testing.T) {
	t.Parallel()
	resp := handleCommand(nil, [][]byte{[]byte("INFO"), []byte("GET"), []byte("NONEXISTENT")})
	na, ok := resp.(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 2, len(na.Elems))

	_, ok = na.Elems[0].(*proto.NestedArray)
	assert.True(t, ok)
	shapeIsNilBulk(t, na.Elems[1])
}

func TestHandleCommandInfoNoArgsReturnsAllCommands(t *testing.T) {
	t.Parallel()
	// Redis 语义：COMMAND INFO（不带命令名）返回全部命令信息，而非 nil。
	resp := handleCommand(nil, [][]byte{[]byte("INFO")})
	na, ok := resp.(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, len(commandRegistry), len(na.Elems))
}

func TestHandleCommandUnknownSubcommand(t *testing.T) {
	t.Parallel()
	// GETKEYS 已是合法子命令：无参时返回参数错误而非 unknown subcommand
	resp := handleCommand(nil, [][]byte{[]byte("GETKEYS")})
	err, ok := resp.(*proto.Error)
	assert.True(t, ok)
	assert.True(t, strings.Contains(string(*err), "command|getkeys"))
}

func TestBuildCommandInfoStructure(t *testing.T) {
	t.Parallel()
	c := cmdInfo{
		name:     "TESTCMD",
		arity:    3,
		flags:    []commandFlag{flagWrite, flagDenyOOM},
		firstKey: 1,
		lastKey:  1,
		step:     1,
	}
	resp := buildCommandInfo(c, false)
	na, ok := resp.(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 6, len(na.Elems))

	name := na.Elems[0].(*proto.BulkString)
	assert.Equal(t, "TESTCMD", string(*name))

	arity := na.Elems[1].(*proto.Integer)
	assert.Equal(t, int64(3), int64(*arity))

	flags := na.Elems[2].(*proto.NestedArray)
	assert.Equal(t, 2, len(flags.Elems))

	firstKey := na.Elems[3].(*proto.Integer)
	assert.Equal(t, int64(1), int64(*firstKey))

	lastKey := na.Elems[4].(*proto.Integer)
	assert.Equal(t, int64(1), int64(*lastKey))

	step := na.Elems[5].(*proto.Integer)
	assert.Equal(t, int64(1), int64(*step))
}

func TestBuildCommandInfoNoKeyPositions(t *testing.T) {
	t.Parallel()
	c := cmdInfo{
		name:  "PING",
		arity: 1,
		flags: []commandFlag{flagReadonly},
	}
	resp := buildCommandInfo(c, false)
	na, ok := resp.(*proto.NestedArray)
	assert.True(t, ok)

	flags := na.Elems[2].(*proto.NestedArray)
	assert.Equal(t, 1, len(flags.Elems))
	flag := flags.Elems[0].(*proto.SimpleString)
	assert.Equal(t, "readonly", string(*flag))
}

func TestBuildCommandInfoNoFlags(t *testing.T) {
	t.Parallel()
	c := cmdInfo{
		name:  "TESTCMD",
		arity: 1,
	}
	resp := buildCommandInfo(c, false)
	na, ok := resp.(*proto.NestedArray)
	assert.True(t, ok)

	flags := na.Elems[2].(*proto.NestedArray)
	assert.Equal(t, 0, len(flags.Elems))
}

func TestHandleCommandCaseInsensitive(t *testing.T) {
	t.Parallel()
	resp := handleCommand(nil, [][]byte{[]byte("count")})
	integer, ok := resp.(*proto.Integer)
	assert.True(t, ok)
	assert.Equal(t, int64(297), int64(*integer))

	resp = handleCommand(nil, [][]byte{[]byte("Count")})
	integer, ok = resp.(*proto.Integer)
	assert.True(t, ok)
	assert.Equal(t, int64(297), int64(*integer))
}

func TestHandleCommandInfoCaseInsensitive(t *testing.T) {
	t.Parallel()
	resp := handleCommand(nil, [][]byte{[]byte("info"), []byte("get")})
	na, ok := resp.(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 1, len(na.Elems))

	cmdInfo := na.Elems[0].(*proto.NestedArray)
	cmdName := cmdInfo.Elems[0].(*proto.BulkString)
	assert.Equal(t, "GET", string(*cmdName))
}

func TestHandleCommandInfoReadonlyFlagExists(t *testing.T) {
	t.Parallel()
	get, ok := commandMap["GET"]
	assert.True(t, ok)
	assert.Equal(t, 1, len(get.flags))
	assert.Equal(t, flagReadonly, get.flags[0])
}

func TestHandleCommandInfoWriteFlagExists(t *testing.T) {
	t.Parallel()
	set, ok := commandMap["SET"]
	assert.True(t, ok)
	hasWrite := false
	hasDenyOOM := false
	for _, f := range set.flags {
		if f == flagWrite {
			hasWrite = true
		}
		if f == flagDenyOOM {
			hasDenyOOM = true
		}
	}
	assert.True(t, hasWrite)
	assert.True(t, hasDenyOOM)
}

func TestHandleCommandKeyPositions(t *testing.T) {
	t.Parallel()
	mset, ok := commandMap["MSET"]
	assert.True(t, ok)
	assert.Equal(t, 1, mset.firstKey)
	assert.Equal(t, -1, mset.lastKey)
	assert.Equal(t, 2, mset.step)

	bitop, ok := commandMap["BITOP"]
	assert.True(t, ok)
	assert.Equal(t, 2, bitop.firstKey)
	assert.Equal(t, -1, bitop.lastKey)
	assert.Equal(t, 1, bitop.step)
}

func TestHandleCommandAllInfosHaveSixElements(t *testing.T) {
	t.Parallel()
	resp := handleCommand(nil, nil)
	na := resp.(*proto.NestedArray)
	for i, elem := range na.Elems {
		cmdInfo := elem.(*proto.NestedArray)
		if len(cmdInfo.Elems) != 6 {
			t.Fatalf("command at index %d has %d elements", i, len(cmdInfo.Elems))
		}
	}
}

func TestHandleCommandAllNamesNonEmpty(t *testing.T) {
	t.Parallel()
	resp := handleCommand(nil, nil)
	na := resp.(*proto.NestedArray)
	for _, elem := range na.Elems {
		cmdInfo := elem.(*proto.NestedArray)
		name := cmdInfo.Elems[0].(*proto.BulkString)
		if len(string(*name)) == 0 {
			t.Fatal("empty command name")
		}
	}
}

func TestHandleCommandAllFlagsValid(t *testing.T) {
	t.Parallel()
	validFlags := map[commandFlag]bool{
		flagWrite:    true,
		flagReadonly: true,
		flagAdmin:    true,
		flagPubSub:   true,
		flagNoscript: true,
		flagDenyOOM:  true,
	}
	for _, c := range commandRegistry {
		for _, f := range c.flags {
			if !validFlags[f] {
				t.Fatalf("command %s has unknown flag %s", c.name, f)
			}
		}
	}
}

func TestHandleCommandFlagConsistency(t *testing.T) {
	t.Parallel()
	writeCommands := make(map[string]bool)
	for _, c := range commandRegistry {
		if slices.Contains(c.flags, flagWrite) {
			writeCommands[c.name] = true
		}
	}
	assert.True(t, writeCommands["SET"])
	assert.True(t, writeCommands["DEL"])
	if writeCommands["GET"] {
		t.Fatal("GET should not have write flag")
	}
	if writeCommands["PING"] {
		t.Fatal("PING should not have write flag")
	}
}

func TestCommandInfoNegativeArity(t *testing.T) {
	t.Parallel()
	ping, ok := commandMap["PING"]
	assert.True(t, ok)
	assert.Equal(t, -1, ping.arity)

	cluster, ok := commandMap["CLUSTER"]
	assert.True(t, ok)
	assert.Equal(t, -2, cluster.arity)
}

func TestClusterSubcommandArity(t *testing.T) {
	t.Parallel()
	dbPath := t.TempDir()
	db, err := store.NewBotreonStore(dbPath)
	assert.NoError(t, err)
	defer db.Close()

	c, err := cluster.NewCluster(
		t.Context(),
		db,
		"",
		"127.0.0.1:6379",
	)
	assert.NoError(t, err)

	cc := cluster.NewClusterCommands(c)

	tests := []struct {
		subcommand string
		args       []string
		wantOK     bool
	}{
		{"MEET", []string{}, false},
		{"MEET", []string{"127.0.0.1", "6379"}, true},
		{"MEET", []string{"127.0.0.1", "6379", "nodeid"}, true},
		{"NODES", []string{}, true},
		{"NODES", []string{"extra"}, true},
		{"INFO", []string{}, true},
		{"MYID", []string{}, true},
		{"KEYSLOT", []string{}, false},
		{"KEYSLOT", []string{"mykey"}, true},
		{"SLOTS", []string{}, true},
		{"ADDSLOTS", []string{}, false},
		{"ADDSLOTS", []string{"0"}, true},
		{"FORGET", []string{}, false},
		{"FORGET", []string{"nodeid"}, true},
		{"SAVECONFIG", []string{}, true},
		{"FLUSHSLOTS", []string{}, true},
		{"COUNTKEYSINSLOT", []string{}, false},
		{"COUNTKEYSINSLOT", []string{"0"}, true},
		{"EPOCH", []string{}, true},
		{"SLAVES", []string{}, false},
		{"SLAVES", []string{"nodeid"}, true},
		{"RESET", []string{}, true},
		{"RESET", []string{"HARD"}, true},
		{"CALLS", []string{}, true},
		{"SETSLOT", []string{}, false},
		{"SETSLOT", []string{"0", "NODE", "nodeid"}, true},
		{"DELSLOTS", []string{}, false},
		{"DELSLOTS", []string{"0"}, true},
	}

	for _, tt := range tests {
		t.Run(tt.subcommand+"/"+strings.Join(tt.args, ","), func(t *testing.T) {
			args := make([]string, 0, 1+len(tt.args))
			args = append(args, tt.subcommand)
			args = append(args, tt.args...)

			_, err := cc.HandleCommand(args)
			if tt.wantOK {
				if err != nil && strings.Contains(err.Error(), "unknown subcommand") {
					t.Errorf("CLUSTER %s: unexpected unknown subcommand error: %v", args, err)
				}
			} else {
				if err == nil {
					t.Errorf("CLUSTER %s: expected arity error, got nil", args)
				}
			}
		})
	}
}

func TestCommandInfoFlagCheck(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		flag commandFlag
		want bool
	}{
		{"BZPOPMAX", flagNoscript, true},
		{"BZPOPMAX", flagWrite, true},
		{"BZPOPMIN", flagNoscript, true},
		{"BZPOPMIN", flagWrite, true},
		{"ZMPOP", flagWrite, true},
		{"ZMPOP", flagDenyOOM, true},
		{"GETDEL", flagWrite, true},
		{"GETEX", flagWrite, true},
	}
	for _, tt := range tests {
		t.Run(tt.name+"/"+string(tt.flag), func(t *testing.T) {
			c, ok := commandMap[tt.name]
			if !ok {
				t.Fatalf("command %s missing from registry", tt.name)
			}
			found := slices.Contains(c.flags, tt.flag)
			if found != tt.want {
				t.Fatalf(
					"command %s flag %s: got %v, want %v",
					tt.name,
					tt.flag,
					found,
					tt.want,
				)
			}
		})
	}
}

func TestCommandInfoAdminCommands(t *testing.T) {
	t.Parallel()
	adminCmds := []string{"BGSAVE", "CLIENT", "CONFIG", "FLUSHALL", "FLUSHDB",
		"LATENCY", "MODULE", "MONITOR", "REPLCONF", "REPLICAOF", "SAVE",
		"SHUTDOWN", "SLAVEOF", "SLOWLOG"}
	for _, name := range adminCmds {
		c, ok := commandMap[name]
		if !ok {
			t.Fatalf("admin command %s missing from registry", name)
		}
		hasAdmin := slices.Contains(c.flags, flagAdmin)
		if !hasAdmin {
			t.Fatalf("admin command %s missing admin flag", name)
		}
	}
}

func TestCommandInfoPubSubCommands(t *testing.T) {
	t.Parallel()
	pubsubCmds := []string{"PSUBSCRIBE", "PUBLISH", "PUBSUB", "PUNSUBSCRIBE", "SUBSCRIBE", "UNSUBSCRIBE"}
	for _, name := range pubsubCmds {
		c, ok := commandMap[name]
		if !ok {
			t.Fatalf("pubsub command %s missing from registry", name)
		}
		hasPubSub := slices.Contains(c.flags, flagPubSub)
		if !hasPubSub {
			t.Fatalf("pubsub command %s missing pubsub flag", name)
		}
	}
}

func TestCommandInfoArityBounds(t *testing.T) {
	t.Parallel()
	for _, c := range commandRegistry {
		if c.arity == 0 {
			t.Fatalf("command %s has arity 0 which is invalid", c.name)
		}
	}
}

func TestCommandInfoKeyPositionsConsistency(t *testing.T) {
	t.Parallel()
	for _, c := range commandRegistry {
		if c.firstKey == 0 && c.lastKey == 0 && c.step == 0 {
			continue
		}
		if c.firstKey <= 0 && c.firstKey != -1 {
			t.Fatalf("command %s has invalid firstKey: %d", c.name, c.firstKey)
		}
		// lastKey 可为任意负数（Redis 语义：-N 表示倒数第 N 个参数是
		// 最后一个 key，如 BLPOP key... timeout 的 lastKey=-2）。
		if c.lastKey == 0 {
			t.Fatalf("command %s has invalid lastKey: %d", c.name, c.lastKey)
		}
		if c.step <= 0 {
			t.Fatalf("command %s has invalid step: %d", c.name, c.step)
		}
	}
}

func TestHandleCommandDocsExisting(t *testing.T) {
	t.Parallel()
	resp := handleCommand(nil, [][]byte{[]byte("DOCS"), []byte("GET"), []byte("SET")})
	na, ok := resp.(*proto.NestedArray)
	assert.True(t, ok)
	// 每命令 2 个元素：[name, doc]
	assert.Equal(t, 4, len(na.Elems))

	getName, ok := na.Elems[0].(*proto.BulkString)
	assert.True(t, ok)
	assert.Equal(t, "GET", string(*getName))

	// doc 为 [field, value, ...] 数组，包含 arity 字段
	doc, ok := na.Elems[1].(*proto.NestedArray)
	assert.True(t, ok)
	assert.True(t, len(doc.Elems) >= 2)
	// 校验 field 名称出现在 doc 中
	foundArity := false
	for i := 0; i+1 < len(doc.Elems); i += 2 {
		field, ok := doc.Elems[i].(*proto.BulkString)
		if ok && string(*field) == "arity" {
			foundArity = true
		}
	}
	assert.True(t, foundArity)
}

func TestHandleCommandDocsUnknownSkipped(t *testing.T) {
	t.Parallel()
	resp := handleCommand(nil, [][]byte{[]byte("DOCS"), []byte("UNKNOWNCMD")})
	na, ok := resp.(*proto.NestedArray)
	assert.True(t, ok)
	// 未知命令被跳过，返回空数组
	assert.Equal(t, 0, len(na.Elems))
}

func TestHandleCommandDocsAll(t *testing.T) {
	t.Parallel()
	resp := handleCommand(nil, [][]byte{[]byte("DOCS")})
	na, ok := resp.(*proto.NestedArray)
	assert.True(t, ok)
	// 所有命令 × 2（name + doc）
	assert.Equal(t, 2*len(commandRegistry), len(na.Elems))
}

func TestHandleCommandList(t *testing.T) {
	t.Parallel()
	resp := handleCommand(nil, [][]byte{[]byte("LIST")})
	arr, ok := resp.(*proto.Array)
	assert.True(t, ok)
	// 所有命令名
	assert.Equal(t, len(commandRegistry), len(arr.Args))
}

func TestHandleCommandHelp(t *testing.T) {
	t.Parallel()
	resp := handleCommand(nil, [][]byte{[]byte("HELP")})
	arr, ok := resp.(*proto.Array)
	assert.True(t, ok)
	// 帮助文本含子命令说明
	joined := ""
	var joinedSb543 strings.Builder
	for _, a := range arr.Args {
		joinedSb543.WriteString(string(a) + "\n")
	}
	joined += joinedSb543.String()
	assert.True(t, strings.Contains(joined, "GETKEYS"))
	assert.True(t, strings.Contains(joined, "LIST"))
}

func TestHandleCommandGetKeys(t *testing.T) {
	t.Parallel()
	// DEL k1 k2 k3 → 3 个 key
	resp := handleCommand(nil, [][]byte{[]byte("GETKEYS"), []byte("DEL"), []byte("k1"), []byte("k2"), []byte("k3")})
	arr, ok := resp.(*proto.Array)
	assert.True(t, ok)
	assert.Equal(t, 3, len(arr.Args))
	assert.Equal(t, "k1", string(arr.Args[0]))
	assert.Equal(t, "k3", string(arr.Args[2]))

	// SET k v → 1 个 key
	resp = handleCommand(nil, [][]byte{[]byte("GETKEYS"), []byte("SET"), []byte("mykey"), []byte("myval")})
	arr, ok = resp.(*proto.Array)
	assert.True(t, ok)
	assert.Equal(t, 1, len(arr.Args))
	assert.Equal(t, "mykey", string(arr.Args[0]))

	// PING 无 key → 报错
	resp = handleCommand(nil, [][]byte{[]byte("GETKEYS"), []byte("PING")})
	errResp, ok := resp.(*proto.Error)
	assert.True(t, ok)
	assert.True(t, strings.Contains(string(*errResp), "no key arguments"))

	// 未知命令 → 报错
	resp = handleCommand(nil, [][]byte{[]byte("GETKEYS"), []byte("NOSUCHCMD"), []byte("x")})
	errResp, ok = resp.(*proto.Error)
	assert.True(t, ok)
	assert.True(t, strings.Contains(string(*errResp), "Invalid command"))
}

// TestAllDispatchCommands_MatchesRegistry guards the handwritten
// allDispatchCommands registry (used by the startup write-command
// consistency check) against drift from command_info.go. Adding a
// command to one without the other used to be silent until a server
// start (BLMPOP 2026-08-23) — this makes it a compile-time-visible
// test failure instead.
func TestAllDispatchCommands_MatchesRegistry(t *testing.T) {
	t.Parallel()
	for _, c := range commandRegistry {
		if !allDispatchCommands[c.name] {
			t.Errorf("command %q registered in command_info.go but missing from allDispatchCommands", c.name)
		}
	}
	for cmd := range allDispatchCommands {
		found := false
		for _, c := range commandRegistry {
			if c.name == cmd {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("command %q in allDispatchCommands but missing from command_info.go", cmd)
		}
	}
}

// TestHandleCommandGetKeysACLCatalog 守卫 COMMAND GETKEYS 与 ACL 唯一命令目录一致
// （元数据差分收口）：遗留 firstKey/lastKey 路径会漏掉 STORE 目标/多源键/STREAMS/
// 子命令 key，这些断言在旧实现下变红。
func TestHandleCommandGetKeysACLCatalog(t *testing.T) {
	t.Parallel()
	getKeys := func(args ...string) []string {
		t.Helper()
		bargs := make([][]byte, len(args)+1)
		bargs[0] = []byte("GETKEYS")
		for i, a := range args {
			bargs[i+1] = []byte(a)
		}
		resp := handleCommand(nil, bargs)
		arr, ok := resp.(*proto.Array)
		if !ok {
			t.Fatalf("GETKEYS %v: want array, got %#v", args, resp)
		}
		out := make([]string, len(arr.Args))
		for i, k := range arr.Args {
			out[i] = string(k)
		}
		return out
	}
	eq := func(want []string, args ...string) {
		t.Helper()
		got := getKeys(args...)
		if len(got) != len(want) {
			t.Fatalf("GETKEYS %v = %v, want %v", args, got, want)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("GETKEYS %v = %v, want %v", args, got, want)
			}
		}
	}
	eq([]string{"d", "a", "b"}, "ZINTERSTORE", "d", "2", "a", "b")
	eq([]string{"d", "a", "b"}, "ZUNIONSTORE", "d", "2", "a", "b")
	eq([]string{"g", "d"}, "GEORADIUS", "g", "1", "2", "1", "km", "STORE", "d")
	eq([]string{"g", "d"}, "GEORADIUS", "g", "1", "2", "1", "km", "STOREDIST", "d")
	eq([]string{"l", "dest"}, "SORT", "l", "BY", "w_*", "GET", "d_*", "STORE", "dest")
	eq([]string{"a", "b", "c"}, "XREAD", "COUNT", "2", "STREAMS", "a", "b", "c", "0", "0", "0")
	eq([]string{"a", "b"}, "LMPOP", "2", "a", "b", "LEFT")
	eq([]string{"a", "b"}, "ZMPOP", "2", "a", "b", "MIN")
	eq([]string{"k"}, "OBJECT", "ENCODING", "k")
	eq([]string{"k"}, "MEMORY", "USAGE", "k")
	eq([]string{"s"}, "XINFO", "STREAM", "s")
	eq([]string{"s"}, "XGROUP", "CREATE", "s", "g", "0")
	eq([]string{"t", "t2"}, "TS.MADD", "t", "1", "v1", "t2", "2", "v2")

	// 无 key 命令 → 报错（与 Redis 一致）。
	for _, c := range [][]string{{"PING"}, {"SCAN", "0"}, {"SUBSCRIBE", "c"}, {"PUBLISH", "c", "m"}} {
		bargs := make([][]byte, len(c)+1)
		bargs[0] = []byte("GETKEYS")
		for i, a := range c {
			bargs[i+1] = []byte(a)
		}
		resp := handleCommand(nil, bargs)
		errResp, ok := resp.(*proto.Error)
		if !ok || !strings.Contains(string(*errResp), "no key arguments") {
			t.Fatalf("GETKEYS %v: want no key arguments error, got %#v", c, resp)
		}
	}
}
