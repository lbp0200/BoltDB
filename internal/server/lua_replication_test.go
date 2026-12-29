package server

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lbp0200/BoltDB/internal/cluster"
	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/lbp0200/BoltDB/internal/replication"
	"github.com/lbp0200/BoltDB/internal/testutil"
)

// noopReplLogFrame 是 NOOP 墓碑帧的 RESP 编码（store.noopLogValue 同字节）。
const noopReplLogFrame = "*1\r\n$4\r\nNOOP\r\n"

func isNoopReplLogValue(v []byte) bool {
	return string(v) == noopReplLogFrame
}

// setupLuaReplicationHandler 建立 master 角色 Handler（带 ReplicationManager，
// 无实际从节点）用于脚本复制模式单元测试。
func setupLuaReplicationHandler(t *testing.T) (*Handler, *connState) {
	t.Helper()
	h, state := setupTestHandler(t)
	t.Cleanup(func() { _ = h.Db.Close() })
	h.Replication = replication.NewReplicationManager(h.Db)
	h.Replication.SetRole(replication.RoleMaster)
	return h, state
}

func TestLuaReplicationAPI(t *testing.T) {
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	resp := luaExec(t, h, state, "EVAL",
		"return {redis.REPL_ALL,redis.REPL_AOF,redis.REPL_REPLICA,redis.REPL_NONE}", "0")
	arr, ok := resp.(*proto.NestedArray)
	if !ok || len(arr.Elems) != 4 {
		t.Fatalf("REPL constants response = %#v", resp)
	}
	for i, want := range []int64{3, 1, 2, 0} {
		value, ok := arr.Elems[i].(*proto.Integer)
		if !ok || int64(*value) != want {
			t.Fatalf("REPL constant %d = %#v, want %d", i, arr.Elems[i], want)
		}
	}

	for _, mode := range []string{"REPL_ALL", "REPL_NONE", "REPL_AOF"} {
		resp = luaExec(t, h, state, "EVAL", "return redis.set_repl(redis."+mode+")", "0")
		if resp.String() != "$-1\r\n" {
			t.Fatalf("%s return = %#v, want RESP2 nil", mode, resp)
		}
	}
	resp3State := &connState{respVersion: 3}
	for _, mode := range []string{"REPL_NONE", "REPL_AOF"} {
		resp = luaExec(t, h, resp3State, "EVAL", "return redis.set_repl(redis."+mode+")", "0")
		if resp.String() != "_\r\n" {
			t.Fatalf("%s RESP3 return = %#v, want RESP3 Null", mode, resp)
		}
	}
	resp = luaExec(t, h, state, "EVAL", "return redis.replicate_commands()", "0")
	if value, ok := resp.(*proto.Integer); !ok || int64(*value) != 1 {
		t.Fatalf("replicate_commands return = %#v, want :1", resp)
	}
	resp = luaExec(t, h, state, "EVAL", "return redis.set_repl(99)", "0")
	if !strings.Contains(resp.String(),
		"ERR Invalid replication flags. Use REPL_AOF, REPL_REPLICA, REPL_ALL or REPL_NONE.") {
		t.Fatalf("invalid replication flags = %#v", resp)
	}
}

func TestLuaReplicationModesControlPropagation(t *testing.T) {
	h, state := setupLuaReplicationHandler(t)

	cases := []struct {
		name      string
		mode      string
		localOnly bool
	}{
		{"none", "REPL_NONE", true},
		{"aof", "REPL_AOF", true},
		{"replica", "REPL_REPLICA", false},
		{"all", "REPL_ALL", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			before, err := h.Db.ReplLogEntries()
			if err != nil {
				t.Fatal(err)
			}
			key := "lua:repl:" + tc.name
			script := "redis.set_repl(redis." + tc.mode + "); return redis.call(\"SET\",\"" + key + "\",\"v\")"
			resp := luaExec(t, h, state, "EVAL", script, "0")
			if resp.String() != proto.OK.String() {
				t.Fatalf("%s SET = %#v, want OK", tc.mode, resp)
			}
			if got, err := h.Db.Get(key); err != nil || got != "v" {
				t.Fatalf("%s local value = %q, %v", tc.mode, got, err)
			}
			after, err := h.Db.ReplLogEntries()
			if err != nil {
				t.Fatal(err)
			}
			if got := len(after) - len(before); got != 1 {
				t.Fatalf("%s REPLLOG growth = %d, want 1", tc.mode, got)
			}
			frame := after[len(after)-1].Value
			if tc.localOnly {
				if !isNoopReplLogValue(frame) {
					t.Fatalf("%s replicated frame = %q, want NOOP", tc.mode, frame)
				}
				if bytes.Contains(frame, []byte(key)) {
					t.Fatalf("%s NOOP frame leaked key: %q", tc.mode, frame)
				}
				return
			}
			if !strings.Contains(string(frame), "SET") || !strings.Contains(string(frame), key) {
				t.Fatalf("%s replicated frame = %q, want SET %s", tc.mode, frame, key)
			}
		})
	}
}

func TestLuaReplicateCommandsIsNoop(t *testing.T) {
	h, state := setupLuaReplicationHandler(t)

	before, err := h.Db.ReplLogEntries()
	if err != nil {
		t.Fatal(err)
	}
	resp := luaExec(t, h, state, "EVAL",
		`redis.set_repl(redis.REPL_NONE); redis.replicate_commands(); return redis.call("SET","lua:repl:rc:local","v")`, "0")
	if resp.String() != proto.OK.String() {
		t.Fatalf("NONE + replicate_commands SET = %#v, want OK", resp)
	}
	if got, err := h.Db.Get("lua:repl:rc:local"); err != nil || got != "v" {
		t.Fatalf("NONE + replicate_commands local value = %q, %v", got, err)
	}
	after, err := h.Db.ReplLogEntries()
	if err != nil {
		t.Fatal(err)
	}
	if len(after)-len(before) != 1 || !isNoopReplLogValue(after[len(after)-1].Value) {
		t.Fatalf("replicate_commands must not reset set_repl: growth=%d last=%q",
			len(after)-len(before), after[len(after)-1].Value)
	}

	before = after
	resp = luaExec(t, h, state, "EVAL",
		`redis.set_repl(redis.REPL_REPLICA); redis.replicate_commands(); `+
			`return redis.call("SET","lua:repl:rc:replica","v")`, "0")
	if resp.String() != proto.OK.String() {
		t.Fatalf("REPLICA + replicate_commands SET = %#v, want OK", resp)
	}
	after, err = h.Db.ReplLogEntries()
	if err != nil {
		t.Fatal(err)
	}
	if len(after)-len(before) != 1 {
		t.Fatalf("REPLICA REPLLOG growth = %d, want 1", len(after)-len(before))
	}
	frame := string(after[len(after)-1].Value)
	if isNoopReplLogValue(after[len(after)-1].Value) || !strings.Contains(frame, "lua:repl:rc:replica") {
		t.Fatalf("REPLICA escaped local-only after replicate_commands: %q", frame)
	}
}

func TestLuaReplicationMixedModeSwitch(t *testing.T) {
	h, state := setupLuaReplicationHandler(t)

	before, err := h.Db.ReplLogEntries()
	if err != nil {
		t.Fatal(err)
	}
	resp := luaExec(t, h, state, "EVAL",
		`redis.set_repl(redis.REPL_NONE); redis.call("SET","lua:mix:a","1"); `+
			`redis.set_repl(redis.REPL_REPLICA); return redis.call("SET","lua:mix:b","2")`, "0")
	if resp.String() != proto.OK.String() {
		t.Fatalf("mixed NONE->REPLICA = %#v, want OK", resp)
	}
	for key, want := range map[string]string{"lua:mix:a": "1", "lua:mix:b": "2"} {
		if got, err := h.Db.Get(key); err != nil || got != want {
			t.Fatalf("master %s = %q, %v; want %q", key, got, err, want)
		}
	}
	after, err := h.Db.ReplLogEntries()
	if err != nil {
		t.Fatal(err)
	}
	if len(after)-len(before) != 2 {
		t.Fatalf("mixed REPLLOG growth = %d, want 2", len(after)-len(before))
	}
	if !isNoopReplLogValue(after[len(before)].Value) {
		t.Fatalf("NONE frame = %q, want NOOP", after[len(before)].Value)
	}
	if frame := string(after[len(before)+1].Value); !strings.Contains(frame, "SET") ||
		!strings.Contains(frame, "lua:mix:b") {
		t.Fatalf("REPLICA frame = %q, want SET lua:mix:b", frame)
	}

	before = after
	resp = luaExec(t, h, state, "EVAL",
		`redis.set_repl(redis.REPL_AOF); redis.call("SET","lua:mix:c","3"); `+
			`redis.set_repl(redis.REPL_ALL); return redis.call("SET","lua:mix:d","4")`, "0")
	if resp.String() != proto.OK.String() {
		t.Fatalf("mixed AOF->ALL = %#v, want OK", resp)
	}
	after, err = h.Db.ReplLogEntries()
	if err != nil {
		t.Fatal(err)
	}
	if len(after)-len(before) != 2 {
		t.Fatalf("AOF->ALL REPLLOG growth = %d, want 2", len(after)-len(before))
	}
	if !isNoopReplLogValue(after[len(before)].Value) {
		t.Fatalf("AOF frame = %q, want NOOP", after[len(before)].Value)
	}
	if frame := string(after[len(before)+1].Value); !strings.Contains(frame, "SET") ||
		!strings.Contains(frame, "lua:mix:d") {
		t.Fatalf("ALL frame = %q, want SET lua:mix:d", frame)
	}

	// 下一次脚本未调用 set_repl：恢复默认 REPL_ALL。
	before = after
	resp = luaExec(t, h, state, "EVAL", `return redis.call("SET","lua:mix:default","5")`, "0")
	if resp.String() != proto.OK.String() {
		t.Fatalf("default mode SET = %#v, want OK", resp)
	}
	after, err = h.Db.ReplLogEntries()
	if err != nil {
		t.Fatal(err)
	}
	if len(after)-len(before) != 1 {
		t.Fatalf("default mode REPLLOG growth = %d, want 1", len(after)-len(before))
	}
	if frame := string(after[len(after)-1].Value); !strings.Contains(frame, "SET") ||
		!strings.Contains(frame, "lua:mix:default") {
		t.Fatalf("default mode frame = %q, want SET lua:mix:default", frame)
	}
}

func TestLuaReplicationLocalOnlySurvivesScriptError(t *testing.T) {
	h, state := setupLuaReplicationHandler(t)

	before, err := h.Db.ReplLogEntries()
	if err != nil {
		t.Fatal(err)
	}
	resp := luaExec(t, h, state, "EVAL",
		`redis.set_repl(redis.REPL_NONE); redis.call("SET","lua:err:local","v"); `+
			`return redis.call("INCR","lua:err:local")`, "0")
	if !isErrorResponse(resp) {
		t.Fatalf("INCR on string = %#v, want error", resp)
	}
	if got, err := h.Db.Get("lua:err:local"); err != nil || got != "v" {
		t.Fatalf("local-only write not preserved after script error: %q, %v", got, err)
	}
	after, err := h.Db.ReplLogEntries()
	if err != nil {
		t.Fatal(err)
	}
	if len(after) <= len(before) {
		t.Fatal("local-only write before script error produced no REPLLOG tombstone")
	}
	for _, e := range after[len(before):] {
		if !isNoopReplLogValue(e.Value) {
			t.Fatalf("local-only/error frame = %q, want NOOP tombstone", e.Value)
		}
	}

	before = after
	resp = luaExec(t, h, state, "EVAL", `return redis.call("SET","lua:err:after","v")`, "0")
	if resp.String() != proto.OK.String() {
		t.Fatalf("next default-mode SET = %#v, want OK", resp)
	}
	after, err = h.Db.ReplLogEntries()
	if err != nil {
		t.Fatal(err)
	}
	if len(after)-len(before) != 1 || isNoopReplLogValue(after[len(after)-1].Value) {
		t.Fatalf("default-mode frame after error = growth %d value %q, want SET",
			len(after)-len(before), after[len(after)-1].Value)
	}
}

func TestLuaReplicationLocalOnlyFlushDB(t *testing.T) {
	h, state := setupLuaReplicationHandler(t)
	if err := h.Db.Set("lua:flush:seed", "1"); err != nil {
		t.Fatal(err)
	}
	seedEntries, err := h.Db.ReplLogEntries()
	if err != nil {
		t.Fatal(err)
	}

	resp := luaExec(t, h, state, "EVAL",
		`redis.set_repl(redis.REPL_NONE); redis.call("FLUSHDB"); `+
			`return redis.call("SET","lua:flush:local","v")`, "0")
	if resp.String() != proto.OK.String() {
		t.Fatalf("local-only FLUSHDB+SET = %#v, want OK", resp)
	}
	if _, err := h.Db.Get("lua:flush:seed"); err == nil {
		t.Fatal("local-only FLUSHDB did not clear seed key on master")
	}
	if got, err := h.Db.Get("lua:flush:local"); err != nil || got != "v" {
		t.Fatalf("master local key after FLUSHDB = %q, %v", got, err)
	}
	// local-only FLUSHDB 只清用户数据，必须保留旧 REPLLOG，避免副本 ts 空洞
	// 断连/FULLRESYNC 把本地数据集同步过去；新增帧均为连续 NOOP。
	after, err := h.Db.ReplLogEntries()
	if err != nil {
		t.Fatal(err)
	}
	if len(after) <= len(seedEntries)+1 {
		t.Fatalf("local-only FLUSHDB produced too few frames: before=%d after=%d",
			len(seedEntries), len(after))
	}
	for i, e := range seedEntries {
		if after[i].TS != e.TS || !bytes.Equal(after[i].Value, e.Value) {
			t.Fatalf("old REPLLOG entry %d changed: ts %d -> %d", i, e.TS, after[i].TS)
		}
	}
	for i, e := range after {
		if i >= len(seedEntries) && !isNoopReplLogValue(e.Value) {
			t.Fatalf("local-only frame %d = %q, want NOOP", i, e.Value)
		}
		if i > 0 && e.TS != after[i-1].TS+1 {
			t.Fatalf("REPLLOG ts gap after FLUSHDB: %d -> %d", after[i-1].TS, e.TS)
		}
	}
	resp = adminExec(t, h, state, "SET", "lua:flush:after", "v")
	if resp.String() != proto.OK.String() {
		t.Fatalf("SET after local-only FLUSHDB = %#v, want OK", resp)
	}
	after2, err := h.Db.ReplLogEntries()
	if err != nil {
		t.Fatal(err)
	}
	if len(after2) != len(after)+1 || after2[len(after2)-1].TS != after[len(after)-1].TS+1 {
		t.Fatalf("REPLLOG after post-flush SET = %d entries", len(after2))
	}
	if frame := string(after2[len(after2)-1].Value); !strings.Contains(frame, "SET") ||
		!strings.Contains(frame, "lua:flush:after") {
		t.Fatalf("post-flush frame = %q, want SET lua:flush:after", frame)
	}
}

func TestLuaReplicationLocalOnlyFlushDBTrackingInvalidatesAll(t *testing.T) {
	h, state := setupLuaReplicationHandler(t)
	t.Cleanup(h.stopTrackingExpiry)
	reader := trackingTestClient(h, 9001)
	if !h.trackingRegisterOn(reader, 0, false, nil) {
		t.Fatal("tracking register failed")
	}
	h.trackingReadKeys(reader, "GET", [][]byte{[]byte("lua:flush:tracking")})
	if err := h.Db.Set("lua:flush:tracking", "v"); err != nil {
		t.Fatal(err)
	}
	h.refreshTrackingExpiry([]string{"lua:flush:tracking"})
	resp := luaExec(t, h, state, "EVAL",
		`redis.set_repl(redis.REPL_NONE); redis.call("FLUSHDB"); `+
			`return redis.call("SET","lua:flush:local","v")`, "0")
	if resp.String() != proto.OK.String() {
		t.Fatalf("local-only FLUSHDB = %#v, want OK", resp)
	}
	pushes := drainPushes(reader.trackingOut)
	var sawFlush bool
	for _, p := range pushes {
		if len(p.Elems) == 2 {
			if _, ok := p.Elems[1].(*proto.Null); ok {
				sawFlush = true
			}
		}
	}
	if !sawFlush {
		t.Fatalf("local-only FLUSHDB did not emit invalidate+null; pushes=%#v", pushes)
	}
	h.trackingExpiry().mu.Lock()
	timerCount := len(h.trackingExpiry().timers)
	h.trackingExpiry().mu.Unlock()
	if timerCount != 0 {
		t.Fatalf("local-only FLUSHDB left %d expiry timers, want 0", timerCount)
	}
}

func TestLuaReplicationEvalRosSetRepl(t *testing.T) {
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	for _, mode := range []string{"REPL_NONE", "REPL_AOF"} {
		resp := luaExec(t, h, state, "EVAL_RO", "return redis.set_repl(redis."+mode+")", "0")
		if resp.String() != "$-1\r\n" {
			t.Fatalf("EVAL_RO set_repl %s = %#v, want nil", mode, resp)
		}
	}
	resp := luaExec(t, h, state, "EVAL_RO",
		`redis.set_repl(redis.REPL_NONE); return redis.call("SET","lua:ro:key","v")`, "0")
	if !isErrorResponse(resp) ||
		!strings.Contains(resp.String(), "Write commands are not allowed from read-only scripts.") {
		t.Fatalf("EVAL_RO write after set_repl = %#v, want read-only error", resp)
	}
}

func TestLuaReplicationLocalOnlyConcurrentWrites(t *testing.T) {
	h, _ := setupTestHandler(t)
	defer h.Db.Close()
	h.Replication = replication.NewReplicationManager(h.Db)
	h.Replication.SetRole(replication.RoleMaster)

	const n = 25
	localState := &connState{ctx: context.Background()}
	extState := &connState{ctx: context.Background()}
	errCh := make(chan error, 2*n)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := range n {
			key := fmt.Sprintf("lua:conc:local:%d", i)
			resp := execViaProcessRequest(t, h, localState, "EVAL",
				`redis.set_repl(redis.REPL_NONE); return redis.call("SET",KEYS[1],ARGV[1])`,
				"1", key, "lv")
			if resp.String() != proto.OK.String() {
				errCh <- fmt.Errorf("local EVAL %d = %#v", i, resp)
				return
			}
		}
	}()
	go func() {
		defer wg.Done()
		for i := range n {
			key := fmt.Sprintf("lua:conc:ext:%d", i)
			resp := execViaProcessRequest(t, h, extState, "SET", key, "ev")
			if resp.String() != proto.OK.String() {
				errCh <- fmt.Errorf("external SET %d = %#v", i, resp)
				return
			}
		}
	}()
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	entries, err := h.Db.ReplLogEntries()
	if err != nil {
		t.Fatal(err)
	}
	noops, extFrames := 0, 0
	for _, e := range entries {
		if isNoopReplLogValue(e.Value) {
			noops++
			continue
		}
		frame := string(e.Value)
		if strings.Contains(frame, "lua:conc:local:") {
			t.Fatalf("local-only write leaked into data frame: %q", frame)
		}
		if strings.HasPrefix(frame, "*3\r\n$3\r\nSET\r\n") &&
			strings.Contains(frame, "lua:conc:ext:") {
			extFrames++
			continue
		}
		t.Fatalf("unexpected REPLLOG frame ts=%d value=%q", e.TS, frame)
	}
	if noops != n {
		t.Fatalf("NOOP frames = %d, want %d", noops, n)
	}
	if extFrames != n {
		t.Fatalf("external SET frames = %d, want %d", extFrames, n)
	}
}

func TestLuaReplicationLocalOnlyBlockingWaitGate(t *testing.T) {
	h, _ := setupTestHandler(t)
	defer h.Db.Close()
	h.Replication = replication.NewReplicationManager(h.Db)
	h.Replication.SetRole(replication.RoleMaster)

	blpopCtx, cancelBLPop := context.WithCancel(context.Background())
	defer cancelBLPop()
	blpopState := &connState{ctx: blpopCtx}
	localState := &connState{ctx: context.Background()}
	pushState := &connState{ctx: context.Background()}

	blpopDone := make(chan proto.RESP, 1)
	go func() {
		blpopDone <- execViaProcessRequest(t, h, blpopState, "BLPOP", "gate:list", "0")
	}()
	blocked := testutil.Poll(t.Context(), 5*time.Second, func() bool {
		return blpopState.blocking.Load() && h.Db.GetBlockedClientCount() > 0
	})
	if !blocked {
		cancelBLPop()
		t.Fatal("BLPOP did not enter blocking wait")
	}

	evalDone := make(chan proto.RESP, 1)
	go func() {
		evalDone <- execViaProcessRequest(t, h, localState, "EVAL",
			`redis.set_repl(redis.REPL_NONE); return redis.call("SET","gate:local","v")`, "0")
	}()
	select {
	case resp := <-evalDone:
		if resp.String() != proto.OK.String() {
			t.Fatalf("local-only EVAL while BLPOP waits = %#v, want OK", resp)
		}
	case <-time.After(5 * time.Second):
		cancelBLPop()
		<-blpopDone
		t.Fatal("local-only EVAL blocked by waiting BLPOP (repl gate not paused)")
	}

	if got, err := h.Db.Get("gate:local"); err != nil || got != "v" {
		t.Fatalf("local key during BLPOP wait = %q, %v", got, err)
	}
	if resp := execViaProcessRequest(t, h, pushState, "RPUSH", "gate:list", "item1"); isErrorResponse(resp) {
		t.Fatalf("RPUSH wake = %#v", resp)
	}
	select {
	case resp := <-blpopDone:
		arr, ok := resp.(*proto.Array)
		if !ok || len(arr.Args) != 2 ||
			string(arr.Args[0]) != "gate:list" || string(arr.Args[1]) != "item1" {
			t.Fatalf("BLPOP response = %#v, want [gate:list item1]", resp)
		}
	case <-time.After(5 * time.Second):
		cancelBLPop()
		t.Fatal("BLPOP did not wake after RPUSH")
	}

	entries, err := h.Db.ReplLogEntries()
	if err != nil {
		t.Fatal(err)
	}
	noops, hasPush, hasPop := 0, false, false
	for _, e := range entries {
		frame := string(e.Value)
		if isNoopReplLogValue(e.Value) {
			noops++
			continue
		}
		if strings.Contains(frame, "gate:local") {
			t.Fatalf("local-only key leaked into data frame: %q", frame)
		}
		if strings.Contains(frame, "RPUSH") && strings.Contains(frame, "gate:list") {
			hasPush = true
		}
		if strings.Contains(frame, "LPOP") && strings.Contains(frame, "gate:list") {
			hasPop = true
		}
	}
	if noops < 2 {
		t.Fatalf("expected NOOP frames for failed pop attempt + local-only SET, got %d", noops)
	}
	if !hasPush || !hasPop {
		t.Fatalf("expected data frames RPUSH=%v BLPOP-pop(LPOP)=%v (pop must not be suppressed)",
			hasPush, hasPop)
	}
}

func TestLuaReplicationLocalOnlyInsideExec(t *testing.T) {
	h, _ := setupLuaReplicationHandler(t)
	state := &connState{ctx: context.Background()}

	if resp := execViaProcessRequest(t, h, state, "MULTI"); resp.String() != proto.OK.String() {
		t.Fatalf("MULTI = %#v, want OK", resp)
	}
	resp := execViaProcessRequest(t, h, state, "EVAL",
		`redis.set_repl(redis.REPL_NONE); return redis.call("SET","lua:exec:local","v")`, "0")
	if resp.String() != proto.NewSimpleString("QUEUED").String() {
		t.Fatalf("queued EVAL = %#v, want QUEUED", resp)
	}
	before, err := h.Db.ReplLogEntries()
	if err != nil {
		t.Fatal(err)
	}

	done := make(chan proto.RESP, 1)
	go func() {
		done <- execViaProcessRequest(t, h, state, "EXEC")
	}()
	select {
	case resp = <-done:
		arr, ok := resp.(*proto.NestedArray)
		if !ok || len(arr.Elems) != 1 || arr.Elems[0].String() != proto.OK.String() {
			t.Fatalf("EXEC response = %#v, want [OK]", resp)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("EXEC with local-only EVAL deadlocked on repl gate")
	}
	if got, err := h.Db.Get("lua:exec:local"); err != nil || got != "v" {
		t.Fatalf("EXEC local-only value = %q, %v; want v", got, err)
	}
	after, err := h.Db.ReplLogEntries()
	if err != nil {
		t.Fatal(err)
	}
	if len(after)-len(before) != 1 || !isNoopReplLogValue(after[len(after)-1].Value) {
		t.Fatalf("EXEC local-only REPLLOG growth=%d last=%q, want single NOOP",
			len(after)-len(before), after[len(after)-1].Value)
	}
}

func TestLuaReplicationLocalOnlySnapshotFence(t *testing.T) {
	h, state := setupLuaReplicationHandler(t)
	for _, tc := range []struct {
		name   string
		cmd    string
		script string
	}{
		{"eval", "EVAL", `redis.set_repl(redis.REPL_NONE); return redis.call("SET","lua:fence:eval","v")`},
		{"eval_mset", "EVAL", `redis.set_repl(redis.REPL_NONE); return redis.call("MSET","lua:fence:a","1","lua:fence:b","2")`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			snapshotStarted := make(chan struct{})
			releaseSnapshot := make(chan struct{})
			snapshotDone := make(chan struct{})
			go func() {
				h.Db.SnapshotMuLock()
				close(snapshotStarted)
				<-releaseSnapshot
				h.Db.SnapshotMuUnlock()
				close(snapshotDone)
			}()
			<-snapshotStarted
			evalDone := make(chan proto.RESP, 1)
			go func() {
				evalDone <- execViaProcessRequest(t, h, state, tc.cmd, tc.script, "0")
			}()
			select {
			case resp := <-evalDone:
				close(releaseSnapshot)
				<-snapshotDone
				t.Fatalf("local-only command bypassed snapshot fence: %#v", resp)
			case <-time.After(100 * time.Millisecond):
			}
			close(releaseSnapshot)
			<-snapshotDone
			select {
			case resp := <-evalDone:
				if resp.String() != proto.OK.String() {
					t.Fatalf("local-only fenced command = %#v, want OK", resp)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("local-only command deadlocked on snapshot fence")
			}
		})
	}
}

// TestLuaReplicationClusterGateNoNestedRLockDeadlock 回归 CLUSTER 外部写门：
// server 顶层 CLUSTER 或 EXEC 已持 RLock，内部实现不得再次 RLock；并发
// local-only writer 排队也不能使 CLUSTER 自死锁，DEL 必须保持数据帧。
func TestLuaReplicationClusterGateNoNestedRLockDeadlock(t *testing.T) {
	h, state := setupLuaReplicationHandler(t)
	c, err := cluster.NewCluster(t.Context(), h.Db, "", "127.0.0.1:6379")
	if err != nil {
		t.Fatal(err)
	}
	h.Cluster = c

	for _, tc := range []struct {
		name string
		exec bool
	}{
		{"top_level", false},
		{"exec", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			key := fmt.Sprintf("cluster:gate:%s", tc.name)
			if err := h.Db.Set(key, "v"); err != nil {
				t.Fatal(err)
			}
			before, err := h.Db.ReplLogEntries()
			if err != nil {
				t.Fatal(err)
			}
			// 先让 local-only writer 排队：顶层 CLUSTER/EXEC 外层已持读锁时，
			// 若内部实现再嵌套 RLock，就会被这个 writer 永久挡住。
			entered := make(chan struct{})
			release := make(chan struct{})
			localDone := make(chan struct{})
			go func() {
				h.Db.WithLocalOnlyReplication(func() {
					close(entered)
					<-release
				})
				close(localDone)
			}()
			<-entered
			clusterDone := make(chan proto.RESP, 1)
			go func() {
				if tc.exec {
					if resp := execViaProcessRequest(t, h, state, "MULTI"); resp.String() != proto.OK.String() {
						t.Errorf("MULTI = %#v", resp)
						clusterDone <- resp
						return
					}
					if resp := execViaProcessRequest(t, h, state, "CLUSTER", "DELKEYSINSLOT",
						fmt.Sprintf("%d", cluster.Slot(key))); resp.String() != proto.NewSimpleString("QUEUED").String() {
						t.Errorf("queued CLUSTER = %#v", resp)
						clusterDone <- resp
						return
					}
					clusterDone <- execViaProcessRequest(t, h, state, "EXEC")
					return
				}
				clusterDone <- execViaProcessRequest(t, h, state, "CLUSTER", "DELKEYSINSLOT",
					fmt.Sprintf("%d", cluster.Slot(key)))
			}()
			select {
			case resp := <-clusterDone:
				close(release)
				<-localDone
				t.Fatalf("CLUSTER did not wait for local-only gate: %#v", resp)
			case <-time.After(100 * time.Millisecond):
			}
			close(release)
			<-localDone
			select {
			case resp := <-clusterDone:
				if tc.exec {
					arr, ok := resp.(*proto.NestedArray)
					if !ok || len(arr.Elems) != 1 {
						t.Fatalf("EXEC CLUSTER response = %#v", resp)
					}
					if _, ok := arr.Elems[0].(*proto.Integer); !ok {
						t.Fatalf("EXEC CLUSTER result = %#v, want integer", resp)
					}
				} else if _, ok := resp.(*proto.Integer); !ok {
					t.Fatalf("CLUSTER DELKEYSINSLOT = %#v, want integer", resp)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("CLUSTER deadlocked on nested repl gate RLock")
			}
			exists, err := h.Db.Exists(key)
			if err != nil || exists {
				t.Fatalf("CLUSTER deleted key still exists=%v err=%v", exists, err)
			}
			entries, err := h.Db.ReplLogEntries()
			if err != nil {
				t.Fatal(err)
			}
			if len(entries) <= len(before) {
				t.Fatal("CLUSTER did not append a frame")
			}
			last := string(entries[len(entries)-1].Value)
			if !strings.Contains(last, "DEL") || !strings.Contains(last, key) {
				t.Fatalf("CLUSTER DEL frame = %q, want DEL %s", last, key)
			}
		})
	}
}
