package integration

import (
	"testing"
	"time"

	"github.com/lbp0200/BoltDB/internal/testutil"
)

const integrationNoopFrame = "*1\r\n$4\r\nNOOP\r\n"

// assertLocalOnlyNoopFrame 断言 beforeTS 之后恰好提交一条 NOOP 墓碑（本地写
// 不复制命令帧但占住 ts，副本仅推进水位）。
func assertLocalOnlyNoopFrame(t *testing.T, e *aclReplEnv, beforeTS uint64) uint64 {
	t.Helper()
	afterTS, err := e.masterRepl.CurrentTS()
	if err != nil {
		t.Fatalf("master CurrentTS: %v", err)
	}
	if afterTS <= beforeTS {
		t.Fatalf("master ts did not advance on local-only write: %d -> %d", beforeTS, afterTS)
	}
	entries, err := e.masterHandler.Db.ReplLogEntriesFrom(beforeTS + 1)
	if err != nil {
		t.Fatalf("master ReplLogEntriesFrom: %v", err)
	}
	if len(entries) != 1 {
		t.Fatalf("local-only write produced %d REPLLOG frames, want 1", len(entries))
	}
	if string(entries[0].Value) != integrationNoopFrame {
		t.Fatalf("local-only REPLLOG frame ts=%d = %q, want NOOP", entries[0].TS, entries[0].Value)
	}
	return afterTS
}

func clientHasKey(t *testing.T, e *aclReplEnv, replica bool, key string) bool {
	t.Helper()
	client := e.masterClient
	if replica {
		client = e.replicaClient
	}
	n, err := client.Exists(t.Context(), key).Result()
	if err != nil {
		t.Fatalf("EXISTS %s: %v", key, err)
	}
	return n > 0
}

// TestLuaReplicationLocalOnlyMasterReplica 验证 Lua REPL_NONE/REPL_AOF 在真实
// 主从复制下的 local-only 语义：master 本地可见、replica 无 key，REPLLOG 写
// NOOP 墓碑保持 ts 连续，后续正常写/模式恢复继续复制且不触发重连风暴。
func TestLuaReplicationLocalOnlyMasterReplica(t *testing.T) {
	t.Parallel()
	e := setupACLReplication(t, nil, "", "")
	e.startReplication(t)
	ctx := t.Context()

	if !e.waitPropagated(t, "lua:local:baseline", "v0") {
		t.Fatal("initial replication did not propagate")
	}
	baselineReconnects := e.replicaRepl.GetReconnectCount()
	assertNoReconnectStorm := func(phase string) {
		t.Helper()
		if got := e.replicaRepl.GetReconnectCount(); got != baselineReconnects {
			t.Fatalf("%s: replica reconnect count = %d, want %d (NOOP ts continuity broken)",
				phase, got, baselineReconnects)
		}
	}

	// 1) REPL_NONE：本地写只在 master 可见，副本无 key。
	beforeTS, err := e.masterRepl.CurrentTS()
	if err != nil {
		t.Fatalf("master CurrentTS: %v", err)
	}
	if err := e.masterClient.Do(ctx, "EVAL",
		`redis.set_repl(redis.REPL_NONE); return redis.call("SET",KEYS[1],ARGV[1])`,
		"1", "lua:local:none", "v1").Err(); err != nil {
		t.Fatalf("EVAL REPL_NONE SET: %v", err)
	}
	assertLocalOnlyNoopFrame(t, e, beforeTS)
	if !clientHasKey(t, e, false, "lua:local:none") {
		t.Fatal("master missing local-only REPL_NONE key")
	}
	if !e.waitPropagated(t, "lua:local:barrier:none", "b1") {
		t.Fatal("barrier write after REPL_NONE did not propagate")
	}
	if clientHasKey(t, e, true, "lua:local:none") {
		t.Fatal("replica unexpectedly has REPL_NONE local-only key")
	}
	assertNoReconnectStorm("REPL_NONE")

	// 2) REPL_AOF：同样 local-only（AOF 未实现，不创建 AOF 文件/缓冲）。
	beforeTS, err = e.masterRepl.CurrentTS()
	if err != nil {
		t.Fatalf("master CurrentTS: %v", err)
	}
	if err := e.masterClient.Do(ctx, "EVAL",
		`redis.set_repl(redis.REPL_AOF); return redis.call("SET",KEYS[1],ARGV[1])`,
		"1", "lua:local:aof", "v2").Err(); err != nil {
		t.Fatalf("EVAL REPL_AOF SET: %v", err)
	}
	assertLocalOnlyNoopFrame(t, e, beforeTS)
	if !clientHasKey(t, e, false, "lua:local:aof") {
		t.Fatal("master missing local-only REPL_AOF key")
	}
	if !e.waitPropagated(t, "lua:local:barrier:aof", "b2") {
		t.Fatal("barrier write after REPL_AOF did not propagate")
	}
	if clientHasKey(t, e, true, "lua:local:aof") {
		t.Fatal("replica unexpectedly has REPL_AOF local-only key")
	}
	assertNoReconnectStorm("REPL_AOF")

	// 3) 同一脚本内 NONE -> ALL：仅后续写复制。
	if err := e.masterClient.Do(ctx, "EVAL",
		`redis.set_repl(redis.REPL_NONE); redis.call("SET",KEYS[1],"1"); `+
			`redis.set_repl(redis.REPL_ALL); return redis.call("SET",KEYS[2],"2")`,
		"2", "lua:local:mix:local", "lua:local:mix:all").Err(); err != nil {
		t.Fatalf("EVAL NONE->ALL: %v", err)
	}
	if !clientHasKey(t, e, false, "lua:local:mix:local") ||
		!clientHasKey(t, e, false, "lua:local:mix:all") {
		t.Fatal("master missing mixed-mode keys")
	}
	ok := testutil.Poll(ctx, 8*time.Second, func() bool {
		v, err := e.replicaClient.Get(ctx, "lua:local:mix:all").Result()
		return err == nil && v == "2"
	})
	if !ok {
		t.Fatal("replica missing post-switch REPL_ALL write")
	}
	if clientHasKey(t, e, true, "lua:local:mix:local") {
		t.Fatal("replica unexpectedly has pre-switch local-only key")
	}
	assertNoReconnectStorm("NONE->ALL")

	// 4) replicate_commands() 不重置 set_repl：后续写仍 local-only。
	if err := e.masterClient.Do(ctx, "EVAL",
		`redis.set_repl(redis.REPL_NONE); redis.call("SET",KEYS[1],"1"); `+
			`redis.replicate_commands(); return redis.call("SET",KEYS[2],"2")`,
		"2", "lua:local:rc:1", "lua:local:rc:2").Err(); err != nil {
		t.Fatalf("EVAL replicate_commands: %v", err)
	}
	if !clientHasKey(t, e, false, "lua:local:rc:1") ||
		!clientHasKey(t, e, false, "lua:local:rc:2") {
		t.Fatal("master missing replicate_commands local-only keys")
	}
	if !e.waitPropagated(t, "lua:local:barrier:rc", "b3") {
		t.Fatal("barrier write after replicate_commands did not propagate")
	}
	if clientHasKey(t, e, true, "lua:local:rc:1") ||
		clientHasKey(t, e, true, "lua:local:rc:2") {
		t.Fatal("replicate_commands unexpectedly restored replication mode")
	}
	assertNoReconnectStorm("replicate_commands")

	// 5) 默认模式跨脚本调用恢复 REPL_ALL。
	if err := e.masterClient.Do(ctx, "EVAL",
		`return redis.call("SET",KEYS[1],ARGV[1])`, "1", "lua:local:default", "v5").Err(); err != nil {
		t.Fatalf("EVAL default mode: %v", err)
	}
	ok = testutil.Poll(ctx, 8*time.Second, func() bool {
		v, err := e.replicaClient.Get(ctx, "lua:local:default").Result()
		return err == nil && v == "v5"
	})
	if !ok {
		t.Fatal("replica missing default-mode script write")
	}
	assertNoReconnectStorm("default mode")
}

// TestLuaReplicationLocalOnlyFlushDBKeepsReplicaSeed 回归 local-only FLUSHDB：
// 只清 master 用户数据并写连续 NOOP，不得删除旧 REPLLOG 使副本断连/FULLRESYNC
// 并把本地清库/本地 key 同步过去。普通 FLUSHDB 的 REPLLOG 重建语义保持不变。
func TestLuaReplicationLocalOnlyFlushDBKeepsReplicaSeed(t *testing.T) {
	t.Parallel()
	e := setupACLReplication(t, nil, "", "")
	e.startReplication(t)
	ctx := t.Context()
	if !e.waitPropagated(t, "lua:local:flush:baseline", "v") {
		t.Fatal("initial replication did not propagate")
	}
	baselineReconnects := e.replicaRepl.GetReconnectCount()

	before, err := e.masterHandler.Db.ReplLogEntries()
	if err != nil {
		t.Fatal(err)
	}
	if err := e.masterClient.Do(ctx, "EVAL",
		`redis.set_repl(redis.REPL_NONE); redis.call("FLUSHDB"); `+
			`return redis.call("SET",KEYS[1],ARGV[1])`,
		"1", "lua:local:flush:local", "v").Err(); err != nil {
		t.Fatalf("EVAL local-only FLUSHDB: %v", err)
	}
	if clientHasKey(t, e, false, "lua:local:flush:baseline") {
		t.Fatal("master baseline key survived local-only FLUSHDB")
	}
	if !clientHasKey(t, e, false, "lua:local:flush:local") {
		t.Fatal("master local-only key missing after FLUSHDB")
	}

	after, err := e.masterHandler.Db.ReplLogEntries()
	if err != nil {
		t.Fatal(err)
	}
	if len(after) <= len(before)+1 {
		t.Fatalf("local-only FLUSHDB produced too few frames: before=%d after=%d",
			len(before), len(after))
	}
	for i, entry := range before {
		if after[i].TS != entry.TS || string(after[i].Value) != string(entry.Value) {
			t.Fatalf("old REPLLOG entry %d changed: ts %d -> %d", i, entry.TS, after[i].TS)
		}
	}
	for i := 1; i < len(after); i++ {
		if after[i].TS != after[i-1].TS+1 {
			t.Fatalf("REPLLOG ts gap: %d -> %d", after[i-1].TS, after[i].TS)
		}
	}
	for i, entry := range after[len(before):] {
		if string(entry.Value) != integrationNoopFrame {
			t.Fatalf("local-only FLUSHDB frame %d = %q, want NOOP", i, entry.Value)
		}
	}

	// 正常写作为复制屏障：旧 seed 在副本保留，本地 key 不出现，无重连/FULLRESYNC。
	if !e.waitPropagated(t, "lua:local:flush:barrier", "b") {
		t.Fatal("barrier write after local-only FLUSHDB did not propagate")
	}
	if got, err := e.replicaClient.Get(ctx, "lua:local:flush:baseline").Result(); err != nil || got != "v" {
		t.Fatalf("replica seed = %q, %v; want v (local-only FLUSHDB must not clear replica)", got, err)
	}
	if clientHasKey(t, e, true, "lua:local:flush:local") {
		t.Fatal("replica unexpectedly has local-only key after FLUSHDB")
	}
	if got := e.replicaRepl.GetReconnectCount(); got != baselineReconnects {
		t.Fatalf("replica reconnect count = %d, want %d (REPLLOG continuity broken)",
			got, baselineReconnects)
	}
}
