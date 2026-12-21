package server

import (
	"testing"

	"github.com/lbp0200/BoltDB/internal/proto"
)

func respAuditExec(t *testing.T, handler *Handler, state *connState, cmd string, args ...string) proto.RESP {
	t.Helper()
	raw := make([][]byte, len(args))
	for i, arg := range args {
		raw[i] = []byte(arg)
	}
	return handler.executeCommand(state, cmd, raw, "127.0.0.1:12345")
}

func respAuditPairValue(t *testing.T, elems []proto.RESP, key string) proto.RESP {
	t.Helper()
	for i := 0; i+1 < len(elems); i += 2 {
		name, ok := elems[i].(*proto.BulkString)
		if ok && string(*name) == key {
			return elems[i+1]
		}
	}
	t.Fatalf("field %q not found", key)
	return nil
}

func respAuditInt(t *testing.T, resp proto.RESP) int64 {
	t.Helper()
	switch value := resp.(type) {
	case proto.Integer:
		return int64(value)
	case *proto.Integer:
		return int64(*value)
	default:
		t.Fatalf("response has type %T, want Integer", resp)
		return 0
	}
}

func respAuditStrings(t *testing.T, elems []proto.RESP) []string {
	t.Helper()
	out := make([]string, len(elems))
	for i, elem := range elems {
		value, ok := elem.(*proto.BulkString)
		if !ok {
			t.Fatalf("element %d has type %T, want BulkString", i, elem)
		}
		out[i] = string(*value)
	}
	return out
}

func TestRESPShape_AuditRESP3MapsAndPairs(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()
	state.respVersion = 3

	respAuditExec(t, handler, state, "SET", "lcs-a", "abc")
	respAuditExec(t, handler, state, "SET", "lcs-b", "axc")
	lcs, ok := respAuditExec(t, handler, state, "LCS", "lcs-a", "lcs-b", "IDX").(*proto.Map)
	if !ok {
		t.Fatal("LCS IDX RESP3 must be a Map")
	}
	if len(lcs.Elems) != 4 {
		t.Fatalf("LCS IDX has %d elements, want 4", len(lcs.Elems))
	}

	respAuditExec(t, handler, state, "HSET", "hash", "f", "v", "n", "1")
	random, ok := respAuditExec(t, handler, state, "HRANDFIELD", "hash", "2", "WITHVALUES").(*proto.NestedArray)
	if !ok {
		t.Fatal("HRANDFIELD WITHVALUES RESP3 must be an array of pairs")
	}
	if len(random.Elems) != 2 {
		t.Fatalf("HRANDFIELD returned %d pairs, want 2", len(random.Elems))
	}
	for i, elem := range random.Elems {
		pair, ok := elem.(*proto.NestedArray)
		if !ok || len(pair.Elems) != 2 {
			t.Fatalf("HRANDFIELD element %d has shape %T, want two-element array", i, elem)
		}
	}

	user, ok := respAuditExec(t, handler, state, "ACL", "GETUSER", "default").(*proto.Map)
	if !ok {
		t.Fatal("ACL GETUSER RESP3 must be a Map")
	}
	flags, ok := respAuditPairValue(t, user.Elems, "flags").(*proto.Set)
	if !ok {
		t.Fatal("ACL GETUSER flags RESP3 must be a Set")
	}
	if len(flags.Elems) != 3 {
		t.Fatalf("ACL flags has %d elements, want 3", len(flags.Elems))
	}
	if _, ok := respAuditExec(t, handler, state, "ACL", "GETUSER", "unknown").(*proto.Null); !ok {
		t.Fatal("ACL GETUSER unknown user RESP3 must be Null")
	}
}

func TestRESPShape_AuditRESP2NullAndEmptyForms(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	respAuditExec(t, handler, state, "RPUSH", "list", "x")
	for _, cmd := range []string{"LPOP", "RPOP"} {
		resp, ok := respAuditExec(t, handler, state, cmd, "list", "0").(*proto.Array)
		if !ok || len(resp.Args) != 0 {
			t.Fatalf("%s existing key COUNT 0 = %T, want empty array", cmd, resp)
		}
	}
	if _, ok := respAuditExec(t, handler, state, "LPOP", "missing", "0").(proto.NilArray); !ok {
		t.Fatal("LPOP missing key COUNT 0 must be nil array")
	}

	respAuditExec(t, handler, state, "GEOADD", "geo", "1", "2", "member")
	positions := respAuditExec(t, handler, state, "GEOPOS", "geo", "missing").(*proto.NestedArray)
	if _, ok := positions.Elems[0].(proto.NilArray); !ok {
		t.Fatalf("GEOPOS missing member has type %T, want nil array", positions.Elems[0])
	}

	respAuditExec(t, handler, state, "XADD", "stream", "1-1", "f", "v")
	for _, cmd := range []string{"XRANGE", "XREVRANGE"} {
		args := []string{"stream", "-", "+", "COUNT", "0"}
		if cmd == "XREVRANGE" {
			args = []string{"stream", "+", "-", "COUNT", "0"}
		}
		if _, ok := respAuditExec(t, handler, state, cmd, args...).(proto.NilArray); !ok {
			t.Fatalf("%s existing stream COUNT 0 must be nil array", cmd)
		}
	}
	missingRange, ok := respAuditExec(t, handler, state, "XRANGE", "missing", "-", "+", "COUNT", "0").(*proto.Array)
	if !ok || len(missingRange.Args) != 0 {
		t.Fatal("XRANGE missing stream COUNT 0 must be an empty array")
	}

	respAuditExec(t, handler, state, "XGROUP", "CREATE", "stream", "group", "0")
	pending := respAuditExec(t, handler, state, "XPENDING", "stream", "group").(*proto.NestedArray)
	if _, ok := pending.Elems[3].(proto.NilArray); !ok {
		t.Fatalf("XPENDING empty consumers has type %T, want nil array", pending.Elems[3])
	}

	unknownCommand := respAuditExec(t, handler, state, "COMMAND", "INFO", "no-such-command").(*proto.NestedArray)
	shapeIsNilBulk(t, unknownCommand.Elems[0])
	shapeIsNilBulk(t, respAuditExec(t, handler, state, "ACL", "GETUSER", "unknown"))
}

func TestRESPShape_AuditRESP3ScalarAndMetadata(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()
	state.respVersion = 3

	respAuditExec(t, handler, state, "ZADD", "zset", "1", "a")
	incremented, ok := respAuditExec(t, handler, state, "ZADD", "zset", "INCR", "1", "a").(*proto.Double)
	if !ok || incremented.Value != 2 {
		t.Fatalf("ZADD INCR RESP3 = %T %v, want Double(2)", incremented, incremented)
	}
	if _, ok := respAuditExec(t, handler, state, "ZADD", "zset", "XX", "INCR", "1", "missing").(*proto.Null); !ok {
		t.Fatal("ZADD XX INCR missing member RESP3 must be Null")
	}

	info := respAuditExec(t, handler, state, "COMMAND", "INFO", "GET").(*proto.NestedArray)
	command := info.Elems[0].(*proto.NestedArray)
	flags, ok := command.Elems[2].(*proto.Set)
	if !ok {
		t.Fatal("COMMAND INFO flags RESP3 must be a Set")
	}
	if len(flags.Elems) == 0 {
		t.Fatal("COMMAND INFO GET flags must not be empty")
	}
	if _, ok := flags.Elems[0].(*proto.SimpleString); !ok {
		t.Fatalf("COMMAND INFO flag has type %T, want SimpleString", flags.Elems[0])
	}
	unknown := respAuditExec(t, handler, state, "COMMAND", "INFO", "no-such-command").(*proto.NestedArray)
	if _, ok := unknown.Elems[0].(*proto.Null); !ok {
		t.Fatal("COMMAND INFO unknown command RESP3 must be Null")
	}

	if _, ok := respAuditExec(t, handler, state, "LOLWUT").(*proto.VerbatimString); !ok {
		t.Fatal("LOLWUT RESP3 must be a verbatim string")
	}
}

func TestRESPShape_AuditMemoryStatsTypes(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()

	stats := respAuditExec(t, handler, state, "MEMORY", "STATS").(*proto.NestedArray)
	if len(stats.Elems) != 68 {
		t.Fatalf("MEMORY STATS RESP2 has %d elements, want 68", len(stats.Elems))
	}
	if _, ok := respAuditPairValue(t, stats.Elems, "peak.allocated").(*proto.Integer); !ok {
		t.Fatal("MEMORY STATS integer fields must use Integer in RESP2")
	}
	if _, ok := respAuditPairValue(t, stats.Elems, "dataset.percentage").(*proto.BulkString); !ok {
		t.Fatal("MEMORY STATS floating fields must use BulkString in RESP2")
	}
	if _, ok := respAuditPairValue(t, stats.Elems, "db.0").(*proto.NestedArray); !ok {
		t.Fatal("MEMORY STATS db.0 must be a nested array in RESP2")
	}

	state.respVersion = 3
	stats3 := respAuditExec(t, handler, state, "MEMORY", "STATS").(*proto.Map)
	if len(stats3.Elems) != 68 {
		t.Fatalf("MEMORY STATS RESP3 has %d elements, want 68", len(stats3.Elems))
	}
	if _, ok := respAuditPairValue(t, stats3.Elems, "dataset.percentage").(*proto.Double); !ok {
		t.Fatal("MEMORY STATS floating fields must use Double in RESP3")
	}
	if _, ok := respAuditPairValue(t, stats3.Elems, "db.0").(*proto.Map); !ok {
		t.Fatal("MEMORY STATS db.0 must be a Map in RESP3")
	}
}

func TestRESPShape_AuditClientTrackingInfo(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()
	state.respVersion = 3

	info := respAuditExec(t, handler, state, "CLIENT", "TRACKINGINFO").(*proto.Map)
	flags := respAuditPairValue(t, info.Elems, "flags").(*proto.Set)
	got := respAuditStrings(t, flags.Elems)
	if len(got) != 1 || got[0] != "off" {
		t.Fatalf("default tracking flags = %v, want [off]", got)
	}
	redirect := respAuditPairValue(t, info.Elems, "redirect").(*proto.Integer)
	if int64(*redirect) != -1 {
		t.Fatalf("default tracking redirect = %d, want -1", int64(*redirect))
	}

	respAuditExec(t, handler, state, "CLIENT", "TRACKING", "ON", "OPTIN")
	respAuditExec(t, handler, state, "CLIENT", "CACHING", "YES")
	info = respAuditExec(t, handler, state, "CLIENT", "TRACKINGINFO").(*proto.Map)
	flags = respAuditPairValue(t, info.Elems, "flags").(*proto.Set)
	got = respAuditStrings(t, flags.Elems)
	want := []string{"on", "optin", "caching-yes"}
	if len(got) != len(want) {
		t.Fatalf("OPTIN tracking flags = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("OPTIN tracking flags = %v, want %v", got, want)
		}
	}

	respAuditExec(t, handler, state, "CLIENT", "TRACKING", "OFF")
	respAuditExec(t, handler, state, "CLIENT", "TRACKING", "ON", "BCAST", "PREFIX", "foo", "PREFIX", "bar", "NOLOOP")
	info = respAuditExec(t, handler, state, "CLIENT", "TRACKINGINFO").(*proto.Map)
	prefixes := respAuditPairValue(t, info.Elems, "prefixes").(*proto.NestedArray)
	got = respAuditStrings(t, prefixes.Elems)
	if len(got) != 2 || got[0] != "bar" || got[1] != "foo" {
		t.Fatalf("BCAST prefixes = %v, want [bar foo]", got)
	}

	respAuditExec(t, handler, state, "CLIENT", "TRACKING", "OFF")
	resp := respAuditExec(t, handler, state, "CLIENT", "TRACKING", "ON", "REDIRECT", "999999")
	if _, ok := resp.(*proto.Error); !ok {
		t.Fatalf("invalid redirect = %T, want Error", resp)
	}
	info = respAuditExec(t, handler, state, "CLIENT", "TRACKINGINFO").(*proto.Map)
	flags = respAuditPairValue(t, info.Elems, "flags").(*proto.Set)
	got = respAuditStrings(t, flags.Elems)
	if len(got) != 1 || got[0] != "off" {
		t.Fatalf("failed TRACKING must leave state off, got %v", got)
	}
}

func TestRESPShape_AuditXInfoConsumersAfterClaims(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()
	state.respVersion = 3

	respAuditExec(t, handler, state, "XADD", "stream", "1-1", "f", "v1")
	respAuditExec(t, handler, state, "XADD", "stream", "2-1", "f", "v2")
	respAuditExec(t, handler, state, "XGROUP", "CREATE", "stream", "group", "0")
	respAuditExec(t, handler, state, "XREADGROUP", "GROUP", "group", "c1", "STREAMS", "stream", ">")
	respAuditExec(t, handler, state, "XCLAIM", "stream", "group", "c2", "0", "1-1")
	respAuditExec(t, handler, state, "XAUTOCLAIM", "stream", "group", "c3", "0", "0", "JUSTID")

	consumers := respAuditExec(t, handler, state, "XINFO", "CONSUMERS", "stream", "group").(*proto.NestedArray)
	if len(consumers.Elems) != 3 {
		t.Fatalf("XINFO CONSUMERS returned %d consumers, want 3", len(consumers.Elems))
	}
	for i, want := range []string{"c1", "c2", "c3"} {
		consumer, ok := consumers.Elems[i].(*proto.Map)
		if !ok {
			t.Fatalf("consumer %d has type %T, want Map", i, consumers.Elems[i])
		}
		name := respAuditPairValue(t, consumer.Elems, "name").(*proto.BulkString)
		if string(*name) != want {
			t.Fatalf("consumer %d name = %q, want %q", i, string(*name), want)
		}
	}
}

func TestRESPShape_AuditXClaimCreatesIdleConsumer(t *testing.T) {
	t.Parallel()
	handler, state := setupTestHandler(t)
	defer handler.Db.Close()
	state.respVersion = 3

	respAuditExec(t, handler, state, "XADD", "stream", "1-1", "f", "v")
	respAuditExec(t, handler, state, "XGROUP", "CREATE", "stream", "group", "0")
	respAuditExec(t, handler, state, "XCLAIM", "stream", "group", "newc", "0", "9-9")
	respAuditExec(t, handler, state, "XAUTOCLAIM", "stream", "group", "emptyc", "0", "0")
	consumers := respAuditExec(t, handler, state, "XINFO", "CONSUMERS", "stream", "group").(*proto.NestedArray)
	if len(consumers.Elems) != 2 {
		t.Fatalf("empty claims created %d consumers, want 2", len(consumers.Elems))
	}
	for i, want := range []string{"emptyc", "newc"} {
		consumer := consumers.Elems[i].(*proto.Map)
		name := respAuditPairValue(t, consumer.Elems, "name").(*proto.BulkString)
		if string(*name) != want {
			t.Fatalf("consumer %d name = %q, want %q", i, string(*name), want)
		}
		inactive := respAuditInt(t, respAuditPairValue(t, consumer.Elems, "inactive"))
		if inactive != -1 {
			t.Fatalf("consumer %q inactive = %d, want -1", want, inactive)
		}
	}
}
