package server

import (
	"strconv"
	"strings"
	"testing"

	"github.com/lbp0200/BoltDB/internal/proto"
)

// vecExec 执行 V* 命令并断言非错误。
func vecExec(t *testing.T, h *Handler, state *connState, args ...string) proto.RESP {
	t.Helper()
	resp := aclTestExec(t, h, state, args...)
	if err, ok := resp.(*proto.Error); ok {
		t.Fatalf("%v unexpected error: %s", args, string(*err))
	}
	return resp
}

func vecInt(t *testing.T, resp proto.RESP, want int64) {
	t.Helper()
	n, ok := resp.(*proto.Integer)
	if !ok || int64(*n) != want {
		t.Fatalf("want integer %d, got %#v", want, resp)
	}
}

func vecArray(t *testing.T, resp proto.RESP) []proto.RESP {
	t.Helper()
	arr, ok := resp.(*proto.NestedArray)
	if !ok {
		t.Fatalf("want NestedArray, got %#v", resp)
	}
	return arr.Elems
}

func vecBulk(resp proto.RESP) string {
	switch v := resp.(type) {
	case *proto.BulkString:
		return string(*v)
	case *proto.SimpleString:
		return string(*v)
	case *proto.Integer:
		return strconv.FormatInt(int64(*v), 10)
	}
	return ""
}

// TestVectorBasicCommands 覆盖 VADD/VDIM/VCARD/VISMEMBER/TYPE。
func TestVectorBasicCommands(t *testing.T) {
	t.Parallel()
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	vecInt(t, vecExec(t, h, state, "VADD", "mykey", "VALUES", "3", "0.1", "0.2", "0.3", "elem1"), 1)
	vecInt(t, vecExec(t, h, state, "VADD", "mykey", "VALUES", "3", "0.1", "0.2", "0.3", "elem2"), 1)
	vecInt(t, vecExec(t, h, state, "VADD", "mykey", "VALUES", "3", "0.9", "0.8", "0.7", "elem3"), 1)
	// 更新已存在元素返回 0。
	vecInt(t, vecExec(t, h, state, "VADD", "mykey", "VALUES", "3", "0.1", "0.2", "0.3", "elem1"), 0)

	vecInt(t, vecExec(t, h, state, "VDIM", "mykey"), 3)
	vecInt(t, vecExec(t, h, state, "VCARD", "mykey"), 3)
	vecInt(t, vecExec(t, h, state, "VISMEMBER", "mykey", "elem1"), 1)
	vecInt(t, vecExec(t, h, state, "VISMEMBER", "mykey", "noexist"), 0)
	// VCARD 不存在 key = 0；VDIM 不存在 key 报错。
	vecInt(t, vecExec(t, h, state, "VCARD", "nokey"), 0)
	aclTestErrContains(t, aclTestExec(t, h, state, "VDIM", "nokey"), "key does not exist")

	if resp := aclTestExec(t, h, state, "TYPE", "mykey"); vecBulk(resp) != "vectorset" {
		t.Fatalf("TYPE = %q, want vectorset", vecBulk(resp))
	}
}

// TestVectorEmbAndQuantization 覆盖 VEMB 量化值与 RAW。
func TestVectorEmbAndQuantization(t *testing.T) {
	t.Parallel()
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	vecExec(t, h, state, "VADD", "k", "VALUES", "3", "0.1", "0.2", "0.3", "e1")
	elems := vecArray(t, vecExec(t, h, state, "VEMB", "k", "e1"))
	if len(elems) != 3 {
		t.Fatalf("VEMB len = %d, want 3", len(elems))
	}
	// Q8 量化值（与 Redis 浮点精度级接近，不逐位断言）。
	first := vecBulk(elems[0])
	if !strings.HasPrefix(first, "0.099") && !strings.HasPrefix(first, "0.1") {
		t.Fatalf("VEMB[0] = %q, want ~0.0992", first)
	}
	// VEMB RAW 返回量化字节（非空）。
	raw := vecExec(t, h, state, "VEMB", "k", "e1", "RAW")
	if b, ok := raw.(*proto.BulkString); !ok || len(*b) == 0 {
		t.Fatalf("VEMB RAW = %#v, want non-empty bytes", raw)
	}
	// VEMB 不存在元素报错。
	aclTestErrContains(t, aclTestExec(t, h, state, "VEMB", "k", "noexist"), "key does not exist")
}

// TestVectorSim 覆盖 VSIM 检索：WITHSCORES/COUNT/EPSILON/ELE。
func TestVectorSim(t *testing.T) {
	t.Parallel()
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	vecExec(t, h, state, "VADD", "mykey", "VALUES", "3", "0.1", "0.2", "0.3", "elem1")
	vecExec(t, h, state, "VADD", "mykey", "VALUES", "3", "0.1", "0.2", "0.3", "elem2")
	vecExec(t, h, state, "VADD", "mykey", "VALUES", "3", "0.9", "0.8", "0.7", "elem3")

	// WITHSCORES：最相似的在前，相同向量 score=1。
	elems := vecArray(t, vecExec(t, h, state, "VSIM", "mykey", "VALUES", "3", "0.1", "0.2", "0.3", "WITHSCORES"))
	if len(elems) != 6 { // 3 元素 × (name, score)
		t.Fatalf("VSIM WITHSCORES len = %d, want 6", len(elems))
	}
	// 前两名（elem1/elem2 同向量）score=1。
	if vecBulk(elems[1]) != "1" {
		t.Fatalf("top score = %q, want 1", vecBulk(elems[1]))
	}
	// 最后（elem3）score < 1。
	if vecBulk(elems[5]) == "1" {
		t.Fatalf("elem3 score should be < 1, got 1")
	}

	// COUNT 1：只返回最相似一个（name, score 无 WITHSCORES 时只 name）。
	elems = vecArray(t, vecExec(t, h, state, "VSIM", "mykey", "VALUES", "3", "0.1", "0.2", "0.3", "COUNT", "1"))
	if len(elems) != 1 {
		t.Fatalf("VSIM COUNT 1 len = %d, want 1", len(elems))
	}

	// EPSILON 阈值：只保留高分。
	elems = vecArray(t, vecExec(t, h, state, "VSIM", "mykey", "VALUES", "3", "0.1", "0.2", "0.3", "WITHSCORES", "EPSILON", "0.99"))
	// elem3 被过滤，剩 elem1/elem2。
	if len(elems) != 4 {
		t.Fatalf("VSIM EPSILON len = %d, want 4 (elem3 filtered)", len(elems))
	}

	// ELE：用元素名查询，与自己 score=1。
	elems = vecArray(t, vecExec(t, h, state, "VSIM", "mykey", "ELE", "elem1", "WITHSCORES"))
	if vecBulk(elems[1]) != "1" {
		t.Fatalf("VSIM ELE self score = %q, want 1", vecBulk(elems[1]))
	}
}

// TestVectorAttrAndFilter 覆盖 VSETATTR/VGETATTR/VSIM FILTER。
func TestVectorAttrAndFilter(t *testing.T) {
	t.Parallel()
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	vecExec(t, h, state, "VADD", "mykey", "VALUES", "3", "0.1", "0.2", "0.3", "elem1")
	vecExec(t, h, state, "VADD", "mykey", "VALUES", "3", "0.1", "0.2", "0.3", "elem2")
	vecInt(t, vecExec(t, h, state, "VSETATTR", "mykey", "elem1", `{"tag":"a","score":5}`), 1)

	if resp := vecExec(t, h, state, "VGETATTR", "mykey", "elem1"); vecBulk(resp) != `{"tag":"a","score":5}` {
		t.Fatalf("VGETATTR = %q", vecBulk(resp))
	}
	// 无属性元素返回 nil。
	_ = vecExec(t, h, state, "VGETATTR", "mykey", "elem2")

	// FILTER 命中。
	elems := vecArray(t, vecExec(t, h, state, "VSIM", "mykey", "VALUES", "3", "0.1", "0.2", "0.3", "FILTER", `.tag == "a"`))
	if len(elems) != 1 || vecBulk(elems[0]) != "elem1" {
		t.Fatalf("VSIM FILTER tag==a = %#v, want [elem1]", elems)
	}
	// FILTER 不命中。
	elems = vecArray(t, vecExec(t, h, state, "VSIM", "mykey", "VALUES", "3", "0.1", "0.2", "0.3", "FILTER", `.tag == "b"`))
	if len(elems) != 0 {
		t.Fatalf("VSIM FILTER tag==b should be empty, got %#v", elems)
	}
}

// TestVectorInfoRemRand 覆盖 VINFO/VREM/VRANDMEMBER/VLINKS。
func TestVectorInfoRemRand(t *testing.T) {
	t.Parallel()
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	vecExec(t, h, state, "VADD", "mykey", "VALUES", "2", "0.5", "0.6", "e1")
	vecExec(t, h, state, "VADD", "mykey", "VALUES", "2", "0.7", "0.8", "e2")
	vecExec(t, h, state, "VSETATTR", "mykey", "e1", `{"x":1}`)

	info := vecArray(t, vecExec(t, h, state, "VINFO", "mykey"))
	infoMap := map[string]string{}
	for i := 0; i+1 < len(info); i += 2 {
		infoMap[vecBulk(info[i])] = vecBulk(info[i+1])
	}
	if infoMap["vector-dim"] != "2" || infoMap["size"] != "2" || infoMap["quant-type"] != "int8" {
		t.Fatalf("VINFO = %#v", infoMap)
	}
	if infoMap["attributes-count"] != "1" {
		t.Fatalf("VINFO attributes-count = %q, want 1", infoMap["attributes-count"])
	}

	// VLINKS 原型占位：返回空数组。
	links := vecArray(t, vecExec(t, h, state, "VLINKS", "mykey", "e1"))
	if len(links) != 0 {
		t.Fatalf("VLINKS should be empty (prototype), got %#v", links)
	}

	// VRANDMEMBER。
	rand1 := vecArray(t, vecExec(t, h, state, "VRANDMEMBER", "mykey"))
	if len(rand1) != 1 {
		t.Fatalf("VRANDMEMBER len = %d, want 1", len(rand1))
	}

	// VREM。
	vecInt(t, vecExec(t, h, state, "VREM", "mykey", "e2"), 1)
	vecInt(t, vecExec(t, h, state, "VCARD", "mykey"), 1)
	// 删空后集合删除。
	vecInt(t, vecExec(t, h, state, "VREM", "mykey", "e1"), 1)
	vecInt(t, vecExec(t, h, state, "VCARD", "mykey"), 0)
	if resp := aclTestExec(t, h, state, "TYPE", "mykey"); vecBulk(resp) != "none" {
		t.Fatalf("TYPE after empty = %q, want none", vecBulk(resp))
	}
}

// TestVectorDumpRestore 覆盖 DUMP/RESTORE 自回环。
func TestVectorDumpRestore(t *testing.T) {
	t.Parallel()
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	vecExec(t, h, state, "VADD", "src", "VALUES", "3", "0.1", "0.2", "0.3", "e1")
	vecExec(t, h, state, "VADD", "src", "VALUES", "3", "0.4", "0.5", "0.6", "e2")
	vecExec(t, h, state, "VSETATTR", "src", "e1", `{"tag":"a"}`)

	dump := vecExec(t, h, state, "DUMP", "src")
	dumpBytes, ok := dump.(*proto.BulkString)
	if !ok {
		t.Fatalf("DUMP type: %#v", dump)
	}
	vecExec(t, h, state, "RESTORE", "dst", "0", string(*dumpBytes))

	// 还原后元素、维度、属性一致。
	vecInt(t, vecExec(t, h, state, "VCARD", "dst"), 2)
	vecInt(t, vecExec(t, h, state, "VDIM", "dst"), 3)
	if resp := vecExec(t, h, state, "VGETATTR", "dst", "e1"); vecBulk(resp) != `{"tag":"a"}` {
		t.Fatalf("restored attr = %q", vecBulk(resp))
	}
	// VSIM 结果一致。
	src := vecArray(t, vecExec(t, h, state, "VSIM", "src", "VALUES", "3", "0.1", "0.2", "0.3", "WITHSCORES"))
	dst := vecArray(t, vecExec(t, h, state, "VSIM", "dst", "VALUES", "3", "0.1", "0.2", "0.3", "WITHSCORES"))
	if len(src) != len(dst) {
		t.Fatalf("restored VSIM len mismatch: src=%d dst=%d", len(src), len(dst))
	}
}
