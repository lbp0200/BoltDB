package server

import (
	"strings"
	"testing"

	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/zeebo/assert"
)

// getKeysAndFlags 调用 COMMAND GETKEYSANDFLAGS 并解析为 [[key, [flags...]], ...]。
func getKeysAndFlags(t *testing.T, fullCmd ...string) [][2][]string {
	t.Helper()
	args := [][]byte{[]byte("GETKEYSANDFLAGS")}
	for _, c := range fullCmd {
		args = append(args, []byte(c))
	}
	resp := handleCommand(nil, args)
	outer, ok := resp.(*proto.NestedArray)
	if !ok {
		t.Fatalf("GETKEYSANDFLAGS %v: got %T (%v), want NestedArray", fullCmd, resp, resp)
	}
	out := make([][2][]string, 0, len(outer.Elems))
	for _, e := range outer.Elems {
		pair, ok := e.(*proto.NestedArray)
		assert.True(t, ok)
		assert.Equal(t, 2, len(pair.Elems))
		key, ok := pair.Elems[0].(*proto.BulkString)
		assert.True(t, ok)
		flagsArr, ok := pair.Elems[1].(*proto.NestedArray)
		assert.True(t, ok)
		flags := make([]string, 0, len(flagsArr.Elems))
		for _, f := range flagsArr.Elems {
			ss, ok := f.(*proto.SimpleString)
			assert.True(t, ok)
			flags = append(flags, string(*ss))
		}
		out = append(out, [2][]string{{string(*key)}, flags})
	}
	return out
}

func TestCommandGetKeysAndFlags(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		cmd  []string
		want [][2][]string // [key, flags]
	}{
		{"set", []string{"SET", "k", "v"}, [][2][]string{{{"k"}, {"OW", "update"}}}},
		{"set_get", []string{"SET", "k", "v", "GET"}, [][2][]string{{{"k"}, {"RW", "access", "update"}}}},
		{"get", []string{"GET", "k"}, [][2][]string{{{"k"}, {"RO", "access"}}}},
		{"strlen_no_behavior", []string{"STRLEN", "k"}, [][2][]string{{{"k"}, {"RO"}}}},
		{"del_rm", []string{"DEL", "k1", "k2"}, [][2][]string{
			{{"k1"}, {"RM", "delete"}}, {{"k2"}, {"RM", "delete"}}}},
		{"exists_no_behavior", []string{"EXISTS", "k"}, [][2][]string{{{"k"}, {"RO"}}}},
		{"sinterstore", []string{"SINTERSTORE", "d", "a", "b"}, [][2][]string{
			{{"d"}, {"OW", "update"}}, {{"a"}, {"RO", "access"}}, {{"b"}, {"RO", "access"}}}},
		{"lmove", []string{"LMOVE", "s", "d", "LEFT", "RIGHT"}, [][2][]string{
			{{"s"}, {"RW", "access", "delete"}}, {{"d"}, {"RW", "insert"}}}},
		{"renamenx", []string{"RENAMENX", "s", "d"}, [][2][]string{
			{{"s"}, {"RW", "access", "delete"}}, {{"d"}, {"OW", "insert"}}}},
		{"copy", []string{"COPY", "s", "d"}, [][2][]string{
			{{"s"}, {"RO", "access"}}, {{"d"}, {"OW", "update"}}}},
		{"pfmerge", []string{"PFMERGE", "d", "s"}, [][2][]string{
			{{"d"}, {"RW", "access", "insert"}}, {{"s"}, {"RO", "access"}}}},
		{"bitop", []string{"BITOP", "AND", "d", "a", "b"}, [][2][]string{
			{{"d"}, {"OW", "update"}}, {{"a"}, {"RO", "access"}}, {{"b"}, {"RO", "access"}}}},
		{"bitfield_get", []string{"BITFIELD", "k", "GET", "u8", "0"}, [][2][]string{{{"k"}, {"RO", "access"}}}},
		{"bitfield_set", []string{"BITFIELD", "k", "SET", "u8", "0", "1"}, [][2][]string{
			{{"k"}, {"RW", "access", "update"}}}},
		{"sort_store", []string{"SORT", "k", "STORE", "d"}, [][2][]string{
			{{"k"}, {"RO", "access"}}, {{"d"}, {"OW", "update"}}}},
		{"georadius_store", []string{"GEORADIUS", "g", "1", "1", "1", "km", "STORE", "d"}, [][2][]string{
			{{"g"}, {"RO", "access"}}, {{"d"}, {"OW", "update"}}}},
		{"xread", []string{"XREAD", "STREAMS", "s", "0"}, [][2][]string{{{"s"}, {"RO", "access"}}}},
		{"xreadgroup", []string{"XREADGROUP", "GROUP", "g", "c", "STREAMS", "s", ">"}, [][2][]string{
			{{"s"}, {"RO", "access"}}}},
		{"pfcount_rw_access", []string{"PFCOUNT", "k"}, [][2][]string{{{"k"}, {"RW", "access"}}}},
		{"hlen_no_behavior", []string{"HLEN", "h"}, [][2][]string{{{"h"}, {"RO"}}}},
		{"scard_no_behavior", []string{"SCARD", "s"}, [][2][]string{{{"s"}, {"RO"}}}},
		{"zcard_no_behavior", []string{"ZCARD", "z"}, [][2][]string{{{"z"}, {"RO"}}}},
		{"zadd_update", []string{"ZADD", "z", "1", "a"}, [][2][]string{{{"z"}, {"RW", "update"}}}},
		{"zincrby_access_update", []string{"ZINCRBY", "z", "1", "a"}, [][2][]string{
			{{"z"}, {"RW", "access", "update"}}}},
		{"xautoclaim_delete", []string{"XAUTOCLAIM", "s", "g", "c", "0", "1"}, [][2][]string{
			{{"s"}, {"RW", "delete"}}}},
		{"xgroup_createconsumer", []string{"XGROUP", "CREATECONSUMER", "s", "g", "c"}, [][2][]string{
			{{"s"}, {"RW", "insert"}}}},
		{"sismember_no_behavior", []string{"SISMEMBER", "s", "a"}, [][2][]string{{{"s"}, {"RO"}}}},
		{"smismember_access", []string{"SMISMEMBER", "s", "a"}, [][2][]string{{{"s"}, {"RO", "access"}}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := getKeysAndFlags(t, tc.cmd...)
			assert.Equal(t, len(tc.want), len(got))
			for i := range tc.want {
				assert.Equal(t, tc.want[i][0][0], got[i][0][0])
				assert.DeepEqual(t, tc.want[i][1], got[i][1])
			}
		})
	}
}

func TestCommandGetKeysAndFlagsErrors(t *testing.T) {
	t.Parallel()
	// 无 key 的命令返回错误（与 GETKEYS 一致）。
	resp := handleCommand(nil, [][]byte{[]byte("GETKEYSANDFLAGS"), []byte("PING")})
	err, ok := resp.(*proto.Error)
	assert.True(t, ok)
	assert.True(t, strings.Contains(string(*err), "no key arguments"))

	// 非法命令返回错误。
	resp = handleCommand(nil, [][]byte{[]byte("GETKEYSANDFLAGS"), []byte("NOSUCHCMD"), []byte("k")})
	err, ok = resp.(*proto.Error)
	assert.True(t, ok)
	assert.True(t, strings.Contains(string(*err), "Invalid command"))
}
