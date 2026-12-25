package server

import (
	"testing"

	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/zeebo/assert"
)

// TestTSInfoRESP2NullFields 验证 TS.INFO 的空 duplicatePolicy/sourceKey 在 RESP2
// 返回 nil bulk（RESP3 仍为 Null）——真实 redis-py RESP2 客户端遇到 `_` 会报协议错误。
func TestTSInfoRESP2NullFields(t *testing.T) {
	t.Parallel()
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	assert.Equal(t, int64(1000), int64(*adminExec(t, h, state, "TS.ADD", "ts:r2", "1000", "1").(*proto.Integer)))

	for _, tc := range []struct {
		name string
		resp int
	}{{"RESP2", 2}, {"RESP3", 3}} {
		t.Run(tc.name, func(t *testing.T) {
			s := &connState{respVersion: tc.resp}
			resp := adminExec(t, h, s, "TS.INFO", "ts:r2")
			var elems []proto.RESP
			if tc.resp == 3 {
				m, ok := resp.(*proto.Map)
				assert.True(t, ok)
				elems = m.Elems
			} else {
				arr, ok := resp.(*proto.NestedArray)
				assert.True(t, ok)
				elems = arr.Elems
			}
			seen := map[string]bool{}
			for i := 0; i+1 < len(elems); i += 2 {
				nameBS, ok := elems[i].(*proto.SimpleString)
				if !ok {
					continue
				}
				name := string(*nameBS)
				switch name {
				case "duplicatePolicy", "sourceKey":
					seen[name] = true
					if tc.resp == 3 {
						_, isNull := elems[i+1].(*proto.Null)
						assert.True(t, isNull)
					} else {
						bs, ok := elems[i+1].(*proto.BulkString)
						assert.True(t, ok)
						assert.True(t, bs == nil || len(*bs) == 0)
					}
				}
			}
			assert.True(t, seen["duplicatePolicy"] && seen["sourceKey"])
		})
	}
}
