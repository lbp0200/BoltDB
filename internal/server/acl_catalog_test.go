package server

import (
	"testing"
)

type wantKey struct {
	key   string
	read  bool
	write bool
	any   bool
}

func TestACLCatalogKeyExtraction(t *testing.T) {
	t.Parallel()
	cat := getACLCatalog()
	cases := []struct {
		name string
		leaf string
		args [][]byte
		want []wantKey
	}{
		{"get", "get", bargs("k"), []wantKey{{key: "k", read: true}}},
		{"set-write-only", "set", bargs("k", "v"), []wantKey{{key: "k", write: true}}},
		{"set-get-option", "set", bargs("k", "v", "GET"), []wantKey{{key: "k", read: true, write: true}}},
		{"del", "del", bargs("a", "b"), []wantKey{
			{key: "a", write: true}, {key: "b", write: true},
		}},
		{"exists-any", "exists", bargs("a"), []wantKey{{key: "a", any: true}}},
		{"mset", "mset", bargs("a", "1", "b", "2"), []wantKey{
			{key: "a", write: true}, {key: "b", write: true},
		}},
		{"zunionstore", "zunionstore", bargs("d", "2", "a", "b"), []wantKey{
			{key: "d", write: true}, {key: "a", read: true}, {key: "b", read: true},
		}},
		{"blmpop", "blmpop", bargs("0", "2", "a", "b", "LEFT"), []wantKey{
			{key: "a", read: true, write: true}, {key: "b", read: true, write: true},
		}},
		{"georadius-store", "georadius", bargs("k", "0", "0", "1", "km", "STORE", "dst"), []wantKey{
			{key: "k", read: true}, {key: "dst", write: true},
		}},
		{"xread", "xread", bargs("COUNT", "2", "STREAMS", "k1", "k2", "id1", "id2"), []wantKey{
			{key: "k1", read: true}, {key: "k2", read: true},
		}},
		{"sort-store", "sort", bargs("k", "STORE", "dst"), []wantKey{
			{key: "k", read: true}, {key: "dst", write: true},
		}},
		{"migrate-single", "migrate", bargs("h", "6337", "k", "0", "1000"), []wantKey{
			{key: "k", read: true, write: true},
		}},
		{"migrate-keys", "migrate", bargs("h", "6337", "", "0", "1000", "KEYS", "a", "b"), []wantKey{
			{key: "a", read: true, write: true}, {key: "b", read: true, write: true},
		}},
		{"json-mget", "json.mget", bargs("a", "b", "$.x"), []wantKey{
			{key: "a", read: true}, {key: "b", read: true},
		}},
		{"ts-madd", "ts.madd", bargs("k1", "1", "v1", "k2", "2", "v2"), []wantKey{
			{key: "k1", write: true}, {key: "k2", write: true},
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			reqs := cat.keyRequirements(tc.leaf, tc.args)
			if len(reqs) != len(tc.want) {
				t.Fatalf("reqs = %#v, want %#v", reqs, tc.want)
			}
			for i, req := range reqs {
				w := tc.want[i]
				if req.Key != w.key || req.NeedRead != w.read || req.NeedWrite != w.write || req.Any != w.any {
					t.Fatalf("req[%d] = %#v, want %#v", i, req, w)
				}
			}
		})
	}
}

func TestACLCatalogChannelExtraction(t *testing.T) {
	t.Parallel()
	cat := getACLCatalog()
	sub := cat.channelRequirements("subscribe", bargs("chan:1", "chan:2"))
	if len(sub) != 2 || sub[0].Name != "chan:1" || sub[0].Pattern {
		t.Fatalf("subscribe channels = %#v", sub)
	}
	psub := cat.channelRequirements("psubscribe", bargs("chan:*"))
	if len(psub) != 1 || !psub[0].Pattern || psub[0].Name != "chan:*" {
		t.Fatalf("psubscribe channels = %#v", psub)
	}
}

func TestACLCatalogCategoryCoverage(t *testing.T) {
	t.Parallel()
	cat := getACLCatalog()
	if !cat.CategoryExists("json") || !cat.CategoryExists("timeseries") {
		t.Fatal("json/timeseries categories missing")
	}
	foundJSON := false
	for _, leaf := range cat.CategoryCommands("json") {
		if leaf == "json.set" {
			foundJSON = true
		}
	}
	if !foundJSON {
		t.Fatal("ACL CAT json missing json.set")
	}
	if leaf, ok, unknown := cat.resolveACLLeaf("ACL", bargs("whoami")); !ok || unknown || leaf != "acl|whoami" {
		t.Fatalf("resolve ACL WHOAMI = %q ok=%v unknown=%v", leaf, ok, unknown)
	}
	if _, ok, unknown := cat.resolveACLLeaf("ACL", bargs("nosuch")); !ok || !unknown {
		t.Fatalf("resolve ACL NOSUCH ok=%v unknown=%v", ok, unknown)
	}
}

func bargs(args ...string) [][]byte {
	out := make([][]byte, len(args))
	for i, a := range args {
		out[i] = []byte(a)
	}
	return out
}
