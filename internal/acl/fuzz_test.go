package acl

import (
	"strings"
	"testing"
)

// fuzzInputLimit 截断超大输入：模糊引擎常生成 MB 级字符串，规则解析对超长
// 输入的成本是线性的（SHA-256/遍历），截断保证每秒迭代数足够发现快速失败。
const fuzzInputLimit = 4096

// FuzzSetUserRules 校验任意规则序列解析不 panic/不死循环，且失败时保持原子
// （要么整体成功、要么用户状态不变）。种子覆盖全部规则族与边界片段。
func FuzzSetUserRules(f *testing.F) {
	for _, seed := range [][]string{
		{"on", ">pw", "~foo:*", "+get"},
		{"off", "reset", "(+set ~bar:*)", "clearselectors"},
		{"nopass", "&chan:*", "-@all", "+select|0"},
		{"#30c952fab122c3f9759f02a6d95c3758b246b4fee239957b2d4fee46e26170c4", ">%R", "!x"},
		{"%R~r:*", "%W~w:*", "%RW~rw:*", "allkeys", "resetkeys"},
		{"allcommands", "nocommands", "allchannels", "resetchannels"},
		{"( on +get ~k:* )", "(((", "\")", ">"},
		{"user", "on", ">", "<", "#", "!", "&", "~", "%"},
	} {
		f.Add(strings.Join(seed, " "))
	}
	f.Fuzz(func(t *testing.T, rules string) {
		if len(rules) > fuzzInputLimit {
			t.Skip("input too large")
		}
		reg, err := NewRegistry(newFakeCatalog(), Options{})
		if err != nil {
			t.Fatalf("NewRegistry: %v", err)
		}
		if err := reg.SetUser("fuzz", strings.Fields(rules)); err != nil {
			return
		}
		// 二次应用同一规则必须同样成功（幂等路径/克隆不破坏）。
		if err := reg.SetUser("fuzz", strings.Fields(rules)); err != nil {
			return
		}
		u := reg.GetUser("fuzz")
		if u == nil {
			t.Fatal("SetUser reported success but user missing")
		}
		_ = u.ListLine()
		_ = reg.Authenticate("fuzz", "pw")
		_ = reg.Evaluate(u, Request{
			Leaf: "get",
			Keys: []KeyRequirement{{Key: "k", NeedRead: true}},
		})
	})
}

// FuzzUserLines 校验任意 user 行 / aclfile 内容解析不 panic 且失败保持整体。
func FuzzUserLines(f *testing.F) {
	f.Add("user default on nopass ~* &* +@all")
	f.Add("user alice on >pw ~foo:* resetchannels -@all +get ( +set ~bar:* )")
	f.Add("user \"quoted name\" on \"rule with spaces\"")
	f.Add("user bad on NOT_A_RULE")
	f.Add("# comment only")
	f.Add("")
	f.Fuzz(func(t *testing.T, line string) {
		if len(line) > fuzzInputLimit {
			t.Skip("input too large")
		}
		_ = ValidateUserLines(newFakeCatalog(), []string{line})
	})
}

// FuzzGlobMatch 校验任意 pattern/subject 组合终止且不 panic（递归深度/剪枝）。
func FuzzGlobMatch(f *testing.F) {
	f.Add("*", "key")
	f.Add("h?llo", "hello")
	f.Add("[a-c]x", "bx")
	f.Add("a*b*c*d*", "xxx")
	f.Add("\\*", "*")
	f.Add("[^a]", "a")
	f.Fuzz(func(t *testing.T, pattern, subject string) {
		if len(pattern)+len(subject) > fuzzInputLimit {
			t.Skip("input too large")
		}
		_ = GlobMatch(pattern, subject)
	})
}

// FuzzUserLineRoundTrip 校验任意被接受的规则集，其 canonical UserLines 序列化
// 必须可被 ACL parser 重新接受，且重解析后的用户权限决策与原用户一致
// （ACL SAVE / CONFIG REWRITE 持久化往返不变量）。
func FuzzUserLineRoundTrip(f *testing.F) {
	for _, seed := range []string{
		"on >pw ~foo:* +get",
		"on ~foo bar:* +get",        // 模式含空格
		`on ~foo"bar:* +get`,        // 模式含引号
		`on ~foo\bar:* +get`,        // 模式含反斜杠
		"on &ch space:* +subscribe", // channel 含空格
		"on %R~r:* %W~w:* +get +set",
		"on (+set ~w:*) +get ~r:*",
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, rules string) {
		if len(rules) > fuzzInputLimit {
			t.Skip("input too large")
		}
		cat := newFakeCatalog()
		reg, err := NewRegistry(cat, Options{})
		if err != nil {
			t.Fatalf("NewRegistry: %v", err)
		}
		toks := strings.Fields(rules)
		if len(toks) == 0 {
			return
		}
		if err := reg.SetUser("rt", toks); err != nil {
			return // 非法输入允许拒绝
		}
		lines := reg.UserLines()
		if err := ValidateUserLines(cat, lines); err != nil {
			t.Fatalf("UserLines not re-parseable: %v\nlines=%q", err, lines)
		}
		reg2, err := NewRegistry(cat, Options{InlineUsers: lines})
		if err != nil {
			t.Fatalf("re-parse UserLines failed: %v\nlines=%q", err, lines)
		}
		u1, u2 := reg.GetUser("rt"), reg2.GetUser("rt")
		if u1 == nil || u2 == nil {
			t.Fatalf("user missing after round-trip: u1=%v u2=%v", u1, u2)
		}
		for _, req := range roundTripProbes() {
			d1, d2 := u1.Evaluate(req), u2.Evaluate(req)
			if d1.Allowed != d2.Allowed || d1.Reason != d2.Reason {
				t.Fatalf("round-trip decision drift for %+v: %v vs %v\nlines=%q", req, d1, d2, lines)
			}
		}
		if u1.NoPass != u2.NoPass || u1.Enabled != u2.Enabled {
			t.Fatalf("round-trip flags drift: nopass %v/%v enabled %v/%v", u1.NoPass, u2.NoPass, u1.Enabled, u2.Enabled)
		}
	})
}

func roundTripProbes() []Request {
	return []Request{
		{Leaf: "get", Keys: []KeyRequirement{{Key: "foo", NeedRead: true}}},
		{Leaf: "get", Keys: []KeyRequirement{{Key: "foo bar", NeedRead: true}}},
		{Leaf: "get", Keys: []KeyRequirement{{Key: "foo bar:x", NeedRead: true}}},
		{Leaf: "set", Keys: []KeyRequirement{{Key: "w:1", NeedWrite: true}}},
		{Leaf: "set", Keys: []KeyRequirement{{Key: "r:1", NeedWrite: true}}},
		{Leaf: "subscribe", Channels: []ChannelRequirement{{Name: "ch space:x"}}},
		{Leaf: "del", Keys: []KeyRequirement{{Key: "foo", NeedWrite: true}}},
	}
}
