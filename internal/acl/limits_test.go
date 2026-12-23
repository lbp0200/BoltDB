package acl

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// 资源上限判别测试：超限输入必须被拒绝（pre-limit 代码会放行 → 这些断言变红）。

func TestACLMaxUsers(t *testing.T) {
	reg := newTestRegistry(t) // 已含 default
	// 填满到 MaxUsers（default + MaxUsers-1 个新用户）。
	for i := range MaxUsers - 1 {
		if err := reg.SetUser(fmt.Sprintf("u%d", i), []string{"on", "nopass"}); err != nil {
			t.Fatalf("SetUser u%d: %v", i, err)
		}
	}
	err := reg.SetUser("overflow", []string{"on"})
	if !errors.Is(err, ErrTooManyUsers) {
		t.Fatalf("expected ErrTooManyUsers, got %v", err)
	}
	// 修改已有用户不受用户数上限影响。
	if err := reg.SetUser("u0", []string{"+get"}); err != nil {
		t.Fatalf("modify existing user at cap: %v", err)
	}
}

func TestACLUserNameTooLong(t *testing.T) {
	reg := newTestRegistry(t)
	long := strings.Repeat("a", MaxUserNameLen+1)
	err := reg.SetUser(long, []string{"on"})
	if err == nil || !strings.Contains(err.Error(), "Username too long") {
		t.Fatalf("expected Username too long, got %v", err)
	}
	// 边界：恰好 MaxUserNameLen 允许。
	if err := reg.SetUser(strings.Repeat("b", MaxUserNameLen), []string{"on"}); err != nil {
		t.Fatalf("name at limit should pass: %v", err)
	}
}

func TestACLPatternTooLong(t *testing.T) {
	reg := newTestRegistry(t)
	longPat := strings.Repeat("x", MaxPatternLen+1)
	for _, rule := range []string{"~" + longPat, "%R~" + longPat, "&" + longPat} {
		err := reg.SetUser("p", []string{"on", rule})
		if err == nil || !strings.Contains(err.Error(), "Pattern too long") {
			t.Fatalf("rule %q: expected Pattern too long, got %v", rule[:8], err)
		}
	}
	// 边界：恰好 MaxPatternLen 允许。
	if err := reg.SetUser("p", []string{"on", "~" + strings.Repeat("y", MaxPatternLen)}); err != nil {
		t.Fatalf("pattern at limit should pass: %v", err)
	}
}

func TestACLTooManySelectors(t *testing.T) {
	reg := newTestRegistry(t)
	rules := make([]string, 0, MaxSelectors+1)
	for i := 0; i <= MaxSelectors; i++ {
		rules = append(rules, "(+get)")
	}
	err := reg.SetUser("s", rules)
	if err == nil || !strings.Contains(err.Error(), "Too many selectors") {
		t.Fatalf("expected Too many selectors, got %v", err)
	}
}

func TestACLTooManyPasswords(t *testing.T) {
	reg := newTestRegistry(t)
	rules := make([]string, 0, MaxPasswords+1)
	for i := 0; i <= MaxPasswords; i++ {
		rules = append(rules, fmt.Sprintf(">pw%d", i))
	}
	err := reg.SetUser("pw", rules)
	if err == nil || !strings.Contains(err.Error(), "Too many passwords") {
		t.Fatalf("expected Too many passwords, got %v", err)
	}
}

func TestACLTooManyKeyPatterns(t *testing.T) {
	reg := newTestRegistry(t)
	rules := make([]string, 0, MaxKeyPatterns+1)
	for i := 0; i <= MaxKeyPatterns; i++ {
		rules = append(rules, fmt.Sprintf("~k%d:*", i))
	}
	err := reg.SetUser("k", rules)
	if err == nil || !strings.Contains(err.Error(), "Too many key patterns") {
		t.Fatalf("expected Too many key patterns, got %v", err)
	}
}

func TestACLTooManyCommandRules(t *testing.T) {
	reg := newTestRegistry(t)
	rules := make([]string, 0, MaxCommandRules+1)
	for i := 0; i <= MaxCommandRules; i++ {
		rules = append(rules, "+get") // 重复追加展示条目
	}
	err := reg.SetUser("c", rules)
	if err == nil || !strings.Contains(err.Error(), "Too many command rules") {
		t.Fatalf("expected Too many command rules, got %v", err)
	}
}

func TestACLTooManyRulesPerCall(t *testing.T) {
	reg := newTestRegistry(t)
	rules := make([]string, MaxRulesPerCall+1)
	for i := range rules {
		rules[i] = "on"
	}
	err := reg.SetUser("r", rules)
	if err == nil || !strings.Contains(err.Error(), "Too many rules") {
		t.Fatalf("expected Too many rules, got %v", err)
	}
}

func TestACLFileTooLarge(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "big.acl")
	// 构造超过 MaxACLFileBytes 的文件（内容无需合法，大小检查先于解析）。
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	chunk := strings.Repeat("a", 1<<20)
	for written := 0; written <= MaxACLFileBytes; written += len(chunk) {
		if _, err := f.WriteString(chunk); err != nil {
			t.Fatal(err)
		}
	}
	_ = f.Close()
	if _, err := NewRegistry(newFakeCatalog(), Options{ACLFile: path}); err == nil ||
		!strings.Contains(err.Error(), "too large") {
		t.Fatalf("NewRegistry: expected too large, got %v", err)
	}
	reg := newTestRegistry(t)
	reg.aclfile = path
	if err := reg.Load(); err == nil || !strings.Contains(err.Error(), "too large") {
		t.Fatalf("Load: expected too large, got %v", err)
	}
}

func TestACLLimitsAcceptNormalUse(t *testing.T) {
	reg := newTestRegistry(t)
	// 常规多规则用户（含 selector、多模式、多口令）必须正常通过。
	err := reg.SetUser("app", []string{
		"on", ">pw1", ">pw2", "+@read", "+set", "~app:*", "%R~cache:*", "&notify:*",
		"(+get ~readonly:*)",
	})
	if err != nil {
		t.Fatalf("normal user rejected: %v", err)
	}
	u := reg.GetUser("app")
	if u == nil || !u.Enabled || len(u.Selectors) != 1 {
		t.Fatalf("unexpected user state: %+v", u)
	}
}

func TestACLCumulativeCapsAcrossCalls(t *testing.T) {
	reg := newTestRegistry(t)
	// 第一次调用填满 key 模式上限（恰好 MaxKeyPatterns 条）。
	first := make([]string, 0, MaxKeyPatterns)
	for i := range MaxKeyPatterns {
		first = append(first, fmt.Sprintf("~k%d:*", i))
	}
	if err := reg.SetUser("cum", first); err != nil {
		t.Fatalf("fill key patterns: %v", err)
	}
	// 第二次调用再加一条 → 累计超限。
	err := reg.SetUser("cum", []string{"~extra:*"})
	if err == nil || !strings.Contains(err.Error(), "Too many key patterns") {
		t.Fatalf("cumulative key cap: expected Too many key patterns, got %v", err)
	}
	// 命令规则跨调用累计：每批 1000 条 +get，多次调用后触达 MaxCommandRules。
	reg2 := newTestRegistry(t)
	batch := make([]string, 1000)
	for i := range batch {
		batch[i] = "+get"
	}
	calls := 0
	var lastErr error
	for calls < 20 {
		lastErr = reg2.SetUser("cmd", batch)
		if lastErr != nil {
			break
		}
		calls++
	}
	if lastErr == nil || !strings.Contains(lastErr.Error(), "Too many command rules") {
		t.Fatalf("cumulative command cap: expected Too many command rules, got %v", lastErr)
	}
	if calls < 2 {
		t.Fatalf("expected cap reached across multiple calls, got %d successful calls", calls)
	}
}

func TestACLQuotedPatternRoundTrip(t *testing.T) {
	cat := newFakeCatalog()
	cases := [][]string{
		{"on", "~foo bar:*", "+get"},           // root key 含空格
		{"on", "&ch space:*", "+subscribe"},    // root channel 含空格
		{`on`, `~foo"bar:*`, `+get`},           // key 含引号
		{`on`, `~foo\bar:*`, "+get"},           // key 含反斜杠
		{"on", "(+get \"&sp ace:*\")", "+set"}, // selector channel 含空格（输入需引号）
		{"on", "~\x8d\x8d:*", "+get"},          // 二进制（非法 UTF-8）模式
	}
	for _, rules := range cases {
		reg, err := NewRegistry(cat, Options{})
		if err != nil {
			t.Fatal(err)
		}
		if err := reg.SetUser("rt", rules); err != nil {
			t.Fatalf("SetUser %q: %v", rules, err)
		}
		lines := reg.UserLines()
		if err := ValidateUserLines(cat, lines); err != nil {
			t.Fatalf("rules %q: UserLines not re-parseable: %v\nlines=%q", rules, err, lines)
		}
		reg2, err := NewRegistry(cat, Options{InlineUsers: lines})
		if err != nil {
			t.Fatalf("rules %q: re-parse failed: %v\nlines=%q", rules, err, lines)
		}
		u1, u2 := reg.GetUser("rt"), reg2.GetUser("rt")
		for _, req := range roundTripProbes() {
			d1, d2 := u1.Evaluate(req), u2.Evaluate(req)
			if d1.Allowed != d2.Allowed || d1.Reason != d2.Reason {
				t.Fatalf("rules %q: decision drift %+v: %v vs %v\nlines=%q", rules, req, d1, d2, lines)
			}
		}
	}
}
