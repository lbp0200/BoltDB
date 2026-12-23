package server

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/BurntSushi/toml"

	"github.com/lbp0200/BoltDB/internal/acl"
)

// FuzzConfigRewriteACLRoundTrip 校验任意被接受的用户表经 CONFIG REWRITE 后：
// 输出可被启动 TOML 解析器（BurntSushi）解码、可被 pelletier edit 重解析、
// 回写的 [acl].users 可被 ACL parser 接受（acl-design M4.4 不变量）。
func FuzzConfigRewriteACLRoundTrip(f *testing.F) {
	for _, seed := range []string{
		"on >pw ~foo:* +get",
		"on ~foo bar:* +get",
		`on ~foo"bar:* +get`,
		"on &ch space:* +subscribe",
		"on (+set ~w:*) +get ~r:*",
		"",
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, rules string) {
		if len(rules) > 4096 {
			t.Skip("input too large")
		}
		h := &Handler{}
		if toks := strings.Fields(rules); len(toks) > 0 {
			if err := h.ensureACL().SetUser("fz", toks); err != nil {
				return // 非法输入允许拒绝
			}
		}
		dir := t.TempDir()
		cfg := filepath.Join(dir, "c.toml")
		if err := os.WriteFile(cfg, []byte("# preserve me\n[acl]\nusers = []\n"), 0600); err != nil {
			t.Fatal(err)
		}
		h.ConfigPath = cfg
		if err := h.rewriteConfig(); err != nil {
			t.Fatalf("rewriteConfig: %v\nrules=%q", err, rules)
		}
		out, err := os.ReadFile(cfg)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(out), "# preserve me") {
			t.Fatalf("comment not preserved:\n%s", out)
		}
		var probe map[string]any
		if _, err := toml.Decode(string(out), &probe); err != nil {
			t.Fatalf("toml.Decode rejected rewrite output: %v\n%s", err, out)
		}
		aclSec, _ := probe["acl"].(map[string]any)
		usersRaw, _ := aclSec["users"].([]any)
		lines := make([]string, 0, len(usersRaw))
		for _, v := range usersRaw {
			if s, ok := v.(string); ok {
				lines = append(lines, s)
			}
		}
		if err := acl.ValidateUserLines(getACLCatalog(), lines); err != nil {
			t.Fatalf("ACL parser rejected rewritten users: %v\nlines=%q", err, lines)
		}
	})
}
