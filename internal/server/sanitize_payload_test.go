package server

import (
	"hash/crc64"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/lbp0200/BoltDB/internal/proto"
)

// sanitizeConfigGet 读取 CONFIG GET <name> 的 (value, found)。
func sanitizeConfigGet(t *testing.T, h *Handler, state *connState, name string) (string, bool) {
	t.Helper()
	resp := aclTestExec(t, h, state, "CONFIG", "GET", name)
	arr, ok := resp.(*proto.Array)
	if !ok {
		t.Fatalf("CONFIG GET %s type: %#v", name, resp)
	}
	for i := 0; i+1 < len(arr.Args); i += 2 {
		if strings.EqualFold(string(arr.Args[i]), name) {
			return string(arr.Args[i+1]), true
		}
	}
	return "", false
}

// sealRDBPayload 给 RDB body 追加 0xFF + CRC64（构造带合法校验和的测试 payload）。
func sealRDBPayload(body []byte) []byte {
	out := make([]byte, 0, len(body)+9)
	out = append(out, body...)
	out = append(out, 0xFF)
	h := crc64.New(crc64.MakeTable(crc64.ECMA))
	_, _ = h.Write(out)
	out = append(out, h.Sum(nil)...)
	return out
}

// TestSanitizeDumpPayloadConfig 守卫 sanitize-dump-payload 配置项：
// 默认 yes（BoltDB 声明偏差）、CONFIG SET no/yes/clients、非法值报错。
func TestSanitizeDumpPayloadConfig(t *testing.T) {
	t.Parallel()
	h, admin := setupTestHandler(t)
	defer h.Db.Close()

	v, ok := sanitizeConfigGet(t, h, admin, "sanitize-dump-payload")
	if !ok || v != "yes" {
		t.Fatalf("default sanitize-dump-payload = %q (found=%v), want yes", v, ok)
	}
	for _, want := range []string{"no", "yes", "clients"} {
		if resp := aclTestExec(t, h, admin, "CONFIG", "SET", "sanitize-dump-payload", want); !aclTestOK(resp) {
			t.Fatalf("CONFIG SET %s: %#v", want, resp)
		}
		if v, _ := sanitizeConfigGet(t, h, admin, "sanitize-dump-payload"); v != want {
			t.Fatalf("after SET %s: got %q", want, v)
		}
	}
	aclTestErrContains(
		t,
		aclTestExec(t, h, admin, "CONFIG", "SET", "sanitize-dump-payload", "bogus"),
		"must be one of the following: no, yes, clients",
	)
}

// TestSanitizeDumpPayloadRESTOREMatrix 守卫 RESTORE 深度校验矩阵：
// no 跳过 / yes 总是校验 / clients 按用户 skip-sanitize-payload 决定；
// 计数只在深度校验成功时递增；尾随垃圾在两种模式均被拒绝。
func TestSanitizeDumpPayloadRESTOREMatrix(t *testing.T) {
	t.Parallel()
	h := newACLTestHandler(t, "", []string{
		"user default off",
		"user admin on >adminpw +@all ~* &*",
		"user norm on >pw +@all ~* &*",
		"user sp on >pw skip-sanitize-payload +@all ~* &*",
	})
	defer h.Db.Close()

	admin := aclTestAuth(t, h, "admin", "adminpw")
	norm := aclTestAuth(t, h, "norm", "pw")
	sp := aclTestAuth(t, h, "sp", "pw")

	if err := h.Db.Set("seed", "v"); err != nil {
		t.Fatalf("seed: %v", err)
	}
	dump, err := h.Db.Dump("seed")
	if err != nil {
		t.Fatalf("dump: %v", err)
	}
	payload := string(dump)
	sanitizations := func() int64 { return h.Db.GetDumpPayloadSanitizations() }

	// yes：总是校验并计数。
	if resp := aclTestExec(t, h, admin, "CONFIG", "SET", "sanitize-dump-payload", "yes"); !aclTestOK(resp) {
		t.Fatalf("SET yes: %#v", resp)
	}
	if resp := aclTestExec(t, h, admin, "RESTORE", "k_yes", "0", payload); !aclTestOK(resp) {
		t.Fatalf("RESTORE k_yes: %#v", resp)
	}
	if got := sanitizations(); got != 1 {
		t.Fatalf("sanitizations after yes = %d, want 1", got)
	}

	// no：不做深度校验，计数不变。
	if resp := aclTestExec(t, h, admin, "CONFIG", "SET", "sanitize-dump-payload", "no"); !aclTestOK(resp) {
		t.Fatalf("SET no: %#v", resp)
	}
	if resp := aclTestExec(t, h, admin, "RESTORE", "k_no", "0", payload); !aclTestOK(resp) {
		t.Fatalf("RESTORE k_no: %#v", resp)
	}
	if got := sanitizations(); got != 1 {
		t.Fatalf("sanitizations after no = %d, want 1", got)
	}

	// clients：普通用户校验（+1），skip-sanitize-payload 用户跳过（不变）。
	if resp := aclTestExec(t, h, admin, "CONFIG", "SET", "sanitize-dump-payload", "clients"); !aclTestOK(resp) {
		t.Fatalf("SET clients: %#v", resp)
	}
	if resp := aclTestExec(t, h, norm, "RESTORE", "k_norm", "0", payload); !aclTestOK(resp) {
		t.Fatalf("RESTORE k_norm: %#v", resp)
	}
	if got := sanitizations(); got != 2 {
		t.Fatalf("sanitizations after norm/clients = %d, want 2", got)
	}
	if resp := aclTestExec(t, h, sp, "RESTORE", "k_sp", "0", payload); !aclTestOK(resp) {
		t.Fatalf("RESTORE k_sp: %#v", resp)
	}
	if got := sanitizations(); got != 2 {
		t.Fatalf("sanitizations after sp/clients = %d, want 2 (skip user)", got)
	}

	// 尾随垃圾：两种 sanitize 模式都拒绝（基本校验即拒）。
	body := dump[:len(dump)-9]
	garbage := string(sealRDBPayload(append(append([]byte{}, body...), 0x00)))
	for _, mode := range []string{"yes", "no"} {
		if resp := aclTestExec(t, h, admin, "CONFIG", "SET", "sanitize-dump-payload", mode); !aclTestOK(resp) {
			t.Fatalf("SET %s: %#v", mode, resp)
		}
		aclTestErrContains(
			t,
			aclTestExec(t, h, admin, "RESTORE", "k_bad_"+mode, "0", garbage),
			"DUMP payload version or checksum are wrong",
		)
	}

	// INFO Stats 输出计数（buildInfoResponse 的 section 匹配大写）。
	info := h.buildInfoResponse("STATS")
	if !strings.Contains(info, "dump_payload_sanitizations:"+strconv.FormatInt(sanitizations(), 10)) {
		t.Fatalf("INFO stats missing dump_payload_sanitizations:\n%s", info)
	}
}

// TestSanitizeDumpPayloadConfigRewrite 守卫 CONFIG REWRITE 回写 sanitize-dump-payload 并可从
// TOML 启动恢复。
func TestSanitizeDumpPayloadConfigRewrite(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	path := filepath.Join(dir, "boltdb.toml")
	content := `[server]
addr = ":6337"

[acl]
users = ["user default on nopass ~* &* +@all"]
`
	if err := os.WriteFile(path, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
	h := newACLTestHandler(t, "", nil)
	defer h.Db.Close()
	h.ConfigPath = path
	if err := h.InitACL(); err != nil {
		t.Fatal(err)
	}
	admin := &connState{}
	if resp := aclTestExec(t, h, admin, "CONFIG", "SET", "sanitize-dump-payload", "clients"); !aclTestOK(resp) {
		t.Fatalf("CONFIG SET: %#v", resp)
	}
	if resp := aclTestExec(t, h, admin, "CONFIG", "REWRITE"); !aclTestOK(resp) {
		t.Fatalf("CONFIG REWRITE: %#v", resp)
	}
	out, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	text := string(out)
	if !strings.Contains(text, "sanitize-dump-payload = 'clients'") &&
		!strings.Contains(text, "sanitize-dump-payload = \"clients\"") {
		t.Fatalf("rewritten config missing sanitize-dump-payload:\n%s", text)
	}

	// 重启恢复：新 Handler InitRuntimeConfig 应用回写值并传播到 store。
	h2, _ := setupTestHandler(t)
	defer h2.Db.Close()
	h2.InitRuntimeConfig(map[string]string{"sanitize-dump-payload": "clients"})
	v, _ := sanitizeConfigGet(t, h2, &connState{}, "sanitize-dump-payload")
	if v != "clients" {
		t.Fatalf("restart sanitize-dump-payload = %q, want clients", v)
	}
}
