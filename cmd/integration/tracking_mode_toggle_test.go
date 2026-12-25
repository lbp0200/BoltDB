package integration

import (
	"strings"
	"testing"
	"time"
)

func resp3Expect(t *testing.T, c *resp3Conn, wantPrefix byte, wantStr string, timeout time.Duration) resp3Value {
	t.Helper()
	v, err := c.read(timeout)
	if err != nil {
		t.Fatalf("read reply (want %c %q): %v", wantPrefix, wantStr, err)
	}
	if v.prefix != wantPrefix || (wantStr != "" && v.str != wantStr) {
		t.Fatalf("reply = %+v, want %c %q", v, wantPrefix, wantStr)
	}
	return v
}

func resp3Hello3(t *testing.T, c *resp3Conn) {
	t.Helper()
	c.send(t, "HELLO", "3")
	if v, err := c.read(2 * time.Second); err != nil || v.prefix != '%' {
		t.Fatalf("HELLO 3: %+v err=%v", v, err)
	}
}

func resp3ExpectNoPush(t *testing.T, c *resp3Conn, timeout time.Duration, why string) {
	t.Helper()
	if v, err := c.read(timeout); err == nil {
		t.Fatalf("%s: unexpected push/reply %+v", why, v)
	}
}

// TestTrackingModeToggleAndOptIn 复现真实 RESP3 客户端（node-redis/redis-py）的
// CLIENT TRACKING ON → OFF → ON 模式切换：修复前 tracking loop 在 OFF 后返回主循环，
// 但原 reader goroutine 仍停留在同一 bufio.Reader 上抢读下一条命令，导致后续命令
// 无响应/挂起；同时覆盖 OPTIN CACHING YES 与 BCAST NOLOOP。
func TestTrackingModeToggleAndOptIn(t *testing.T) {
	srv := StartIsolatedServer(t)
	ctx := t.Context()
	tc := dialRESP3(t, srv.Addr)
	resp3Hello3(t, tc)

	// ON → OFF → PING 重复切换：每条命令都必须正常返回，不得被孤儿 reader 吞掉。
	for i := range 3 {
		tc.send(t, "CLIENT", "TRACKING", "ON")
		resp3Expect(t, tc, '+', "OK", time.Second)
		tc.send(t, "CLIENT", "TRACKING", "OFF")
		resp3Expect(t, tc, '+', "OK", time.Second)
		tc.send(t, "PING")
		resp3Expect(t, tc, '+', "PONG", time.Second)
		_ = i
	}

	// OPTIN：未 CACHING YES 的 GET 不注册追踪；CACHING YES 后的 GET 才推送失效。
	tc.send(t, "CLIENT", "TRACKING", "ON", "OPTIN")
	resp3Expect(t, tc, '+', "OK", time.Second)
	if err := srv.Client.Set(ctx, "tr:opt:no", "v1", 0).Err(); err != nil {
		t.Fatalf("SET opt:no: %v", err)
	}
	tc.send(t, "GET", "tr:opt:no")
	v := resp3Expect(t, tc, '$', "", time.Second)
	if v.str != "v1" {
		t.Fatalf("GET opt:no = %q", v.str)
	}
	if err := srv.Client.Set(ctx, "tr:opt:no", "v2", 0).Err(); err != nil {
		t.Fatalf("SET opt:no v2: %v", err)
	}
	resp3ExpectNoPush(t, tc, 250*time.Millisecond, "OPTIN without CACHING YES")

	tc.send(t, "CLIENT", "CACHING", "YES")
	resp3Expect(t, tc, '+', "OK", time.Second)
	if err := srv.Client.Set(ctx, "tr:opt:yes", "v1", 0).Err(); err != nil {
		t.Fatalf("SET opt:yes: %v", err)
	}
	tc.send(t, "GET", "tr:opt:yes")
	v = resp3Expect(t, tc, '$', "", time.Second)
	if v.str != "v1" {
		t.Fatalf("GET opt:yes = %q", v.str)
	}
	if err := srv.Client.Set(ctx, "tr:opt:yes", "v2", 0).Err(); err != nil {
		t.Fatalf("SET opt:yes v2: %v", err)
	}
	tc.expectInvalidate(t, "tr:opt:yes", time.Second)

	// BCAST NOLOOP：自己的写不推；他人写的匹配 key 推送。
	tc.send(t, "CLIENT", "TRACKING", "OFF")
	resp3Expect(t, tc, '+', "OK", time.Second)
	tc.send(t, "CLIENT", "TRACKING", "ON", "BCAST", "NOLOOP")
	resp3Expect(t, tc, '+', "OK", time.Second)
	tc.send(t, "SET", "tr:bcast", "self")
	resp3Expect(t, tc, '+', "OK", time.Second)
	resp3ExpectNoPush(t, tc, 200*time.Millisecond, "BCAST NOLOOP self write")
	if err := srv.Client.Set(ctx, "tr:bcast", "other", 0).Err(); err != nil {
		t.Fatalf("SET bcast other: %v", err)
	}
	tc.expectInvalidate(t, "tr:bcast", time.Second)

	// INFO clients 含 tracking_clients；INFO stats 含 tracking_total_prefixes/keys。
	infoClients, err := srv.Client.Info(ctx, "clients").Result()
	if err != nil {
		t.Fatalf("INFO clients: %v", err)
	}
	if !strings.Contains(infoClients, "tracking_clients:") {
		t.Fatalf("INFO clients missing tracking_clients:\n%s", infoClients)
	}
	infoStats, err := srv.Client.Info(ctx, "stats").Result()
	if err != nil {
		t.Fatalf("INFO stats: %v", err)
	}
	if !strings.Contains(infoStats, "tracking_total_prefixes:") || !strings.Contains(infoStats, "tracking_total_keys:") {
		t.Fatalf("INFO stats missing tracking fields:\n%s", infoStats)
	}
}
