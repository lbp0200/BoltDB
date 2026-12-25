package integration

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/lbp0200/BoltDB/internal/testutil"
)

// resp3Value 是集成测试用极简 RESP3 值（只需判定 push 帧 invalidate 与常用回复）。
type resp3Value struct {
	prefix byte // '+','-',':','$','*','>','~','%','_'
	str    string
	num    int64
	elems  []resp3Value
	isNil  bool
}

// resp3Conn 是原始 RESP3 连接：go-redis 池化连接无法断言 push 帧与帧序。
type resp3Conn struct {
	conn net.Conn
	r    *bufio.Reader
}

func dialRESP3(t *testing.T, addr string) *resp3Conn {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		t.Fatalf("dial %s: %v", addr, err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return &resp3Conn{conn: conn, r: bufio.NewReader(conn)}
}

func (c *resp3Conn) send(t *testing.T, args ...string) {
	t.Helper()
	var b strings.Builder
	fmt.Fprintf(&b, "*%d\r\n", len(args))
	for _, a := range args {
		fmt.Fprintf(&b, "$%d\r\n%s\r\n", len(a), a)
	}
	_ = c.conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
	if _, err := c.conn.Write([]byte(b.String())); err != nil {
		t.Fatalf("write %v: %v", args, err)
	}
}

func (c *resp3Conn) read(timeout time.Duration) (resp3Value, error) {
	_ = c.conn.SetReadDeadline(time.Now().Add(timeout))
	return c.readValue()
}

func (c *resp3Conn) readValue() (resp3Value, error) {
	line, err := c.r.ReadString('\n')
	if err != nil {
		return resp3Value{}, err
	}
	line = strings.TrimRight(line, "\r\n")
	if line == "" {
		return resp3Value{}, io.ErrUnexpectedEOF
	}
	prefix := line[0]
	rest := line[1:]
	switch prefix {
	case '+', '-':
		return resp3Value{prefix: prefix, str: rest}, nil
	case ':':
		n, err := strconv.ParseInt(rest, 10, 64)
		if err != nil {
			return resp3Value{}, fmt.Errorf("invalid integer %q: %w", line, err)
		}
		return resp3Value{prefix: prefix, num: n}, nil
	case '_':
		return resp3Value{prefix: prefix, isNil: true}, nil
	case '$':
		n, err := strconv.Atoi(rest)
		if err != nil {
			return resp3Value{}, fmt.Errorf("invalid bulk length %q: %w", line, err)
		}
		if n < 0 {
			return resp3Value{prefix: prefix, isNil: true}, nil
		}
		buf := make([]byte, n+2)
		if _, err := io.ReadFull(c.r, buf); err != nil {
			return resp3Value{}, err
		}
		return resp3Value{prefix: prefix, str: string(buf[:n])}, nil
	case '*', '>', '~':
		n, err := strconv.Atoi(rest)
		if err != nil || n < 0 {
			return resp3Value{}, fmt.Errorf("invalid aggregate header %q", line)
		}
		elems := make([]resp3Value, 0, n)
		for range n {
			v, err := c.readValue()
			if err != nil {
				return resp3Value{}, err
			}
			elems = append(elems, v)
		}
		return resp3Value{prefix: prefix, elems: elems}, nil
	case '%':
		n, err := strconv.Atoi(rest)
		if err != nil || n < 0 {
			return resp3Value{}, fmt.Errorf("invalid map header %q", line)
		}
		elems := make([]resp3Value, 0, 2*n)
		for range 2 * n {
			v, err := c.readValue()
			if err != nil {
				return resp3Value{}, err
			}
			elems = append(elems, v)
		}
		return resp3Value{prefix: prefix, elems: elems}, nil
	default:
		return resp3Value{}, fmt.Errorf("unexpected RESP3 line %q", line)
	}
}

// expectInvalidate 断言下一帧为 `>2 invalidate <keys...>` 且包含目标 key。
func (c *resp3Conn) expectInvalidate(t *testing.T, key string, timeout time.Duration) {
	t.Helper()
	v, err := c.read(timeout)
	if err != nil {
		t.Fatalf("expected invalidate push for %q, got read error: %v", key, err)
	}
	if v.prefix != '>' || len(v.elems) != 2 {
		t.Fatalf("expected push frame, got %+v", v)
	}
	if v.elems[0].prefix != '$' || v.elems[0].str != "invalidate" {
		t.Fatalf("expected invalidate push, got %q", v.elems[0].str)
	}
	keys := v.elems[1]
	found := false
	for _, e := range keys.elems {
		if e.str == key {
			found = true
		}
	}
	if !found {
		t.Fatalf("invalidate push does not contain key %q: %+v", key, keys)
	}
}

// TestClientTrackingReplicaLiveInvalidation 验证 C1b 工作包 A：主节点写命令经复制
// apply 到副本后，连接副本的 RESP3 tracking 客户端必须收到 invalidate push。
//
// 副本 apply 走 executeReplicatedCommand 直写 store，绕过 processRequest 的 tracking
// 钩子——修复前此测试在 expectInvalidate 处超时失败。
func TestClientTrackingReplicaLiveInvalidation(t *testing.T) {
	masterClient, slaveClient, cleanup := setupMasterSlaveServer(t)
	defer cleanup()
	ctx := t.Context()

	const (
		key     = "c1b:repl:key"
		watch   = "c1b:repl:watch"
		other   = "c1b:repl:other"
		timeout = 10 * time.Second
	)

	if err := masterClient.Set(ctx, key, "v0", 0).Err(); err != nil {
		t.Fatalf("master SET initial: %v", err)
	}
	if !testutil.Poll(ctx, timeout, func() bool {
		v, err := slaveClient.Get(ctx, key).Result()
		return err == nil && v == "v0"
	}) {
		t.Fatalf("replica did not receive initial value for %s", key)
	}

	tc := dialRESP3(t, slaveClient.Options().Addr)
	tc.send(t, "HELLO", "3")
	if hello, err := tc.read(2 * time.Second); err != nil || hello.prefix != '%' {
		t.Fatalf("HELLO 3 failed: %+v err=%v", hello, err)
	}
	tc.send(t, "CLIENT", "TRACKING", "ON")
	if on, err := tc.read(2 * time.Second); err != nil || on.prefix != '+' || on.str != "OK" {
		t.Fatalf("CLIENT TRACKING ON failed: %+v err=%v", on, err)
	}
	tc.send(t, "GET", key)
	if v, err := tc.read(2 * time.Second); err != nil || v.str != "v0" {
		t.Fatalf("replica GET tracked key failed: %+v err=%v", v, err)
	}

	// 1) 主节点 SET → 副本 tracking 客户端收到 invalidate key。
	if err := masterClient.Set(ctx, key, "v1", 0).Err(); err != nil {
		t.Fatalf("master SET: %v", err)
	}
	if !testutil.Poll(ctx, timeout, func() bool {
		v, err := slaveClient.Get(ctx, key).Result()
		return err == nil && v == "v1"
	}) {
		t.Fatalf("replica did not apply SET for %s", key)
	}
	tc.expectInvalidate(t, key, 2*time.Second)

	// 2) 主节点 DEL → 副本 tracking 客户端收到 invalidate key。
	if err := masterClient.Del(ctx, key).Err(); err != nil {
		t.Fatalf("master DEL: %v", err)
	}
	if !testutil.Poll(ctx, timeout, func() bool {
		n, err := slaveClient.Exists(ctx, key).Result()
		return err == nil && n == 0
	}) {
		t.Fatalf("replica did not apply DEL for %s", key)
	}
	tc.expectInvalidate(t, key, 2*time.Second)

	// 3) 只追踪 watch：写未追踪的 other 不得推送。
	tc.send(t, "GET", watch)
	if _, err := tc.read(2 * time.Second); err != nil {
		t.Fatalf("replica GET watch: %v", err)
	}
	if err := masterClient.Set(ctx, other, "x", 0).Err(); err != nil {
		t.Fatalf("master SET other: %v", err)
	}
	if !testutil.Poll(ctx, timeout, func() bool {
		v, err := slaveClient.Get(ctx, other).Result()
		return err == nil && v == "x"
	}) {
		t.Fatalf("replica did not apply SET for %s", other)
	}
	if got, err := tc.read(500 * time.Millisecond); err == nil {
		t.Fatalf("unexpected push for untracked key write: %+v", got)
	}

	// 4) 写 tracked 的 watch → 仍收到 invalidate（推送通道未被破坏）。
	if err := masterClient.Set(ctx, watch, "1", 0).Err(); err != nil {
		t.Fatalf("master SET watch: %v", err)
	}
	if !testutil.Poll(ctx, timeout, func() bool {
		v, err := slaveClient.Get(ctx, watch).Result()
		return err == nil && v == "1"
	}) {
		t.Fatalf("replica did not apply SET for %s", watch)
	}
	tc.expectInvalidate(t, watch, 2*time.Second)
}
