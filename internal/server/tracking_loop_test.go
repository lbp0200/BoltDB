package server

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"
)

type trackingWireFrame struct {
	kind  byte
	text  string
	elems []trackingWireFrame
}

type trackingWireClient struct {
	t      *testing.T
	conn   net.Conn
	reader *bufio.Reader
}

func startTrackingLoopServer(t *testing.T) string {
	t.Helper()
	h, _ := setupTestHandlerWithPubSub(t)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	go func() { _ = h.ServeTCP(listener) }()
	t.Cleanup(func() {
		_ = listener.Close()
		h.Shutdown()
		_ = h.Db.Close()
	})
	return listener.Addr().String()
}

func dialTrackingWireClient(t *testing.T, addr string) *trackingWireClient {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatalf("dial %s: %v", addr, err)
	}
	c := &trackingWireClient{t: t, conn: conn, reader: bufio.NewReader(conn)}
	t.Cleanup(func() { _ = conn.Close() })
	return c
}

func (c *trackingWireClient) send(args ...string) {
	c.t.Helper()
	writeRESPCommand(c.t, c.conn, args...)
}

func (c *trackingWireClient) read() trackingWireFrame {
	c.t.Helper()
	if err := c.conn.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
		c.t.Fatalf("set read deadline: %v", err)
	}
	frame, err := readTrackingWireFrame(c.reader)
	if err != nil {
		c.t.Fatalf("read response: %v", err)
	}
	return frame
}

func readTrackingWireFrame(reader *bufio.Reader) (trackingWireFrame, error) {
	line, err := reader.ReadString('\n')
	if err != nil {
		return trackingWireFrame{}, err
	}
	line = strings.TrimSuffix(strings.TrimSuffix(line, "\n"), "\r")
	if len(line) < 1 {
		return trackingWireFrame{}, fmt.Errorf("empty RESP line")
	}
	frame := trackingWireFrame{kind: line[0], text: line[1:]}
	switch line[0] {
	case '+', '-', ':':
		return frame, nil
	case '_':
		return frame, nil
	case '$':
		n, err := strconv.Atoi(line[1:])
		if err != nil {
			return trackingWireFrame{}, err
		}
		if n < 0 {
			return frame, nil
		}
		data := make([]byte, n+2)
		if _, err := io.ReadFull(reader, data); err != nil {
			return trackingWireFrame{}, err
		}
		frame.text = string(data[:n])
		return frame, nil
	case '*', '>', '~':
		n, err := strconv.Atoi(line[1:])
		if err != nil {
			return trackingWireFrame{}, err
		}
		return readTrackingWireElems(reader, frame, n)
	case '%':
		n, err := strconv.Atoi(line[1:])
		if err != nil {
			return trackingWireFrame{}, err
		}
		return readTrackingWireElems(reader, frame, n*2)
	default:
		return trackingWireFrame{}, fmt.Errorf("unsupported RESP type %q", line[0])
	}
}

func readTrackingWireElems(
	reader *bufio.Reader,
	frame trackingWireFrame,
	count int,
) (trackingWireFrame, error) {
	frame.elems = make([]trackingWireFrame, 0, count)
	for range count {
		elem, err := readTrackingWireFrame(reader)
		if err != nil {
			return trackingWireFrame{}, err
		}
		frame.elems = append(frame.elems, elem)
	}
	return frame, nil
}

func (c *trackingWireClient) expectSimple(want string) {
	c.t.Helper()
	for range 16 {
		frame := c.read()
		if frame.kind == '+' && frame.text == want {
			return
		}
	}
	c.t.Fatalf("did not receive +%s after 16 frames", want)
}

func (c *trackingWireClient) expectPush(name string) trackingWireFrame {
	c.t.Helper()
	for range 16 {
		frame := c.read()
		if frame.kind == '>' && len(frame.elems) > 0 && frame.elems[0].text == name {
			return frame
		}
	}
	c.t.Fatalf("did not receive push %q after 16 frames", name)
	return trackingWireFrame{}
}

func assertTrackingPushKey(t *testing.T, frame trackingWireFrame, key string) {
	t.Helper()
	if len(frame.elems) < 2 || len(frame.elems[1].elems) == 0 {
		t.Fatalf("invalidate frame has no keys: %#v", frame)
	}
	for _, elem := range frame.elems[1].elems {
		if elem.text == key {
			return
		}
	}
	t.Fatalf("invalidate frame does not contain %q: %#v", key, frame)
}

func TestTrackingLoopPubSubMixedMode(t *testing.T) {
	t.Parallel()
	addr := startTrackingLoopServer(t)
	client := dialTrackingWireClient(t, addr)
	writer := dialTrackingWireClient(t, addr)

	client.send("HELLO", "3")
	if frame := client.read(); frame.kind != '%' {
		t.Fatalf("HELLO 3 response kind = %q, want map", frame.kind)
	}
	client.send("CLIENT", "TRACKING", "ON", "BCAST")
	client.expectSimple("OK")
	client.send("SUBSCRIBE", "tracking:news")
	client.expectPush("subscribe")

	writer.send("SET", "tracking:mixed:key", "v1")
	writer.expectSimple("OK")
	writer.send("PUBLISH", "tracking:news", "hello")
	if frame := writer.read(); frame.kind != ':' || frame.text != "1" {
		t.Fatalf("PUBLISH response = %#v, want :1", frame)
	}

	invalidate := client.expectPush("invalidate")
	assertTrackingPushKey(t, invalidate, "tracking:mixed:key")
	message := client.expectPush("message")
	if len(message.elems) != 3 || message.elems[1].text != "tracking:news" || message.elems[2].text != "hello" {
		t.Fatalf("unexpected Pub/Sub message: %#v", message)
	}

	client.send("CLIENT", "TRACKING", "OFF")
	client.expectSimple("OK")
	client.send("PING")
	client.expectSimple("PONG")
	client.send("UNSUBSCRIBE", "tracking:news")
	client.expectPush("unsubscribe")
	client.send("SUBSCRIBE", "tracking:reset")
	client.expectPush("subscribe")
	client.send("RESET")
	client.expectSimple("RESET")
	client.send("PING")
	client.expectSimple("PONG")
}

func TestTrackingLoopMonitorMixedMode(t *testing.T) {
	t.Parallel()
	addr := startTrackingLoopServer(t)
	client := dialTrackingWireClient(t, addr)
	writer := dialTrackingWireClient(t, addr)

	client.send("HELLO", "3")
	if frame := client.read(); frame.kind != '%' {
		t.Fatalf("HELLO 3 response kind = %q, want map", frame.kind)
	}
	client.send("CLIENT", "TRACKING", "ON", "BCAST")
	client.expectSimple("OK")
	client.send("MONITOR")
	client.expectSimple("OK")

	writer.send("SET", "tracking:monitor:key", "v1")
	writer.expectSimple("OK")
	gotInvalidate := false
	gotMonitor := false
	for range 16 {
		frame := client.read()
		if frame.kind == '>' && len(frame.elems) > 0 && frame.elems[0].text == "invalidate" {
			assertTrackingPushKey(t, frame, "tracking:monitor:key")
			gotInvalidate = true
		}
		if frame.kind == '+' && strings.Contains(frame.text, `"SET" "tracking:monitor:key"`) {
			gotMonitor = true
		}
		if gotInvalidate && gotMonitor {
			break
		}
	}
	if !gotInvalidate || !gotMonitor {
		t.Fatalf("mixed MONITOR frames: invalidate=%v monitor=%v", gotInvalidate, gotMonitor)
	}

	client.send("PING")
	client.expectSimple("PONG")
	client.send("QUIT")
	client.expectSimple("OK")
	if err := client.conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatalf("set EOF deadline: %v", err)
	}
	if _, err := client.reader.ReadByte(); err == nil {
		t.Fatal("connection still has data after MONITOR QUIT")
	}
}
