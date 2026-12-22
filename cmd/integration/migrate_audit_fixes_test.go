package integration

import (
	"bufio"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/lbp0200/BoltDB/internal/testutil"
)

func migrateAuditHostPort(t *testing.T, addr string) (string, string) {
	t.Helper()
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatalf("SplitHostPort(%q): %v", addr, err)
	}
	return host, port
}

func TestMigrateAudit_PreservesTTL(t *testing.T) {
	source := StartIsolatedServer(t)
	target := StartIsolatedServer(t)
	ctx := t.Context()
	host, port := migrateAuditHostPort(t, target.Addr)

	if err := source.Client.Set(ctx, "migrate:ttl", "value", time.Minute).Err(); err != nil {
		t.Fatalf("SET: %v", err)
	}
	if err := source.Client.Do(
		ctx,
		"MIGRATE", host, port, "migrate:ttl", 0, 5000,
	).Err(); err != nil {
		t.Fatalf("MIGRATE: %v", err)
	}
	ttl, err := target.Client.PTTL(ctx, "migrate:ttl").Result()
	if err != nil {
		t.Fatalf("target PTTL: %v", err)
	}
	// RESTORE 的既有存储契约为秒级向上取整，因此 60s 可合法表现为 61s。
	if ttl <= 0 || ttl > time.Minute+time.Second {
		t.Fatalf("target PTTL = %v, want (0, 61s]", ttl)
	}
	if exists, err := source.Client.Exists(ctx, "migrate:ttl").Result(); err != nil || exists != 0 {
		t.Fatalf("source EXISTS = %d, err=%v; want 0", exists, err)
	}
}

func TestMigrateAudit_NoKeyAndUnknownOption(t *testing.T) {
	source := StartIsolatedServer(t)
	target := StartIsolatedServer(t)
	ctx := t.Context()
	host, port := migrateAuditHostPort(t, target.Addr)

	status, err := source.Client.Do(
		ctx,
		"MIGRATE", host, port, "migrate:missing", 0, 5000,
	).Text()
	if err != nil || status != "NOKEY" {
		t.Fatalf("missing MIGRATE = %q, err=%v; want NOKEY", status, err)
	}

	if err := source.Client.Set(ctx, "migrate:syntax", "value", 0).Err(); err != nil {
		t.Fatalf("SET: %v", err)
	}
	if err := source.Client.Do(
		ctx,
		"MIGRATE", host, port, "migrate:syntax", 0, 5000, "BOGUS",
	).Err(); err == nil {
		t.Fatal("MIGRATE BOGUS succeeded; want syntax error")
	}
	if exists, err := source.Client.Exists(ctx, "migrate:syntax").Result(); err != nil || exists != 1 {
		t.Fatalf("source EXISTS after syntax error = %d, err=%v; want 1", exists, err)
	}
}

func TestMigrateAudit_ArityDoesNotPanic(t *testing.T) {
	source := StartIsolatedServer(t)
	target := StartIsolatedServer(t)
	ctx := t.Context()
	host, port := migrateAuditHostPort(t, target.Addr)

	if err := source.Client.Do(
		ctx,
		"MIGRATE", host, port, "migrate:arity", 0,
	).Err(); err == nil {
		t.Fatal("MIGRATE without timeout succeeded; want arity error")
	}
	if err := source.Client.Ping(ctx).Err(); err != nil {
		t.Fatalf("PING after arity error: %v", err)
	}
}

func TestMigrateAudit_MultiKeysAndCopy(t *testing.T) {
	source := StartIsolatedServer(t)
	target := StartIsolatedServer(t)
	ctx := t.Context()
	host, port := migrateAuditHostPort(t, target.Addr)

	if err := source.Client.Set(ctx, "migrate:multi:1", "one", 0).Err(); err != nil {
		t.Fatalf("SET one: %v", err)
	}
	if err := source.Client.Set(ctx, "migrate:multi:2", "two", time.Minute).Err(); err != nil {
		t.Fatalf("SET two: %v", err)
	}
	args := []any{
		"MIGRATE", host, port, "", 0, 5000, "COPY", "REPLACE", "KEYS",
		"migrate:multi:1", "migrate:missing", "migrate:multi:2",
	}
	if err := source.Client.Do(ctx, args...).Err(); err != nil {
		t.Fatalf("MIGRATE COPY KEYS: %v", err)
	}
	for _, key := range []string{"migrate:multi:1", "migrate:multi:2"} {
		if exists, err := source.Client.Exists(ctx, key).Result(); err != nil || exists != 1 {
			t.Fatalf("source EXISTS %s after COPY = %d, err=%v; want 1", key, exists, err)
		}
	}
	args = []any{
		"MIGRATE", host, port, "", 0, 5000, "REPLACE", "KEYS",
		"migrate:multi:1", "migrate:missing", "migrate:multi:2",
	}
	if err := source.Client.Do(ctx, args...).Err(); err != nil {
		t.Fatalf("MIGRATE KEYS: %v", err)
	}
	for _, key := range []string{"migrate:multi:1", "migrate:multi:2"} {
		if exists, err := source.Client.Exists(ctx, key).Result(); err != nil || exists != 0 {
			t.Fatalf("source EXISTS %s = %d, err=%v; want 0", key, exists, err)
		}
		if err := target.Client.Get(ctx, key).Err(); err != nil {
			t.Fatalf("target GET %s: %v", key, err)
		}
	}
}

func TestMigrateAudit_AuthAndAuth2(t *testing.T) {
	source := StartIsolatedServer(t)
	target := StartIsolatedServer(t)
	target.Handler.SetAuthPassword("secret")
	ctx := t.Context()
	host, port := migrateAuditHostPort(t, target.Addr)

	for _, key := range []string{"migrate:auth", "migrate:auth2"} {
		if err := source.Client.Set(ctx, key, "value", 0).Err(); err != nil {
			t.Fatalf("SET %s: %v", key, err)
		}
	}
	if err := source.Client.Do(
		ctx,
		"MIGRATE", host, port, "migrate:auth", 0, 5000,
	).Err(); err == nil {
		t.Fatal("MIGRATE without AUTH succeeded; want NOAUTH")
	}
	if exists, err := source.Client.Exists(ctx, "migrate:auth").Result(); err != nil || exists != 1 {
		t.Fatalf("source EXISTS after NOAUTH = %d, err=%v; want 1", exists, err)
	}

	if err := source.Client.Do(
		ctx,
		"MIGRATE", host, port, "migrate:auth", 0, 5000, "AUTH", "secret",
	).Err(); err != nil {
		t.Fatalf("MIGRATE AUTH: %v", err)
	}
	if err := source.Client.Do(
		ctx,
		"MIGRATE", host, port, "migrate:auth2", 0, 5000, "AUTH2", "default", "secret",
	).Err(); err != nil {
		t.Fatalf("MIGRATE AUTH2: %v", err)
	}
	if err := target.Client.Do(ctx, "AUTH", "secret").Err(); err != nil {
		t.Fatalf("target test client AUTH: %v", err)
	}
	for _, key := range []string{"migrate:auth", "migrate:auth2"} {
		if err := target.Client.Get(ctx, key).Err(); err != nil {
			t.Fatalf("target GET %s: %v", key, err)
		}
	}
}

func TestMigrateAudit_HyperLogLog(t *testing.T) {
	source := StartIsolatedServer(t)
	target := StartIsolatedServer(t)
	ctx := t.Context()
	host, port := migrateAuditHostPort(t, target.Addr)

	if err := source.Client.Do(ctx, "PFADD", "migrate:hll", "a", "b", "c").Err(); err != nil {
		t.Fatalf("PFADD: %v", err)
	}
	if err := source.Client.Do(
		ctx,
		"MIGRATE", host, port, "migrate:hll", 0, 5000,
	).Err(); err != nil {
		t.Fatalf("MIGRATE HLL: %v", err)
	}
	count, err := target.Client.Do(ctx, "PFCOUNT", "migrate:hll").Int64()
	if err != nil || count != 3 {
		t.Fatalf("target PFCOUNT = %d, err=%v; want 3", count, err)
	}
}

func TestMigrateAudit_SourceWriterWaitsForTransfer(t *testing.T) {
	source := StartIsolatedServer(t)
	ctx := t.Context()
	if err := source.Client.Set(ctx, "migrate:atomic", "old", 0).Err(); err != nil {
		t.Fatalf("SET: %v", err)
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer listener.Close()
	received := make(chan struct{})
	release := make(chan struct{})
	targetDone := make(chan error, 1)
	go func() {
		conn, acceptErr := listener.Accept()
		if acceptErr != nil {
			targetDone <- acceptErr
			return
		}
		defer conn.Close()
		reader := bufio.NewReader(conn)
		for {
			resp, readErr := proto.ReadRESP(reader)
			if readErr != nil {
				targetDone <- readErr
				return
			}
			command := resp
			if command == nil || len(command.Args) == 0 {
				targetDone <- fmt.Errorf("unexpected target response: %#v", resp)
				return
			}
			if strings.EqualFold(string(command.Args[0]), "RESTORE") {
				close(received)
				<-release
				_, writeErr := conn.Write([]byte("+OK\r\n"))
				targetDone <- writeErr
				return
			}
			if _, writeErr := conn.Write([]byte("+OK\r\n")); writeErr != nil {
				targetDone <- writeErr
				return
			}
		}
	}()

	host, port := migrateAuditHostPort(t, listener.Addr().String())
	migrateDone := make(chan error, 1)
	go func() {
		migrateDone <- source.Client.Do(
			ctx,
			"MIGRATE", host, port, "migrate:atomic", 0, 5000,
		).Err()
	}()
	select {
	case <-received:
	case <-time.After(5 * time.Second):
		t.Fatal("target did not receive RESTORE")
	}

	setStarted := make(chan struct{})
	setDone := make(chan error, 1)
	go func() {
		close(setStarted)
		setDone <- source.Client.Set(ctx, "migrate:atomic", "new", 0).Err()
	}()
	<-setStarted
	var setErr error
	completedBeforeRelease := false
	select {
	case setErr = <-setDone:
		completedBeforeRelease = true
	case <-time.After(500 * time.Millisecond):
	}
	close(release)
	if err := <-migrateDone; err != nil {
		t.Fatalf("MIGRATE: %v", err)
	}
	if !completedBeforeRelease {
		setErr = <-setDone
	}
	if setErr != nil {
		t.Fatalf("concurrent SET: %v", setErr)
	}
	if err := <-targetDone; err != nil {
		t.Fatalf("fake target: %v", err)
	}
	if completedBeforeRelease {
		t.Fatal("source SET completed while MIGRATE was waiting for RESTORE; transfer was not atomic")
	}
	value, err := source.Client.Get(ctx, "migrate:atomic").Result()
	if err != nil || value != "new" {
		t.Fatalf("source value = %q, err=%v; want post-MIGRATE value new", value, err)
	}
}

func TestMigrateAudit_ReplicaDeleteDrainsImmediately(t *testing.T) {
	if testing.Short() {
		t.Skip("replication integration test")
	}
	master, slave, cleanup := setupMasterSlaveServer(t)
	defer cleanup()
	target := StartIsolatedServer(t)
	ctx := t.Context()
	host, port := migrateAuditHostPort(t, target.Addr)

	if err := master.Set(ctx, "migrate:replica", "value", 0).Err(); err != nil {
		t.Fatalf("master SET: %v", err)
	}
	if !testutil.Poll(ctx, 10*time.Second, func() bool {
		return slave.Get(ctx, "migrate:replica").Err() == nil
	}) {
		t.Fatal("initial key did not reach replica")
	}
	if err := master.Do(
		ctx,
		"MIGRATE", host, port, "migrate:replica", 0, 5000,
	).Err(); err != nil {
		t.Fatalf("MIGRATE: %v", err)
	}
	if !testutil.Poll(ctx, 2*time.Second, func() bool {
		exists, err := slave.Exists(ctx, "migrate:replica").Result()
		return err == nil && exists == 0
	}) {
		t.Fatal("replica retained source key after MIGRATE without a subsequent master write")
	}
	if err := target.Client.Get(ctx, "migrate:replica").Err(); err != nil {
		t.Fatalf("target GET: %v", err)
	}
}
