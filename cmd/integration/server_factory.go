package integration

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/lbp0200/BoltDB/internal/replication"
	"github.com/lbp0200/BoltDB/internal/server"
	"github.com/lbp0200/BoltDB/internal/store"
	"github.com/redis/go-redis/v9"
)

// testingTB is an alias for testing.TB
type testingTB = testing.TB

// IsolatedServer wraps a single BoltDB server for integration testing.
// Each server has its own DB, listener, and Redis client — no shared state.
type IsolatedServer struct {
	Addr    string
	Client  *redis.Client
	DB      *store.BotreonStore
	Handler *server.Handler

	listener net.Listener
	cleanup  func()
}

// IsolatedServerOptions 可选启动依赖；必须在监听 goroutine 启动前注入，
// 避免测试启动后再修改 Handler 字段产生数据竞争。
type IsolatedServerOptions struct {
	// NewReplicationManager 为复制相关集成测试注入管理器（与 server 使用同一 DB）。
	NewReplicationManager func(*store.BotreonStore) *replication.ReplicationManager
}

// StartIsolatedServer creates a fresh BoltDB server at a random port on t.TempDir().
// The server is cleaned up via t.Cleanup when the test finishes.
func StartIsolatedServer(tb testingTB) *IsolatedServer {
	tb.Helper()
	return StartIsolatedServerWithOptions(tb, IsolatedServerOptions{})
}

// StartIsolatedServerWithOptions creates an isolated server with pre-listen dependencies.
func StartIsolatedServerWithOptions(tb testingTB, opts IsolatedServerOptions) *IsolatedServer {
	tb.Helper()

	db, err := store.NewBotreonStore(tb.TempDir())
	if err != nil {
		tb.Fatalf("NewBotreonStore: %v", err)
	}

	h := &server.Handler{
		Db:     db,
		Ctx:    context.Background(),
		PubSub: store.NewPubSubManager(),
	}
	if opts.NewReplicationManager != nil {
		h.Replication = opts.NewReplicationManager(db)
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = db.Close()
		tb.Fatalf("listen: %v", err)
	}

	go func() { _ = h.ServeTCP(listener) }()

	addr := listener.Addr().String()
	client := redis.NewClient(&redis.Options{
		Addr:        addr,
		DialTimeout: 5 * time.Second,
	})

	pingCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := client.Ping(pingCtx).Err(); err != nil {
		_ = listener.Close()
		_ = client.Close()
		_ = db.Close()
		tb.Fatalf("server not ready: %v", err)
	}

	srv := &IsolatedServer{
		Addr:     addr,
		Client:   client,
		DB:       db,
		Handler:  h,
		listener: listener,
	}

	srv.cleanup = func() {
		_ = listener.Close()
		h.Shutdown()
		_ = client.Close()
		_ = db.Close()
	}

	tb.Cleanup(srv.cleanup)
	return srv
}
