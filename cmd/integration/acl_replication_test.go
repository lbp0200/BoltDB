package integration

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/lbp0200/BoltDB/internal/backup"
	"github.com/lbp0200/BoltDB/internal/replication"
	"github.com/lbp0200/BoltDB/internal/server"
	"github.com/lbp0200/BoltDB/internal/store"
	"github.com/lbp0200/BoltDB/internal/testutil"
	"github.com/redis/go-redis/v9"
)

// aclReplEnv 是主从 ACL 集成矩阵的环境：两台隔离实例 + 各自客户端/Handler。
type aclReplEnv struct {
	masterClient   *redis.Client
	replicaClient  *redis.Client
	masterHandler  *server.Handler
	replicaHandler *server.Handler
	masterRepl     *replication.ReplicationManager
	replicaRepl    *replication.ReplicationManager
	masterAddr     string
}

// setupACLReplication 建立主从隔离实例。masterUsers 为 master 启动 inline ACL 用户
// （空则默认 default on nopass）。replicaUser/replicaPass 设置从节点 masteruser/masterauth。
// 不自动启动复制——调用方决定何时 REPLICAOF/StartSlaveReplication，以便测试运行时配置。
func setupACLReplication(t *testing.T, masterUsers []string, replicaUser, replicaPass string) *aclReplEnv {
	t.Helper()
	ctx := t.Context()

	masterPath := t.TempDir()
	masterDB, err := store.NewBotreonStore(masterPath)
	if err != nil {
		t.Fatalf("master store: %v", err)
	}
	// 始终内置 admin 用户供测试管理连接（default off 场景下仍可 SET/ACL SETUSER）。
	inline := append([]string{"user admin on >adminpw +@all ~* &*"}, masterUsers...)
	masterRepl := replication.NewReplicationManager(masterDB)
	masterHandler := &server.Handler{
		Db:             masterDB,
		Ctx:            context.Background(),
		Replication:    masterRepl,
		Backup:         backup.NewBackupManager(masterDB, masterPath+"/backup"),
		PubSub:         store.NewPubSubManager(),
		ACLInlineUsers: inline,
	}
	masterListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		masterDB.Close()
		t.Fatalf("master listen: %v", err)
	}
	go func() { _ = masterHandler.ServeTCP(masterListener) }()

	replicaPath := t.TempDir()
	replicaDB, err := store.NewBotreonStore(replicaPath)
	if err != nil {
		masterListener.Close()
		masterDB.Close()
		t.Fatalf("replica store: %v", err)
	}
	replicaRepl := replication.NewReplicationManager(replicaDB)
	replicaRepl.SetMasterAuth(replicaUser, replicaPass)
	replicaHandler := &server.Handler{
		Db:          replicaDB,
		Ctx:         context.Background(),
		Replication: replicaRepl,
		Backup:      backup.NewBackupManager(replicaDB, replicaPath+"/backup"),
		PubSub:      store.NewPubSubManager(),
	}
	replicaListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		masterListener.Close()
		masterDB.Close()
		replicaDB.Close()
		t.Fatalf("replica listen: %v", err)
	}
	go func() { _ = replicaHandler.ServeTCP(replicaListener) }()

	masterAddr := masterListener.Addr().String()
	masterClient := redis.NewClient(&redis.Options{Addr: masterAddr, Username: "admin", Password: "adminpw"})
	replicaClient := redis.NewClient(&redis.Options{Addr: replicaListener.Addr().String()})
	if err := masterClient.Ping(ctx).Err(); err != nil {
		t.Fatalf("master ping: %v", err)
	}
	if err := replicaClient.Ping(ctx).Err(); err != nil {
		t.Fatalf("replica ping: %v", err)
	}

	t.Cleanup(func() {
		_ = replicaClient.Do(ctx, "REPLICAOF", "NO", "ONE").Err()
		replication.StopSlaveReplication(replicaRepl)
		replicaClient.Close()
		masterClient.Close()
		replicaListener.Close()
		masterListener.Close()
		// 与 setupSoakReplication 一致：不调 handler.Shutdown（主节点复制 feed
		// goroutine 会使 Shutdown 等待）；关 listener + DB.Close 释放资源。
		replicaDB.Close()
		masterDB.Close()
	})

	return &aclReplEnv{
		masterClient:   masterClient,
		replicaClient:  replicaClient,
		masterHandler:  masterHandler,
		replicaHandler: replicaHandler,
		masterRepl:     masterRepl,
		replicaRepl:    replicaRepl,
		masterAddr:     masterAddr,
	}
}

// startReplication 通过 REPLICAOF 命令启动从节点复制（走真实 dispatch 路径）。
func (e *aclReplEnv) startReplication(t *testing.T) {
	t.Helper()
	host, port, _ := strings.Cut(e.masterAddr, ":")
	if err := e.replicaClient.Do(t.Context(), "REPLICAOF", host, port).Err(); err != nil {
		t.Fatalf("REPLICAOF: %v", err)
	}
}

// waitPropagated 写入 master 键并轮询 replica 可见（复制建立 + 传播成功）。
func (e *aclReplEnv) waitPropagated(t *testing.T, key, val string) bool {
	t.Helper()
	ctx := t.Context()
	if err := e.masterClient.Set(ctx, key, val, 0).Err(); err != nil {
		t.Fatalf("master SET %s: %v", key, err)
	}
	return testutil.Poll(ctx, 8*time.Second, func() bool {
		got, err := e.replicaClient.Get(ctx, key).Result()
		return err == nil && got == val
	})
}

// replicaUserRules 是复制专用用户的最小权限集（握手 PING/REPLCONF/PSYNC/SYNC）。
var replicaUserRules = []string{
	"user default off",
	"user replica on >replpw +ping +replconf +psync +sync",
}

func TestACLReplicationDefaultNoPass(t *testing.T) {
	t.Parallel()
	e := setupACLReplication(t, nil, "", "")
	e.startReplication(t)
	if !e.waitPropagated(t, "aclrepl:nopass", "v1") {
		t.Fatal("default nopass replication did not propagate (backward compat broken)")
	}
}

func TestACLReplicationDedicatedUser(t *testing.T) {
	t.Parallel()
	e := setupACLReplication(t, replicaUserRules, "replica", "replpw")
	e.startReplication(t)
	if !e.waitPropagated(t, "aclrepl:dedicated", "v2") {
		t.Fatal("dedicated replica user replication did not propagate")
	}
}

func TestACLReplicationWrongPassword(t *testing.T) {
	t.Parallel()
	e := setupACLReplication(t, replicaUserRules, "replica", "wrongpw")
	e.startReplication(t)
	// 错误口令：握手 AUTH 失败，复制不应建立。
	if e.waitPropagated(t, "aclrepl:wrongpw", "v3") {
		t.Fatal("wrong password replication unexpectedly propagated")
	}
	if n := e.masterRepl.GetSlaveCount(); n != 0 {
		t.Fatalf("master connected_slaves = %d, want 0 for wrong password", n)
	}
}

func TestACLReplicationDisabledUser(t *testing.T) {
	t.Parallel()
	users := []string{
		"user default off",
		"user replica off >replpw +ping +replconf +psync +sync",
	}
	e := setupACLReplication(t, users, "replica", "replpw")
	e.startReplication(t)
	if e.waitPropagated(t, "aclrepl:disabled", "v4") {
		t.Fatal("disabled replica user replication unexpectedly propagated")
	}
	if n := e.masterRepl.GetSlaveCount(); n != 0 {
		t.Fatalf("master connected_slaves = %d, want 0 for disabled user", n)
	}
}

func TestACLReplicationMissingPermission(t *testing.T) {
	t.Parallel()
	users := []string{
		"user default off",
		"user replica on >replpw +ping +replconf", // 缺 +psync
	}
	e := setupACLReplication(t, users, "replica", "replpw")
	e.startReplication(t)
	if e.waitPropagated(t, "aclrepl:noperm", "v5") {
		t.Fatal("replica user without +psync unexpectedly propagated")
	}
	if n := e.masterRepl.GetSlaveCount(); n != 0 {
		t.Fatalf("master connected_slaves = %d, want 0 for missing +psync", n)
	}
}

func TestACLReplicationRuntimeConfigSet(t *testing.T) {
	t.Parallel()
	// 从节点先无 masterauth，运行时 CONFIG SET 后再 REPLICAOF。
	e := setupACLReplication(t, replicaUserRules, "", "")
	ctx := t.Context()
	if err := e.replicaClient.Do(ctx, "CONFIG", "SET", "masteruser", "replica").Err(); err != nil {
		t.Fatalf("CONFIG SET masteruser: %v", err)
	}
	if err := e.replicaClient.Do(ctx, "CONFIG", "SET", "masterauth", "replpw").Err(); err != nil {
		t.Fatalf("CONFIG SET masterauth: %v", err)
	}
	e.startReplication(t)
	if !e.waitPropagated(t, "aclrepl:runtime", "v6") {
		t.Fatal("runtime CONFIG SET masteruser/masterauth replication did not propagate")
	}
}

func TestACLReplicationPasswordRotation(t *testing.T) {
	t.Parallel()
	e := setupACLReplication(t, replicaUserRules, "replica", "replpw")
	e.startReplication(t)
	if !e.waitPropagated(t, "aclrepl:rotate:before", "v7") {
		t.Fatal("initial replication did not propagate")
	}
	ctx := t.Context()
	// master 轮换 replica 用户口令；从节点更新 masterauth 并重连。
	if err := e.masterClient.Do(ctx, "ACL", "SETUSER", "replica", ">newpw").Err(); err != nil {
		t.Fatalf("master password rotation: %v", err)
	}
	if err := e.replicaClient.Do(ctx, "CONFIG", "SET", "masterauth", "newpw").Err(); err != nil {
		t.Fatalf("replica CONFIG SET masterauth: %v", err)
	}
	if err := e.replicaClient.Do(ctx, "REPLICAOF", "NO", "ONE").Err(); err != nil {
		t.Fatalf("REPLICAOF NO ONE: %v", err)
	}
	e.startReplication(t)
	if !e.waitPropagated(t, "aclrepl:rotate:after", "v8") {
		t.Fatal("replication after password rotation did not propagate")
	}
}
