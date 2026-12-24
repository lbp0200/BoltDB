package integration

import (
	"testing"
	"time"

	"github.com/lbp0200/BoltDB/internal/testutil"
)

// TestLuaEvalReplication 验证 EVAL 的 effects replication：
// 脚本内 redis.call 的写命令效果复制到 replica（非脚本逐字复制）。
func TestLuaEvalReplication(t *testing.T) {
	t.Parallel()
	e := setupACLReplication(t, nil, "", "")
	e.startReplication(t)
	ctx := t.Context()

	// EVAL 写命令（SET + RPUSH）。
	if err := e.masterClient.Do(ctx, "EVAL", `return redis.call("SET",KEYS[1],ARGV[1])`, "1", "ek", "ev1").Err(); err != nil {
		t.Fatalf("EVAL SET: %v", err)
	}
	if err := e.masterClient.Do(ctx, "EVAL",
		`for i=1,3 do redis.call("RPUSH",KEYS[1],i) end return redis.call("LLEN",KEYS[1])`, "1", "elist").Err(); err != nil {
		t.Fatalf("EVAL RPUSH: %v", err)
	}

	// replica 应可见 SET 效果（effects replication）。
	ok := testutil.Poll(ctx, 8*time.Second, func() bool {
		v, err := e.replicaClient.Do(ctx, "GET", "ek").Text()
		return err == nil && v == "ev1"
	})
	if !ok {
		t.Fatal("replica GET ek != ev1 (effects replication failed)")
	}

	// replica 应可见 RPUSH 效果。
	ok = testutil.Poll(ctx, 8*time.Second, func() bool {
		n, err := e.replicaClient.Do(ctx, "LLEN", "elist").Int64()
		return err == nil && n == 3
	})
	if !ok {
		t.Fatal("replica LLEN elist != 3 (effects replication failed)")
	}
}
