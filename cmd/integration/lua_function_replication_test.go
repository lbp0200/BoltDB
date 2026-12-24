package integration

import (
	"testing"
	"time"

	"github.com/lbp0200/BoltDB/internal/testutil"
)

// TestLuaFunctionReplication 验证 FCALL 的 effects replication：
// 库函数内 redis.call 的写命令效果复制到 replica。
func TestLuaFunctionReplication(t *testing.T) {
	t.Parallel()
	e := setupACLReplication(t, nil, "", "")
	e.startReplication(t)
	ctx := t.Context()

	// master 加载库 + FCALL 写函数。
	lib := "#!lua name=replib\nredis.register_function(\"setf\", function(keys,args) return redis.call(\"SET\",keys[1],args[1]) end)"
	if err := e.masterClient.Do(ctx, "FUNCTION", "LOAD", lib).Err(); err != nil {
		t.Fatalf("FUNCTION LOAD: %v", err)
	}
	if err := e.masterClient.Do(ctx, "FCALL", "setf", "1", "fk", "fv1").Err(); err != nil {
		t.Fatalf("FCALL setf: %v", err)
	}

	// replica 应可见写效果。
	ok := testutil.Poll(ctx, 8*time.Second, func() bool {
		v, err := e.replicaClient.Do(ctx, "GET", "fk").Text()
		return err == nil && v == "fv1"
	})
	if !ok {
		t.Fatal("replica GET fk != fv1 (FCALL effects replication failed)")
	}
}
