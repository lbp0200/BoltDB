package integration

import (
	"testing"
	"time"

	"github.com/lbp0200/BoltDB/internal/testutil"
)

// TestVectorReplication 验证 Vector Set 写命令（VADD/VSETATTR/VREM）经复制传播到 replica。
func TestVectorReplication(t *testing.T) {
	t.Parallel()
	e := setupACLReplication(t, nil, "", "")
	e.startReplication(t)
	ctx := t.Context()

	// 主节点 VADD + VSETATTR。
	if err := e.masterClient.Do(ctx, "VADD", "vk", "VALUES", "3", "0.1", "0.2", "0.3", "e1").Err(); err != nil {
		t.Fatalf("master VADD e1: %v", err)
	}
	if err := e.masterClient.Do(ctx, "VADD", "vk", "VALUES", "3", "0.4", "0.5", "0.6", "e2").Err(); err != nil {
		t.Fatalf("master VADD e2: %v", err)
	}
	if err := e.masterClient.Do(ctx, "VSETATTR", "vk", "e1", `{"tag":"a"}`).Err(); err != nil {
		t.Fatalf("master VSETATTR: %v", err)
	}

	// replica 应可见元素、维度、属性。
	ok := testutil.Poll(ctx, 8*time.Second, func() bool {
		n, err := e.replicaClient.Do(ctx, "VCARD", "vk").Int64()
		return err == nil && n == 2
	})
	if !ok {
		t.Fatal("replica VCARD != 2 after VADD propagation")
	}
	if n, err := e.replicaClient.Do(ctx, "VDIM", "vk").Int64(); err != nil || n != 3 {
		t.Fatalf("replica VDIM = %d, %v, want 3", n, err)
	}
	if attr, err := e.replicaClient.Do(ctx, "VGETATTR", "vk", "e1").Text(); err != nil || attr != `{"tag":"a"}` {
		t.Fatalf("replica VGETATTR = %q, %v", attr, err)
	}

	// replica 上 VSIM 检索一致（相同向量 score=1）。
	vals, err := e.replicaClient.Do(ctx, "VSIM", "vk", "VALUES", "3", "0.1", "0.2", "0.3", "WITHSCORES").StringSlice()
	if err != nil || len(vals) == 0 {
		t.Fatalf("replica VSIM = %v, %v", vals, err)
	}

	// 主节点 VREM → replica 同步删除。
	if err := e.masterClient.Do(ctx, "VREM", "vk", "e2").Err(); err != nil {
		t.Fatalf("master VREM: %v", err)
	}
	ok = testutil.Poll(ctx, 8*time.Second, func() bool {
		n, err := e.replicaClient.Do(ctx, "VCARD", "vk").Int64()
		return err == nil && n == 1
	})
	if !ok {
		t.Fatal("replica VCARD != 1 after VREM propagation")
	}
}
