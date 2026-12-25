package integration

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/lbp0200/BoltDB/internal/testutil"
	"github.com/zeebo/assert"
)

// TestMaxmemoryEvictionReplicaPropagation 对齐 Redis 8.2.1 实测：主节点启用
// allkeys-lru 淘汰删除的 key 必须以 DEL 传播到副本（副本 key 集与主节点一致，
// 且副本自身 evicted_keys 不递增）。
func TestMaxmemoryEvictionReplicaPropagation(t *testing.T) {
	master, slave, cleanup := setupMasterSlaveServer(t)
	defer cleanup()
	ctx := t.Context()

	// 主节点写入 20 个 100KB key，等待同步到副本。
	val := strings.Repeat("x", 100*1024)
	for i := range 20 {
		assert.NoError(t, master.Set(ctx, fmt.Sprintf("evk:%02d", i), val, 0).Err())
	}
	waitKeysSynced := func() (ms, ss []string) {
		var gotM, gotS []string
		ok := testutil.Poll(ctx, 5*time.Second, func() bool {
			mk, err1 := master.Keys(ctx, "evk:*").Result()
			sk, err2 := slave.Keys(ctx, "evk:*").Result()
			if err1 != nil || err2 != nil || len(mk) != len(sk) || len(mk) == 0 {
				return false
			}
			sort.Strings(mk)
			sort.Strings(sk)
			gotM, gotS = mk, sk
			return true
		})
		assert.True(t, ok)
		return gotM, gotS
	}
	ms, ss := waitKeysSynced()
	assert.Equal(t, 20, len(ms))
	assert.Equal(t, 20, len(ss))

	// 设置 allkeys-lru 并将 maxmemory 压到当前用量以下 → 触发淘汰。
	assert.NoError(t, master.Do(ctx, "CONFIG", "SET", "maxmemory-policy", "allkeys-lru").Err())
	info, err := master.Info(ctx, "memory").Result()
	assert.NoError(t, err)
	used := int64(0)
	for line := range strings.SplitSeq(info, "\n") {
		if rest, ok := strings.CutPrefix(strings.TrimSpace(line), "used_memory:"); ok {
			n, perr := strconv.ParseInt(rest, 10, 64)
			assert.NoError(t, perr)
			used = n
		}
	}
	assert.True(t, used > 1024*1024)
	limit := used - 500*1024
	assert.NoError(t, master.Do(ctx, "CONFIG", "SET", "maxmemory", strconv.FormatInt(limit, 10)).Err())
	defer func() {
		_ = master.Do(ctx, "CONFIG", "SET", "maxmemory", "0").Err()
		_ = master.Do(ctx, "CONFIG", "SET", "maxmemory-policy", "noeviction").Err()
	}()

	statsM, err := master.Info(ctx, "stats").Result()
	assert.NoError(t, err)
	evictedM, err := strconv.ParseInt(saveIntegrationInfoField(t, statsM, "evicted_keys"), 10, 64)
	assert.NoError(t, err)
	assert.True(t, evictedM > 0)

	// 主节点至少淘汰一个 key（主节点 evicted_keys > 0）；等待副本应用 DEL 后
	// key 集一致且副本未自行淘汰。
	ok := testutil.Poll(ctx, 5*time.Second, func() bool {
		mk, err1 := master.Keys(ctx, "evk:*").Result()
		sk, err2 := slave.Keys(ctx, "evk:*").Result()
		if err1 != nil || err2 != nil || len(mk) != len(sk) || len(mk) >= 20 {
			return false
		}
		sort.Strings(mk)
		sort.Strings(sk)
		for i := range mk {
			if mk[i] != sk[i] {
				return false
			}
		}
		return true
	})
	assert.True(t, ok)
	ss2, err := slave.Info(ctx, "stats").Result()
	assert.NoError(t, err)
	assert.True(t, strings.Contains(ss2, "evicted_keys:0"))
}
