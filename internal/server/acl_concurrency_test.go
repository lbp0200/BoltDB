package server

import (
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"sync"
	"testing"

	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/lbp0200/BoltDB/internal/store"
)

// TestACLConcurrentMutationAndAccess 在 -race 下并发混合 ACL 变更/认证/读写/订阅/
// SAVE/LOAD，覆盖注册表快照原子切换、连接级快路径缓存失效与逐订阅复核的数据竞争。
// 随机规则产生的 NOPERM/NOAUTH/unknown 等为预期错误；任何 panic/race 由测试框架捕获。
func TestACLConcurrentMutationAndAccess(t *testing.T) {
	t.Parallel()
	aclFile := filepath.Join(t.TempDir(), "users.acl")
	h := newACLTestHandler(t, aclFile, nil)
	defer h.Db.Close()
	h.PubSub = store.NewPubSubManager()

	admin := &connState{clientInfo: &ClientInfo{ID: 1, Addr: "127.0.0.1:1"}}
	// 风暴前建立稳定受限用户，风暴后校验其权限仍可确定性评估。
	if resp := aclTestExec(t, h, admin, "ACL", "SETUSER", "stable", "on", ">pw", "+get", "~ok:*"); !aclTestOK(resp) {
		t.Fatalf("setup stable user: %#v", resp)
	}

	const goroutines = 8
	const iterations = 150
	var wg sync.WaitGroup
	for g := range goroutines {
		wg.Go(func() {
			rng := rand.New(rand.NewPCG(uint64(g)+1, uint64(g)+7))
			state := &connState{clientInfo: &ClientInfo{ID: int64(100 + g), Addr: fmt.Sprintf("127.0.0.1:%d", 100+g)}}
			for range iterations {
				user := fmt.Sprintf("u%d", rng.IntN(4))
				switch rng.IntN(10) {
				case 0:
					aclTestExec(t, h, state, "ACL", "SETUSER", user, "on", ">pw", "+get", "+set", "~k:*", "&ch:*")
				case 1:
					aclTestExec(t, h, state, "ACL", "SETUSER", user, "off", "-@all")
				case 2:
					aclTestExec(t, h, state, "ACL", "DELUSER", user)
				case 3:
					aclTestExec(t, h, state, "ACL", "GETUSER", user)
					aclTestExec(t, h, state, "ACL", "LIST")
					aclTestExec(t, h, state, "ACL", "WHOAMI")
				case 4:
					aclTestExec(t, h, state, "AUTH", user, "pw")
				case 5:
					aclTestExec(t, h, state, "SET", fmt.Sprintf("k:%d", rng.IntN(8)), "v")
					aclTestExec(t, h, state, "GET", fmt.Sprintf("k:%d", rng.IntN(8)))
				case 6:
					aclTestExec(t, h, state, "SUBSCRIBE", fmt.Sprintf("ch:%d", rng.IntN(3)))
				case 7:
					aclTestExec(t, h, state, "PUBLISH", fmt.Sprintf("ch:%d", rng.IntN(3)), "msg")
					aclTestExec(t, h, state, "UNSUBSCRIBE")
				case 8:
					aclTestExec(t, h, state, "ACL", "SAVE")
				case 9:
					aclTestExec(t, h, state, "ACL", "LOAD")
				}
			}
		})
	}
	wg.Wait()

	// 风暴后 default 必须仍在且可鉴权；stable 用户权限确定性可评估。
	if u := h.ensureACL().GetUser("default"); u == nil {
		t.Fatal("default user lost after concurrent storm")
	}
	stable := aclTestAuth(t, h, "stable", "pw")
	resp := aclTestExec(t, h, stable, "GET", "ok:1")
	if _, isErr := resp.(*proto.Error); isErr {
		t.Fatalf("stable GET ok:1 should be allowed after storm: %#v", resp)
	}
	aclTestErrContains(t, aclTestExec(t, h, stable, "SET", "ok:1", "v"), "no permissions to run the 'set' command")
}
