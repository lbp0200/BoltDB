package store

// set_audit_fixes_test.go — set 审核报告（docs/audits/set-code-audit-2026-12-21.md）
// 修复项的 store 层回归守卫（SET-01 ~ SET-24）。

import (
	"errors"
	"sort"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/zeebo/assert"
)

// expireSetAnchorNow 将 set 的 count 锚键立即置为过期（TYPE_ 与成员键残留），
// 用于构造「TYPE_ 残留但锚键过期」的死键场景（SET-02 判活守卫）。
func expireSetAnchorNow(t *testing.T, s *BotreonStore, key string) {
	t.Helper()
	err := s.retryUpdate(func(txn *badger.Txn) error {
		item, err := txn.Get(setCountKeyBytes(key))
		if err != nil {
			return err
		}
		val, err := item.ValueCopy(nil)
		if err != nil {
			return err
		}
		e := badger.NewEntry(setCountKeyBytes(key), val)
		e.ExpiresAt = uint64(time.Now().Unix()) - 1
		return txn.SetEntry(e)
	}, 30)
	assert.NoError(t, err)
}

func sortedStrings(in []string) []string {
	out := append([]string{}, in...)
	sort.Strings(out)
	return out
}

// TestSetAudit_KeySpaceIsolation 守卫 SET-01：长度定界键空间
// SET|<len(key)>|<key>|m|<member> / |c 下嵌套键互不污染，DEL/RENAME/成员冒号安全。
func TestSetAudit_KeySpaceIsolation(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	_, err := s.SAdd("a", "b")
	assert.NoError(t, err)
	_, err = s.SAdd("a:member", "count")
	assert.NoError(t, err)
	members, err := s.SMembers("a")
	assert.NoError(t, err)
	assert.Equal(t, []string{"b"}, members)
	members, err = s.SMembers("a:member")
	assert.NoError(t, err)
	assert.Equal(t, []string{"count"}, members)
	n, err := s.SCard("a")
	assert.NoError(t, err)
	assert.Equal(t, uint64(1), n)

	// DEL a 不得摧毁 a:sub
	_, err = s.SAdd("a:sub", "y")
	assert.NoError(t, err)
	_, err = s.Del("a")
	assert.NoError(t, err)
	exists, err := s.Exists("a:sub")
	assert.NoError(t, err)
	assert.True(t, exists)
	members, err = s.SMembers("a:sub")
	assert.NoError(t, err)
	assert.Equal(t, []string{"y"}, members)

	// RENAME 不误伤嵌套键
	_, err = s.SAdd("r", "x")
	assert.NoError(t, err)
	_, err = s.SAdd("r:sub", "y")
	assert.NoError(t, err)
	assert.NoError(t, s.Rename("r", "r2"))
	members, err = s.SMembers("r:sub")
	assert.NoError(t, err)
	assert.Equal(t, []string{"y"}, members)
	members, err = s.SMembers("r2")
	assert.NoError(t, err)
	assert.Equal(t, []string{"x"}, members)

	// 成员名可含冒号
	_, err = s.SAdd("m", "a:1", "a:2", "b")
	assert.NoError(t, err)
	ok, err := s.SIsMember("m", "a:1")
	assert.NoError(t, err)
	assert.True(t, ok)
	n, err = s.SCard("m")
	assert.NoError(t, err)
	assert.Equal(t, uint64(3), n)
	assert.NoError(t, s.Check())
}

// TestSetAudit_DeadKeyReadsEmpty 守卫 SET-02：锚键过期后（TYPE_ 残留）所有
// set 读/写命令都把键当作不存在（不返回幽灵成员、不复活旧成员）。
func TestSetAudit_DeadKeyReadsEmpty(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	keys := []string{"d1", "d2", "d3", "d4", "d5", "d6", "d7", "d8", "d9", "d10", "d11", "d12"}
	for _, k := range keys {
		_, err := s.SAdd(k, "a", "b")
		assert.NoError(t, err)
		expireSetAnchorNow(t, s, k)
	}

	members, err := s.SMembers("d1")
	assert.NoError(t, err)
	assert.Equal(t, 0, len(members))
	n, err := s.SCard("d2")
	assert.NoError(t, err)
	assert.Equal(t, uint64(0), n)
	ok, err := s.SIsMember("d3", "a")
	assert.NoError(t, err)
	assert.False(t, ok)
	_, found, err := s.SPop("d4")
	assert.NoError(t, err)
	assert.False(t, found)
	members, err = s.SPopN("d5", 2)
	assert.NoError(t, err)
	assert.Equal(t, 0, len(members))
	_, found, err = s.SRandMember("d6")
	assert.NoError(t, err)
	assert.False(t, found)
	members, err = s.SRandMemberN("d7", 2)
	assert.NoError(t, err)
	assert.Equal(t, 0, len(members))
	flags, err := s.SMIsMember("d8", "a")
	assert.NoError(t, err)
	assert.Equal(t, []int64{0}, flags)
	card, err := s.SInterCard("d9")
	assert.NoError(t, err)
	assert.Equal(t, int64(0), card)
	members, err = s.SInter("d10")
	assert.NoError(t, err)
	assert.Equal(t, 0, len(members))
	members, err = s.SUnion("d11")
	assert.NoError(t, err)
	assert.Equal(t, 0, len(members))
	moved, err := s.SMove("d12", "dst", "a")
	assert.NoError(t, err)
	assert.False(t, moved)

	// 过期死键写入：SADD 清扫残留后重建（只含新成员）
	added, err := s.SAdd("d1", "new")
	assert.NoError(t, err)
	assert.Equal(t, 1, added)
	members, err = s.SMembers("d1")
	assert.NoError(t, err)
	assert.Equal(t, []string{"new"}, members)
	assert.NoError(t, s.Check())
}

// TestSetAudit_WrongTypeAllCommands 守卫 SET-03：异类型键上所有 set 命令
// 返回 ErrWrongType（写命令不覆盖异类型数据，SMOVE 目标异类型亦拒）。
func TestSetAudit_WrongTypeAllCommands(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)
	assert.NoError(t, s.Set("str", "v"))

	type cmd struct {
		name string
		run  func() error
	}
	cmds := []cmd{
		{"SAdd", func() error { _, err := s.SAdd("str", "m"); return err }},
		{"SRem", func() error { _, err := s.SRem("str", "m"); return err }},
		{"SCard", func() error { _, err := s.SCard("str"); return err }},
		{"SIsMember", func() error { _, err := s.SIsMember("str", "m"); return err }},
		{"SMembers", func() error { _, err := s.SMembers("str"); return err }},
		{"SPop", func() error { _, _, err := s.SPop("str"); return err }},
		{"SPopN", func() error { _, err := s.SPopN("str", 1); return err }},
		{"SRandMember", func() error { _, _, err := s.SRandMember("str"); return err }},
		{"SRandMemberN", func() error { _, err := s.SRandMemberN("str", 1); return err }},
		{"SMove-source", func() error { _, err := s.SMove("str", "dst", "m"); return err }},
		{"SInter", func() error { _, err := s.SInter("str"); return err }},
		{"SUnion", func() error { _, err := s.SUnion("str"); return err }},
		{"SDiff", func() error { _, err := s.SDiff("str"); return err }},
		{"SInterStore", func() error { _, err := s.SInterStore("d", "str"); return err }},
		{"SUnionStore", func() error { _, err := s.SUnionStore("d", "str"); return err }},
		{"SDiffStore", func() error { _, err := s.SDiffStore("d", "str"); return err }},
		{"SMIsMember", func() error { _, err := s.SMIsMember("str", "m"); return err }},
		{"SInterCard", func() error { _, err := s.SInterCard("str"); return err }},
		{"SScan", func() error { _, err := s.SScan("str", 0, "", 10); return err }},
	}
	for _, c := range cmds {
		err := c.run()
		if !errors.Is(err, ErrWrongType) {
			t.Errorf("%s: got %v, want ErrWrongType", c.name, err)
		}
	}

	// SMOVE 源存在但成员不在源、目标异类型 → 仍报 WRONGTYPE（Redis 语义）
	_, err := s.SAdd("src", "a")
	assert.NoError(t, err)
	_, err = s.SMove("src", "str", "missing")
	if !errors.Is(err, ErrWrongType) {
		t.Errorf("SMove dst wrongtype: got %v, want ErrWrongType", err)
	}
	// 源不存在 + 目标异类型 → 0（不检查目标类型）
	moved, err := s.SMove("nope", "str", "a")
	assert.NoError(t, err)
	assert.False(t, moved)
	// 异类型未被覆盖
	got, err := s.Get("str")
	assert.NoError(t, err)
	assert.Equal(t, "v", got)
	typ, err := s.Type("str")
	assert.NoError(t, err)
	assert.Equal(t, "string", typ)
}

// TestSetAudit_EmptySetDeletesKey 守卫 SET-04：SREM/SPOP/SPOPN/SMOVE 弹空即删键。
func TestSetAudit_EmptySetDeletesKey(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	// SREM
	_, err := s.SAdd("k1", "a")
	assert.NoError(t, err)
	n, err := s.SRem("k1", "a")
	assert.NoError(t, err)
	assert.Equal(t, 1, n)
	exists, err := s.Exists("k1")
	assert.NoError(t, err)
	assert.False(t, exists)
	typ, err := s.Type("k1")
	assert.NoError(t, err)
	assert.Equal(t, "none", typ)

	// SPOP
	_, err = s.SAdd("k2", "a")
	assert.NoError(t, err)
	_, found, err := s.SPop("k2")
	assert.NoError(t, err)
	assert.True(t, found)
	exists, err = s.Exists("k2")
	assert.NoError(t, err)
	assert.False(t, exists)

	// SPOPN 超基数
	_, err = s.SAdd("k3", "a", "b")
	assert.NoError(t, err)
	members, err := s.SPopN("k3", 5)
	assert.NoError(t, err)
	assert.Equal(t, 2, len(members))
	exists, err = s.Exists("k3")
	assert.NoError(t, err)
	assert.False(t, exists)

	// SMOVE 源弹空
	_, err = s.SAdd("k4", "a")
	assert.NoError(t, err)
	moved, err := s.SMove("k4", "k4dst", "a")
	assert.NoError(t, err)
	assert.True(t, moved)
	exists, err = s.Exists("k4")
	assert.NoError(t, err)
	assert.False(t, exists)
	exists, err = s.Exists("k4dst")
	assert.NoError(t, err)
	assert.True(t, exists)

	// 弹空删键后 Check 无孤儿
	assert.NoError(t, s.Check())
}

// TestSetAudit_SMoveSemantics 守卫 SET-05/13：同键 SMOVE 不变、目标过期死键清扫、
// 源弹空删键、目标 TTL 保留。
func TestSetAudit_SMoveSemantics(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	_, err := s.SAdd("s", "a", "b")
	assert.NoError(t, err)
	// 同键：成员存在 → true 且不删成员
	moved, err := s.SMove("s", "s", "a")
	assert.NoError(t, err)
	assert.True(t, moved)
	members, err := s.SMembers("s")
	assert.NoError(t, err)
	assert.Equal(t, []string{"a", "b"}, sortedStrings(members))
	n, err := s.SCard("s")
	assert.NoError(t, err)
	assert.Equal(t, uint64(2), n)
	// 同键：成员不存在 → false
	moved, err = s.SMove("s", "s", "zz")
	assert.NoError(t, err)
	assert.False(t, moved)

	// 目标过期死键：清扫旧成员后新建
	_, err = s.SAdd("dead", "old1", "old2")
	assert.NoError(t, err)
	expireSetAnchorNow(t, s, "dead")
	moved, err = s.SMove("s", "dead", "a")
	assert.NoError(t, err)
	assert.True(t, moved)
	members, err = s.SMembers("dead")
	assert.NoError(t, err)
	assert.Equal(t, []string{"a"}, members)

	// 目标 TTL 保留、源 TTL 保留（未弹空）
	_, err = s.SAdd("ts", "x", "y")
	assert.NoError(t, err)
	ok, err := s.Expire("ts", 100)
	assert.NoError(t, err)
	assert.True(t, ok)
	_, err = s.SAdd("td", "old")
	assert.NoError(t, err)
	ok, err = s.Expire("td", 200)
	assert.NoError(t, err)
	assert.True(t, ok)
	moved, err = s.SMove("ts", "td", "x")
	assert.NoError(t, err)
	assert.True(t, moved)
	ttl, err := s.TTL("td")
	assert.NoError(t, err)
	assert.True(t, ttl > 0)
	ttl, err = s.TTL("ts")
	assert.NoError(t, err)
	assert.True(t, ttl > 0)

	// 目标已含成员：源删除、目标不变
	moved, err = s.SMove("ts", "td", "x")
	assert.NoError(t, err)
	assert.False(t, moved)
}

// TestSetAudit_StoreSemantics 守卫 SET-07/08/09：STORE 覆盖异类型 dest 清扫、
// 空结果删 dest、清除旧 TTL、zset dest rank cache 失效。
func TestSetAudit_StoreSemantics(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	// 空结果删 dest（且清 TTL）
	_, err := s.SAdd("a", "1")
	assert.NoError(t, err)
	_, err = s.SAdd("b", "2")
	assert.NoError(t, err)
	_, err = s.SAdd("d", "old")
	assert.NoError(t, err)
	ok, err := s.Expire("d", 200)
	assert.NoError(t, err)
	assert.True(t, ok)
	n, err := s.SInterStore("d", "a", "b")
	assert.NoError(t, err)
	assert.Equal(t, 0, n)
	exists, err := s.Exists("d")
	assert.NoError(t, err)
	assert.False(t, exists)
	typ, err := s.Type("d")
	assert.NoError(t, err)
	assert.Equal(t, "none", typ)
	ttl, err := s.TTL("d")
	assert.NoError(t, err)
	assert.Equal(t, int64(-2), ttl)

	// 覆盖异类型 dest（string / hash / list / zset）并清 TTL
	var members []string
	for _, kind := range []string{"string", "hash", "list", "zset"} {
		_, err = s.Del("dst")
		assert.NoError(t, err)
		switch kind {
		case "string":
			assert.NoError(t, s.Set("dst", "v"))
		case "hash":
			assert.NoError(t, s.HSet("dst", "f", "v"))
		case "list":
			_, err = s.RPush("dst", "e")
			assert.NoError(t, err)
		case "zset":
			assert.NoError(t, s.ZAdd("dst", []ZSetMember{{Score: 1, Member: "m"}}))
		}
		_, err = s.Expire("dst", 200)
		assert.NoError(t, err)
		n, err = s.SUnionStore("dst", "a")
		assert.NoError(t, err)
		assert.Equal(t, 1, n)
		typ, err = s.Type("dst")
		assert.NoError(t, err)
		assert.Equal(t, "set", typ)
		ttl, err = s.TTL("dst")
		assert.NoError(t, err)
		assert.Equal(t, int64(-1), ttl)
		members, err = s.SMembers("dst")
		assert.NoError(t, err)
		assert.Equal(t, []string{"1"}, members)
		if kind == "zset" {
			// 覆盖后旧 zset 成员不可见（类型已变为 set → WRONGTYPE）
			_, _, zerr := s.ZScore("dst", "m")
			assert.True(t, errors.Is(zerr, ErrWrongType))
		}
	}
	// 覆盖后无孤儿键
	assert.NoError(t, s.Check())

	// 结果非空覆盖旧 set dest：清除旧 TTL
	_, err = s.SAdd("x", "1", "2")
	assert.NoError(t, err)
	_, err = s.SAdd("y", "2", "3")
	assert.NoError(t, err)
	_, err = s.SAdd("out", "old")
	assert.NoError(t, err)
	_, err = s.Expire("out", 300)
	assert.NoError(t, err)
	n, err = s.SInterStore("out", "x", "y")
	assert.NoError(t, err)
	assert.Equal(t, 1, n)
	ttl, err = s.TTL("out")
	assert.NoError(t, err)
	assert.Equal(t, int64(-1), ttl)
	members, err = s.SMembers("out")
	assert.NoError(t, err)
	assert.Equal(t, []string{"2"}, members)

	// SDiffStore 基本
	n, err = s.SDiffStore("diff", "x", "y")
	assert.NoError(t, err)
	assert.Equal(t, 1, n)
	members, err = s.SMembers("diff")
	assert.NoError(t, err)
	assert.Equal(t, []string{"1"}, members)
}

// TestSetAudit_SPopSRandMemberSemantics 守卫 SET-06/10：空成员三态、正 count
// 不重复、负 count 可重复、负 count 超限报错。
func TestSetAudit_SPopSRandMemberSemantics(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	// 空串成员：SPOP 返回 found=true member=""
	_, err := s.SAdd("e", "")
	assert.NoError(t, err)
	member, found, err := s.SPop("e")
	assert.NoError(t, err)
	assert.True(t, found)
	assert.Equal(t, "", member)
	exists, err := s.Exists("e")
	assert.NoError(t, err)
	assert.False(t, exists)

	// 空串成员：SRANDMEMBER 返回 found=true member=""
	_, err = s.SAdd("e2", "")
	assert.NoError(t, err)
	member, found, err = s.SRandMember("e2")
	assert.NoError(t, err)
	assert.True(t, found)
	assert.Equal(t, "", member)

	// 正 count：不重复，超基数返回全部
	_, err = s.SAdd("s", "a", "b", "c")
	assert.NoError(t, err)
	members, err := s.SRandMemberN("s", 2)
	assert.NoError(t, err)
	assert.Equal(t, 2, len(members))
	seen := map[string]bool{}
	for _, m := range members {
		assert.False(t, seen[m])
		seen[m] = true
	}
	members, err = s.SRandMemberN("s", 10)
	assert.NoError(t, err)
	assert.Equal(t, 3, len(members))
	seen = map[string]bool{}
	for _, m := range members {
		assert.False(t, seen[m])
		seen[m] = true
	}

	// 负 count：可重复，长度 = |count|
	members, err = s.SRandMemberN("s", -5)
	assert.NoError(t, err)
	assert.Equal(t, 5, len(members))
	// 超限报错
	_, err = s.SRandMemberN("s", -(maxSRandMemberNegative + 1))
	assert.True(t, errors.Is(err, errSetRandMemberRange))
	// count 0 → 空且不动键
	members, err = s.SRandMemberN("s", 0)
	assert.NoError(t, err)
	assert.Equal(t, 0, len(members))
	n, err := s.SCard("s")
	assert.NoError(t, err)
	assert.Equal(t, uint64(3), n)
}

// TestSetAudit_ScanTypeAndRandomKey 守卫 SET-18/26：SCAN TYPE 过滤、RANDOMKEY 判活。
func TestSetAudit_ScanTypeAndRandomKey(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	_, err := s.SAdd("setk", "a")
	assert.NoError(t, err)
	assert.NoError(t, s.Set("strk", "v"))
	assert.NoError(t, s.HSet("hashk", "f", "v"))
	_, err = s.RPush("listk", "e")
	assert.NoError(t, err)

	scan, err := s.ScanWithType(0, "*", "set", 100)
	assert.NoError(t, err)
	assert.Equal(t, []string{"setk"}, scan.Keys)
	scan, err = s.ScanWithType(0, "*", "SET", 100)
	assert.NoError(t, err)
	assert.Equal(t, []string{"setk"}, scan.Keys)
	scan, err = s.ScanWithType(0, "*", "string", 100)
	assert.NoError(t, err)
	assert.Equal(t, []string{"strk"}, scan.Keys)
	scan, err = s.ScanWithType(0, "*", "nosuchtype", 100)
	assert.NoError(t, err)
	assert.Equal(t, 0, len(scan.Keys))

	// 过期 set 键不进 RANDOMKEY（死键残留）
	_, err = s.SAdd("deadset", "a")
	assert.NoError(t, err)
	expireSetAnchorNow(t, s, "deadset")
	// 删掉其它键，只留死键
	for _, k := range []string{"setk", "strk", "hashk", "listk"} {
		_, err = s.Del(k)
		assert.NoError(t, err)
	}
	key, err := s.RandomKey()
	assert.NoError(t, err)
	assert.Equal(t, "", key)
}

// TestSetAudit_RestoreDump 守卫 SET-21/22：RESTORE BUSYKEY 文案、REPLACE 覆盖、
// 自回环、空成员 set 回环。
func TestSetAudit_RestoreDump(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	_, err := s.SAdd("src", "a", "b", "")
	assert.NoError(t, err)
	d, err := s.Dump("src")
	assert.NoError(t, err)

	// 已存在键 → BUSYKEY 文案
	err = s.Restore("src", d, 0, false)
	assert.True(t, err != nil)
	assert.Equal(t, "BUSYKEY Target key name already exists.", err.Error())

	// REPLACE 覆盖旧 set（旧成员清除）
	_, err = s.SAdd("dst", "old1", "old2")
	assert.NoError(t, err)
	assert.NoError(t, s.Restore("dst", d, 0, true))
	members, err := s.SMembers("dst")
	assert.NoError(t, err)
	assert.Equal(t, []string{"", "a", "b"}, sortedStrings(members))
	n, err := s.SCard("dst")
	assert.NoError(t, err)
	assert.Equal(t, uint64(3), n)

	// RESTORE 覆盖异类型
	assert.NoError(t, s.Set("dst2", "v"))
	assert.NoError(t, s.Restore("dst2", d, 0, true))
	typ, err := s.Type("dst2")
	assert.NoError(t, err)
	assert.Equal(t, "set", typ)
	assert.NoError(t, s.Check())
}

// TestSetAudit_CleanupOrphan 守卫 SET-23：启动清理回收无 TYPE_ 的 set 孤儿数据，
// 且不误伤嵌套活键。
func TestSetAudit_CleanupOrphan(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	_, err := s.SAdd("live", "a")
	assert.NoError(t, err)
	_, err = s.SAdd("live:sub", "b")
	assert.NoError(t, err)
	// 直接删除 live:sub 的 TYPE_ 制造孤儿
	err = s.retryUpdate(func(txn *badger.Txn) error {
		return txn.Delete(TypeOfKeyGet("live:sub"))
	}, 30)
	assert.NoError(t, err)
	// 触发启动清理
	err = s.retryUpdate(func(txn *badger.Txn) error {
		return cleanupOrphanedSetData(txn)
	}, 30)
	assert.NoError(t, err)
	// live:sub 数据被回收，live 保留
	exists, err := s.Exists("live:sub")
	assert.NoError(t, err)
	assert.False(t, exists)
	members, err := s.SMembers("live")
	assert.NoError(t, err)
	assert.Equal(t, []string{"a"}, members)
	assert.NoError(t, s.Check())
}
