package store

// list_audit_fixes_test.go — list 审核报告（docs/audits/list-code-audit-2026-12-20.md）
// 全部修复项的回归守卫。每条测试对应一项或一组审核发现（LS-xx），防止回归。

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/zeebo/assert"
)

// TestListAudit_KeyFormatIsolation 守卫 LS-06：长度定界键空间
// LIST|<len(key)>|<key>|<suffix> 下嵌套键互不污染，DEL/RENAME/启动清理不误删。
func TestListAudit_KeyFormatIsolation(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	// a 与 a:1 都是列表
	_, err := s.RPush("a", "1", "2")
	assert.NoError(t, err)
	_, err = s.RPush("a:1", "x", "y")
	assert.NoError(t, err)

	// DEL a 不得摧毁 a:1
	n, err := s.Del("a")
	assert.NoError(t, err)
	assert.Equal(t, int64(1), n)
	exists, err := s.Exists("a:1")
	assert.NoError(t, err)
	assert.True(t, exists)
	vals, err := s.LRange("a:1", 0, -1)
	assert.NoError(t, err)
	assert.Equal(t, []string{"x", "y"}, vals)

	// RENAME a -> b 保留嵌套 a:1
	_, err = s.RPush("a", "1", "2")
	assert.NoError(t, err)
	assert.NoError(t, s.Rename("a", "b"))
	vals, err = s.LRange("a:1", 0, -1)
	assert.NoError(t, err)
	assert.Equal(t, []string{"x", "y"}, vals)
	vals, err = s.LRange("b", 0, -1)
	assert.NoError(t, err)
	assert.Equal(t, []string{"1", "2"}, vals)

	// RENAME h -> h:sub（前缀重叠的反向）不毁 h:sub 内容
	_, err = s.RPush("h", "H1")
	assert.NoError(t, err)
	_, err = s.RPush("h:sub", "S1")
	assert.NoError(t, err)
	assert.NoError(t, s.Rename("h", "h:sub"))
	vals, err = s.LRange("h:sub", 0, -1)
	assert.NoError(t, err)
	assert.Equal(t, []string{"H1"}, vals)

	// 启动清理：TYPE_a 缺失的孤儿数据被回收，但活键 a:1 的数据保留
	_, err = s.RPush("orphan", "z")
	assert.NoError(t, err)
	// 手工删掉 TYPE_orphan 模拟孤儿（TYPE_ 缺失）
	err = s.retryUpdate(func(txn *badger.Txn) error {
		return txn.Delete(TypeOfKeyGet("orphan"))
	}, 30)
	assert.NoError(t, err)
	err = s.retryUpdate(func(txn *badger.Txn) error {
		return cleanupOrphanedListData(txn)
	}, 30)
	assert.NoError(t, err)
	// a:1 仍活着
	vals, err = s.LRange("a:1", 0, -1)
	assert.NoError(t, err)
	assert.Equal(t, []string{"x", "y"}, vals)
	// orphan 的存储键被回收
	err = s.db.View(func(txn *badger.Txn) error {
		it := txn.NewIterator(badger.DefaultIteratorOptions)
		defer it.Close()
		prefix := listDataPrefixBytes("orphan")
		for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
			t.Fatalf("orphan storage key left behind: %s", string(it.Item().Key()))
		}
		return nil
	})
	assert.NoError(t, err)
}

// TestListAudit_RingInvariantEnds 守卫 LS-01/LS-02：环形不变量
// （end.next=start、start.prev=end）在 RPUSH 增长、头尾插入后保持。
func TestListAudit_RingInvariantEnds(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	// RPUSH 增长（旧 LS-01 触发形态）+ LINSERT BEFORE 头
	_, err := s.RPush("k", "a", "b", "c", "d", "e")
	assert.NoError(t, err)
	n, err := s.LInsert("k", "BEFORE", "a", "X")
	assert.NoError(t, err)
	assert.Equal(t, 6, n)

	vals, err := s.LRange("k", 0, 3)
	assert.NoError(t, err)
	assert.Equal(t, []string{"X", "a", "b", "c"}, vals)

	v, ok, err := s.LIndex("k", 2)
	assert.NoError(t, err)
	assert.True(t, ok)
	assert.Equal(t, "b", v)

	pos, err := s.LPos(LPosOptions{Key: "k", Element: "b"})
	assert.NoError(t, err)
	assert.Equal(t, []int64{2}, pos)

	removed, err := s.LRem("k", 1, "b")
	assert.NoError(t, err)
	assert.Equal(t, 1, removed)

	assert.NoError(t, s.LTrim("k", 0, 3))
	vals, err = s.LRange("k", 0, -1)
	assert.NoError(t, err)
	assert.Equal(t, []string{"X", "a", "c", "d"}, vals)

	// LINSERT AFTER 尾（旧 LS-02 直接报 Key not found）
	_, err = s.RPush("k2", "a", "b", "c")
	assert.NoError(t, err)
	n, err = s.LInsert("k2", "AFTER", "c", "Y")
	assert.NoError(t, err)
	assert.Equal(t, 4, n)
	vals, err = s.LRange("k2", 0, -1)
	assert.NoError(t, err)
	assert.Equal(t, []string{"a", "b", "c", "Y"}, vals)

	// LINSERT BEFORE 头 / AFTER 尾连续多次
	n, err = s.LInsert("k2", "BEFORE", "a", "W")
	assert.NoError(t, err)
	assert.Equal(t, 5, n)
	n, err = s.LInsert("k2", "AFTER", "Y", "Z")
	assert.NoError(t, err)
	assert.Equal(t, 6, n)
	vals, err = s.LRange("k2", 0, -1)
	assert.NoError(t, err)
	assert.Equal(t, []string{"W", "a", "b", "c", "Y", "Z"}, vals)
}

// TestListAudit_EmptyStringElement 守卫 LS-03/LS-17：空串元素是合法数据，
// 与「无元素」由三态 ok 区分。
func TestListAudit_EmptyStringElement(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	_, err := s.RPush("k", "", "x")
	assert.NoError(t, err)

	v, ok, err := s.LIndex("k", 0)
	assert.NoError(t, err)
	assert.True(t, ok)
	assert.Equal(t, "", v)

	v, ok, err = s.LPop("k")
	assert.NoError(t, err)
	assert.True(t, ok)
	assert.Equal(t, "", v)

	// 空串元素经 LMOVE/RPOPLPUSH 完整搬运（不再静默丢失）
	_, err = s.RPush("src", "")
	assert.NoError(t, err)
	moved, ok, err := s.LMove("src", "dst", "LEFT", "RIGHT")
	assert.NoError(t, err)
	assert.True(t, ok)
	assert.Equal(t, "", moved)
	vals, err := s.LRange("dst", 0, -1)
	assert.NoError(t, err)
	assert.Equal(t, []string{""}, vals)
	length, err := s.LLen("src")
	assert.NoError(t, err)
	assert.Equal(t, uint64(0), length)

	// RPOPLPUSH 空尾
	_, err = s.RPush("s2", "x", "")
	assert.NoError(t, err)
	v, ok, err = s.RPopLPush("s2", "d2")
	assert.NoError(t, err)
	assert.True(t, ok)
	assert.Equal(t, "", v)
	vals, err = s.LRange("d2", 0, -1)
	assert.NoError(t, err)
	assert.Equal(t, []string{""}, vals)

	// 缺失元素仍返回 ok=false
	_, ok, err = s.LPop("no-such-list")
	assert.NoError(t, err)
	assert.False(t, ok)
}

// TestListAudit_PopEmptiesKey 守卫 LS-07a：弹空即删键（TYPE_/meta 全清），
// EXISTS/TYPE 不可见，LPUSHX/RPUSHX 不复活。
func TestListAudit_PopEmptiesKey(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	_, err := s.RPush("k", "a")
	assert.NoError(t, err)
	v, ok, err := s.LPop("k")
	assert.NoError(t, err)
	assert.True(t, ok)
	assert.Equal(t, "a", v)

	exists, err := s.Exists("k")
	assert.NoError(t, err)
	assert.False(t, exists)
	typ, err := s.Type("k")
	assert.NoError(t, err)
	assert.Equal(t, "none", typ)
	length, err := s.LLen("k")
	assert.NoError(t, err)
	assert.Equal(t, uint64(0), length)

	// LPUSHX/RPUSHX 在已删除键上返回 0 且不复活
	n, err := s.LPUSHX("k", "x")
	assert.NoError(t, err)
	assert.Equal(t, 0, n)
	n, err = s.RPUSHX("k", "y")
	assert.NoError(t, err)
	assert.Equal(t, 0, n)
	exists, err = s.Exists("k")
	assert.NoError(t, err)
	assert.False(t, exists)

	// LREM 清空同样删键
	_, err = s.RPush("k2", "a", "a")
	assert.NoError(t, err)
	removed, err := s.LRem("k2", 0, "a")
	assert.NoError(t, err)
	assert.Equal(t, 2, removed)
	exists, err = s.Exists("k2")
	assert.NoError(t, err)
	assert.False(t, exists)

	// LTRIM 清空同样删键
	_, err = s.RPush("k3", "a", "b")
	assert.NoError(t, err)
	assert.NoError(t, s.LTrim("k3", 5, 10))
	exists, err = s.Exists("k3")
	assert.NoError(t, err)
	assert.False(t, exists)

	// RPOPLPUSH 转空后源键消失
	_, err = s.RPush("k4", "a")
	assert.NoError(t, err)
	_, _, err = s.RPopLPush("k4", "k5")
	assert.NoError(t, err)
	exists, err = s.Exists("k4")
	assert.NoError(t, err)
	assert.False(t, exists)

	// 弹空后不留任何节点/指针/meta 孤儿键（deleteNode 曾漏删值键）
	assert.NoError(t, s.Check())
}

// TestListAudit_LTrimCleansDroppedNodes 守卫 LS-07b 泄漏面：LTRIM 截掉的两端
// 节点必须真正删除（曾因边删边读 :next 链提前断掉，留孤儿数据）。
func TestListAudit_LTrimCleansDroppedNodes(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	_, err := s.RPush("k", "a", "b", "c", "d", "e", "f")
	assert.NoError(t, err)
	// 保留中间切片 [c, d]
	assert.NoError(t, s.LTrim("k", 2, 3))
	vals, err := s.LRange("k", 0, -1)
	assert.NoError(t, err)
	assert.Equal(t, []string{"c", "d"}, vals)
	// 只剩 start/end 两个节点键：无孤儿（a/b/e/f 的键全部删掉）
	countNodes := func() int {
		n := 0
		err := s.db.View(func(txn *badger.Txn) error {
			it := txn.NewIterator(badger.DefaultIteratorOptions)
			defer it.Close()
			prefix := listDataPrefixBytes("k")
			for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
				n++
			}
			return nil
		})
		assert.NoError(t, err)
		return n
	}
	// meta 3 键（length/start/end）+ 元素 2×3 键（值/next/prev）= 9
	assert.Equal(t, 9, countNodes())
	assert.NoError(t, s.Check())

	// LTRIM 整段截空：全部节点删除
	assert.NoError(t, s.LTrim("k", 5, 9))
	assert.NoError(t, s.Check())
	assert.Equal(t, 0, countNodes())
}

// TestListAudit_ExpiredListWriteRebuilds 守卫 LS-07b：过期列表写路径判活
// （不 WRONGTYPE 拒写、不清到兄弟键、过期后 LPUSHX 不复活）。
func TestListAudit_ExpiredListWriteRebuilds(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	_, err := s.RPush("k", "a", "b")
	assert.NoError(t, err)
	ok, err := s.Expire("k", 1)
	assert.NoError(t, err)
	assert.True(t, ok)

	// 过期后 LPUSHX 不复活（LS-07b）
	time.Sleep(1200 * time.Millisecond)
	n, err := s.LPUSHX("k", "x")
	assert.NoError(t, err)
	assert.Equal(t, 0, n)
	exists, err := s.Exists("k")
	assert.NoError(t, err)
	assert.False(t, exists)

	// 过期后 RPUSH 重建（不因 TYPE_ 残留报 WRONGTYPE）
	n, err = s.RPush("k", "new")
	assert.NoError(t, err)
	assert.Equal(t, 1, n)
	vals, err := s.LRange("k", 0, -1)
	assert.NoError(t, err)
	assert.Equal(t, []string{"new"}, vals)

	// 过期 string 键上的 RPUSH 正常建列表（LS-07b 末组）
	assert.NoError(t, s.Set("s", "v"))
	ok, err = s.Expire("s", 1)
	assert.NoError(t, err)
	assert.True(t, ok)
	time.Sleep(1200 * time.Millisecond)
	n, err = s.RPush("s", "x")
	assert.NoError(t, err)
	assert.Equal(t, 1, n)
	typ, err := s.Type("s")
	assert.NoError(t, err)
	assert.Equal(t, "list", typ)

	// 过期列表不进 KEYS/DBSIZE/SCAN（LS-07b 跨类型判活）
	_, err = s.RPush("exp", "a")
	assert.NoError(t, err)
	ok, err = s.Expire("exp", 1)
	assert.NoError(t, err)
	assert.True(t, ok)
	time.Sleep(1200 * time.Millisecond)
	keys, err := s.Keys("*")
	assert.NoError(t, err)
	for _, k := range keys {
		if k == "exp" {
			t.Fatalf("expired list key leaked into KEYS: %v", keys)
		}
	}
	scan, err := s.Scan(0, "*", 100)
	assert.NoError(t, err)
	for _, k := range scan.Keys {
		if k == "exp" {
			t.Fatalf("expired list key leaked into SCAN: %v", scan.Keys)
		}
	}
}

// TestListAudit_WritePathWrongType 守卫 LS-08/LS-22：LINSERT/RPOPLPUSH/
// 写路径对非 list 类型报 ErrWrongType；弹空/写入路径在事务内复查类型。
func TestListAudit_WritePathWrongType(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	assert.NoError(t, s.Set("str", "v"))
	assert.NoError(t, s.HSet("hash", "f", "v"))

	for _, key := range []string{"str", "hash"} {
		_, err := s.LInsert(key, "BEFORE", "p", "v")
		assert.Equal(t, ErrWrongType, err)
		_, _, err = s.RPopLPush(key, "dst")
		assert.Equal(t, ErrWrongType, err)
		_, _, err = s.LMove(key, "dst", "LEFT", "RIGHT")
		assert.Equal(t, ErrWrongType, err)
		_, _, err = s.LPop(key)
		assert.Equal(t, ErrWrongType, err)
		_, err = s.LPush(key, "v")
		assert.Equal(t, ErrWrongType, err)
		_, err = s.RPush(key, "v")
		assert.Equal(t, ErrWrongType, err)
		_, err = s.LPUSHX(key, "v")
		assert.Equal(t, ErrWrongType, err)
		_, err = s.RPUSHX(key, "v")
		assert.Equal(t, ErrWrongType, err)
		_, _, err = s.LMPop([]string{key}, "LEFT", 1)
		assert.Equal(t, ErrWrongType, err)
		_, err = s.LPos(LPosOptions{Key: key, Element: "v"})
		assert.Equal(t, ErrWrongType, err)
	}
}

// TestListAudit_LPopCountSemantics 守卫 LS-09：LPOP/RPOP count。
func TestListAudit_LPopCountSemantics(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	_, err := s.RPush("k", "a", "b", "c", "d")
	assert.NoError(t, err)

	got, err := s.LPopCount("k", 2)
	assert.NoError(t, err)
	assert.Equal(t, []string{"a", "b"}, got)

	got, err = s.RPopCount("k", 5)
	assert.NoError(t, err)
	assert.Equal(t, []string{"d", "c"}, got)

	// 弹空 → 键删除
	exists, err := s.Exists("k")
	assert.NoError(t, err)
	assert.False(t, exists)

	// count=0 → 空结果、键不动
	_, err = s.RPush("k2", "x")
	assert.NoError(t, err)
	got, err = s.LPopCount("k2", 0)
	assert.NoError(t, err)
	assert.Equal(t, 0, len(got))
	exists, err = s.Exists("k2")
	assert.NoError(t, err)
	assert.True(t, exists)

	// 缺失键 count → 空结果无错
	got, err = s.LPopCount("missing", 3)
	assert.NoError(t, err)
	assert.Equal(t, 0, len(got))

	// 空串元素在 count 弹出中保留
	_, err = s.RPush("k3", "", "x")
	assert.NoError(t, err)
	got, err = s.LPopCount("k3", 1)
	assert.NoError(t, err)
	assert.Equal(t, []string{""}, got)
}

// TestListAudit_LPosSemantics 守卫 LS-10：负 rank 尾起匹配计数、COUNT 0 全量、
// 未指定 COUNT 单值、MAXLEN 按扫描方向生效。
func TestListAudit_LPosSemantics(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	_, err := s.RPush("k", "a", "b", "a", "c", "a")
	assert.NoError(t, err)

	// 负 rank：尾起第 1/2 个匹配
	pos, err := s.LPos(LPosOptions{Key: "k", Element: "a", Rank: -1})
	assert.NoError(t, err)
	assert.Equal(t, []int64{4}, pos)

	pos, err = s.LPos(LPosOptions{Key: "k", Element: "a", Rank: -2})
	assert.NoError(t, err)
	assert.Equal(t, []int64{2}, pos)

	// COUNT 0 = 全部（负 rank 按扫描方向排序）
	pos, err = s.LPos(LPosOptions{Key: "k", Element: "a", Rank: -1, Count: 0, CountSpecified: true})
	assert.NoError(t, err)
	assert.Equal(t, []int64{4, 2, 0}, pos)

	// COUNT > 0 截断
	pos, err = s.LPos(LPosOptions{Key: "k", Element: "a", Rank: -1, Count: 2, CountSpecified: true})
	assert.NoError(t, err)
	assert.Equal(t, []int64{4, 2}, pos)

	// MAXLEN 负 rank：从尾起算
	pos, err = s.LPos(LPosOptions{Key: "k", Element: "a", Rank: -1, Maxlen: 3})
	assert.NoError(t, err)
	assert.Equal(t, []int64{4}, pos)

	pos, err = s.LPos(LPosOptions{Key: "k", Element: "a", Rank: -2, Maxlen: 3})
	assert.NoError(t, err)
	assert.Equal(t, []int64{2}, pos)

	// MAXLEN 正 rank：从头起算
	pos, err = s.LPos(LPosOptions{Key: "k", Element: "a", Maxlen: 3})
	assert.NoError(t, err)
	assert.Equal(t, []int64{0}, pos)

	pos, err = s.LPos(LPosOptions{Key: "k", Element: "a", Maxlen: 3, Count: 0, CountSpecified: true})
	assert.NoError(t, err)
	assert.Equal(t, []int64{0, 2}, pos)

	// rank 越界 → 空
	pos, err = s.LPos(LPosOptions{Key: "k", Element: "a", Rank: 4})
	assert.NoError(t, err)
	assert.Equal(t, 0, len(pos))

	// 缺失键 + COUNT → 空数组（非 nil 语义由 server 层转 RESP）
	pos, err = s.LPos(LPosOptions{Key: "missing", Element: "a", Count: 0, CountSpecified: true})
	assert.NoError(t, err)
	assert.Equal(t, 0, len(pos))
}

// TestListAudit_LMPopSemantics 守卫 LS-12/LS-19：LMPOP 多键/COUNT/弹空删键。
func TestListAudit_LMPopSemantics(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	_, err := s.RPush("k1", "a", "b", "c")
	assert.NoError(t, err)
	key, vals, err := s.LMPop([]string{"missing", "k1"}, "LEFT", 2)
	assert.NoError(t, err)
	assert.Equal(t, "k1", key)
	assert.Equal(t, []string{"a", "b"}, vals)

	// 弹空 → 键删除
	key, vals, err = s.LMPop([]string{"k1"}, "RIGHT", 5)
	assert.NoError(t, err)
	assert.Equal(t, "k1", key)
	assert.Equal(t, []string{"c"}, vals)
	exists, err := s.Exists("k1")
	assert.NoError(t, err)
	assert.False(t, exists)

	// 全部缺失 → 空结果
	key, vals, err = s.LMPop([]string{"missing"}, "LEFT", 1)
	assert.NoError(t, err)
	assert.Equal(t, "", key)
	assert.Equal(t, 0, len(vals))
}

// TestListAudit_DumpRestorePlainAndExpired 守卫 LS-05/LS-13：
// DUMP 载荷含 SNAP/LZ4 魔法数前缀元素不再炸；空串元素保持；过期列表不可 DUMP。
func TestListAudit_DumpRestorePlainAndExpired(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	_, err := s.RPush("k", "SNAP"+strings.Repeat("x", 10), "LZ4\x01payload", "", "z")
	assert.NoError(t, err)
	data, err := s.Dump("k")
	assert.NoError(t, err)
	assert.True(t, len(data) > 0)

	_, err = s.Del("k")
	assert.NoError(t, err)
	assert.NoError(t, s.Restore("k", data, 0, false))
	vals, err := s.LRange("k", 0, -1)
	assert.NoError(t, err)
	assert.Equal(t, []string{"SNAP" + strings.Repeat("x", 10), "LZ4\x01payload", "", "z"}, vals)

	// 过期列表 DUMP → 错误（no such key）
	_, err = s.RPush("exp", "a")
	assert.NoError(t, err)
	ok, err := s.Expire("exp", 1)
	assert.NoError(t, err)
	assert.True(t, ok)
	time.Sleep(1200 * time.Millisecond)
	_, err = s.Dump("exp")
	assert.Error(t, err)
}

// TestListAudit_SetOverwritesList 守卫 LS-14：SET 无条件覆盖 list 键并清扫旧节点。
func TestListAudit_SetOverwritesList(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	_, err := s.RPush("k", "a", "b")
	assert.NoError(t, err)
	assert.NoError(t, s.Set("k", "v"))
	typ, err := s.Type("k")
	assert.NoError(t, err)
	assert.Equal(t, "string", typ)
	val, err := s.Get("k")
	assert.NoError(t, err)
	assert.Equal(t, "v", val)

	// 旧 list 数据被清扫
	err = s.db.View(func(txn *badger.Txn) error {
		it := txn.NewIterator(badger.DefaultIteratorOptions)
		defer it.Close()
		prefix := listDataPrefixBytes("k")
		for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
			t.Fatalf("list data left after SET: %s", string(it.Item().Key()))
		}
		return nil
	})
	assert.NoError(t, err)
}

// TestListAudit_LSetErrors 守卫 LS-15：LSET 缺失键/越界分别返回 ErrNoSuchKey / ErrIndexOutOfRange。
func TestListAudit_LSetErrors(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	assert.That(t, errors.Is(s.LSet("missing", 0, "v"), ErrNoSuchKey))
	_, err := s.RPush("k", "a")
	assert.NoError(t, err)
	assert.That(t, errors.Is(s.LSet("k", 5, "v"), ErrIndexOutOfRange))
	assert.That(t, errors.Is(s.LSet("k", -5, "v"), ErrIndexOutOfRange))
	assert.NoError(t, s.LSet("k", 0, "z"))
	val, ok, err := s.LIndex("k", 0)
	assert.NoError(t, err)
	assert.True(t, ok)
	assert.Equal(t, "z", val)
}

// TestListAudit_EmptyPopWritesNoop 守卫 LS-19：空键弹出不写可重放数据帧（NOOP 墓碑）。
func TestListAudit_EmptyPopWritesNoop(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	_, _, err := s.LPop("missing")
	assert.NoError(t, err)
	entries := replLogEntries(t, s)
	assert.Equal(t, 1, len(entries))
	assert.Equal(t, uint64(len(noopLogValue())), entries[0][1])

	// LPopCount 空键同样只写 NOOP
	_, err = s.LPopCount("missing", 2)
	assert.NoError(t, err)
	entries = replLogEntries(t, s)
	assert.Equal(t, 2, len(entries))
	assert.Equal(t, uint64(len(noopLogValue())), entries[1][1])
}

// TestListAudit_BlockingWakesAndRepops 守卫 LS-04：阻塞弹出唤醒后真正弹出（不重复消费），
// 方向正确（BRPOP 取尾），BLMPOP 阻塞按 COUNT 弹出。
func TestListAudit_BlockingWakesAndRepops(t *testing.T) {
	t.Parallel()

	// BLPOP 被 RPUSH 唤醒：元素真实移除
	s := setupTestStore(t)
	ctx := t.Context()
	type result struct {
		key, val string
		err      error
	}
	ch := make(chan result, 1)
	go func() {
		k, v, err := s.BLPOPBlocking(ctx, []string{"k"}, 2000)
		ch <- result{k, v, err}
	}()
	time.Sleep(60 * time.Millisecond)
	_, err := s.RPush("k", "a", "b", "c")
	assert.NoError(t, err)
	res := <-ch
	assert.NoError(t, res.err)
	assert.Equal(t, "k", res.key)
	assert.Equal(t, "a", res.val)
	vals, err := s.LRange("k", 0, -1)
	assert.NoError(t, err)
	assert.Equal(t, []string{"b", "c"}, vals)

	// BRPOP 被 RPUSH 唤醒：取尾
	ch2 := make(chan result, 1)
	go func() {
		k, v, err := s.BRPOPBlocking(ctx, []string{"k2"}, 2000)
		ch2 <- result{k, v, err}
	}()
	time.Sleep(60 * time.Millisecond)
	_, err = s.RPush("k2", "a", "c")
	assert.NoError(t, err)
	res = <-ch2
	assert.NoError(t, res.err)
	assert.Equal(t, "c", res.val)
	vals, err = s.LRange("k2", 0, -1)
	assert.NoError(t, err)
	assert.Equal(t, []string{"a"}, vals)

	// BLMPOP 阻塞唤醒按 COUNT 弹出（Redis 8.2.1 实测 COUNT 生效）
	keyCh := make(chan string, 1)
	valsCh := make(chan []string, 1)
	errCh := make(chan error, 1)
	go func() {
		k, vs, err := s.BLMPopBlocking(ctx, BLMPopBlockingOptions{
			Keys:      []string{"k3"},
			Count:     10,
			FromLeft:  true,
			TimeoutMs: 2000,
		})
		keyCh <- k
		valsCh <- vs
		errCh <- err
	}()
	time.Sleep(60 * time.Millisecond)
	_, err = s.RPush("k3", "a", "b")
	assert.NoError(t, err)
	assert.NoError(t, <-errCh)
	assert.Equal(t, "k3", <-keyCh)
	assert.Equal(t, []string{"a", "b"}, <-valsCh)
	exists, err := s.Exists("k3")
	assert.NoError(t, err)
	assert.False(t, exists)

	// 空串元素阻塞即时路径（LS-03）
	s2 := setupTestStore(t)
	_, err = s2.RPush("e", "")
	assert.NoError(t, err)
	k, v, err := s2.BLPOPBlocking(ctx, []string{"e"}, 500)
	assert.NoError(t, err)
	assert.Equal(t, "e", k)
	assert.Equal(t, "", v)
}

// TestListAudit_DeleteCleansAllNodes 守卫 LS-07b（节点泄漏）：DEL 删除全部
// 节点/指针/meta 键，不留下孤儿存储键。
func TestListAudit_DeleteCleansAllNodes(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	_, err := s.RPush("k", "a", "b", "c")
	assert.NoError(t, err)
	n, err := s.Del("k")
	assert.NoError(t, err)
	assert.Equal(t, int64(1), n)

	err = s.db.View(func(txn *badger.Txn) error {
		it := txn.NewIterator(badger.DefaultIteratorOptions)
		defer it.Close()
		prefix := listDataPrefixBytes("k")
		for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
			t.Fatalf("list storage key left after DEL: %s", string(it.Item().Key()))
		}
		_, err := txn.Get(TypeOfKeyGet("k"))
		if !errors.Is(err, badger.ErrKeyNotFound) {
			t.Fatalf("TYPE_ left after DEL: %v", err)
		}
		return nil
	})
	assert.NoError(t, err)
	assert.NoError(t, s.Check())
}
