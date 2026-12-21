package store

// stream_audit_fixes_test.go — stream 审核报告（docs/audits/stream-code-audit-2026-12-21.md）
// 修复项的 store 层回归守卫（ST-01 ~ ST-55）。

import (
	"errors"
	"testing"

	"github.com/zeebo/assert"
)

func streamAuditSetup(t *testing.T, s *BotreonStore, key ...string) {
	t.Helper()
	k := "k"
	if len(key) > 0 {
		k = key[0]
	}
	for i := int64(1); i <= 5; i++ {
		_, _, err := s.XAdd(k, StreamXAddOptions{}, formatStreamID(100, i),
			map[string]string{"f": "v"})
		assert.NoError(t, err)
	}
}

// TestStreamAudit_IDValidation 守卫 ST-01：显式 ID 严格大于 last 且大于 0-0。
func TestStreamAudit_IDValidation(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)
	streamAuditSetup(t, s)

	// 等于 last → 错误（Redis 文案）
	_, _, err := s.XAdd("k", StreamXAddOptions{}, "100-5", map[string]string{"f": "v"})
	assert.Error(t, err)
	assert.Equal(t, "ERR The ID specified in XADD is equal or smaller than the target stream top item", err.Error())

	// 小于 last → 同文案
	_, _, err = s.XAdd("k", StreamXAddOptions{}, "100-1", map[string]string{"f": "v"})
	assert.Error(t, err)
	assert.Equal(t, "ERR The ID specified in XADD is equal or smaller than the target stream top item", err.Error())

	// 0-0 → 专用文案
	_, _, err = s.XAdd("k2", StreamXAddOptions{}, "0-0", map[string]string{"f": "v"})
	assert.Error(t, err)
	assert.Equal(t, "ERR The ID specified in XADD must be greater than 0-0", err.Error())

	// 无效格式 → 统一文案
	_, _, err = s.XAdd("k2", StreamXAddOptions{}, "abc", map[string]string{"f": "v"})
	assert.Error(t, err)
	assert.Equal(t, ErrInvalidStreamID, err)
}

// TestStreamAudit_PartialIDAndAutoSeq 守卫 ST-02：部分 ID 规范化与 <ts>-* 自动序列。
func TestStreamAudit_PartialIDAndAutoSeq(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	id, _, err := s.XAdd("k", StreamXAddOptions{}, "101", map[string]string{"f": "v"})
	assert.NoError(t, err)
	assert.Equal(t, "101-0", id)

	// "<last-ts>-*"：接续 last seq + 1
	id, _, err = s.XAdd("k", StreamXAddOptions{}, "101-*", map[string]string{"f": "v"})
	assert.NoError(t, err)
	assert.Equal(t, "101-1", id)

	// "<更旧-ts>-*"：沿用 last ts 保证单调
	id, _, err = s.XAdd("k", StreamXAddOptions{}, "100-*", map[string]string{"f": "v"})
	assert.NoError(t, err)
	assert.Equal(t, "101-2", id)
}

// TestStreamAudit_BinaryKeyOrdering 守卫 ST-02a：跨位数 ID 的数值序（二进制数据键）。
func TestStreamAudit_BinaryKeyOrdering(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)
	for _, id := range []string{"999-0", "1000-0", "1000-9", "1000-10", "1001-0"} {
		_, _, err := s.XAdd("k", StreamXAddOptions{}, id, map[string]string{"f": "v"})
		assert.NoError(t, err)
	}
	entries, err := s.XRange("k", "-", "+", -1)
	assert.NoError(t, err)
	assert.Equal(t, 5, len(entries))
	want := []string{"999-0", "1000-0", "1000-9", "1000-10", "1001-0"}
	for i, e := range entries {
		assert.Equal(t, want[i], e.ID)
	}

	// XREVRANGE 从高端取
	rev, err := s.XRevRange("k", "+", "-", 2)
	assert.NoError(t, err)
	assert.Equal(t, []string{"1001-0", "1000-10"},
		[]string{rev[0].ID, rev[1].ID})
}

// TestStreamAudit_FieldOrderAndDuplication 守卫 ST-09：字段插入序与重复字段保留。
func TestStreamAudit_FieldOrderAndDuplication(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)
	order := []string{"z", "a", "m", "a"}
	values := []string{"1", "2", "3", "4"}
	_, _, err := s.XAdd("k", StreamXAddOptions{
		FieldOrder:  order,
		FieldValues: values,
	}, "100-1", map[string]string{"z": "1", "a": "4", "m": "3"})
	assert.NoError(t, err)

	e, err := s.GetStreamEntry("k", "100-1")
	assert.NoError(t, err)
	pairs := e.OrderedFields()
	assert.Equal(t, 4, len(pairs)) // 重复字段 a 保留两条
	assert.Equal(t, [2]string{"z", "1"}, pairs[0])
	assert.Equal(t, [2]string{"a", "2"}, pairs[1])
	assert.Equal(t, [2]string{"a", "4"}, pairs[3])
}

// TestStreamAudit_MinIDTrim 守卫 ST-05：XADD MINID 修剪旧条目（非新 ID 约束）。
func TestStreamAudit_MinIDTrim(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)
	streamAuditSetup(t, s)

	_, _, err := s.XAdd("k", StreamXAddOptions{MinID: "100-3"}, "200-0", map[string]string{"f": "v"})
	assert.NoError(t, err)
	n, err := s.XLen("k")
	assert.NoError(t, err)
	assert.Equal(t, int64(4), n) // 100-1/100-2 被修剪（< 100-3）

	entries, err := s.XRange("k", "-", "+", -1)
	assert.NoError(t, err)
	assert.Equal(t, "100-3", entries[0].ID)
}

// TestStreamAudit_MaxLenZero 守卫 ST-06：MAXLEN 0 = 全部修剪。
func TestStreamAudit_MaxLenZero(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)
	streamAuditSetup(t, s)

	_, _, err := s.XAdd("k", StreamXAddOptions{MaxLen: 0, MaxLenSet: true}, "200-0",
		map[string]string{"f": "v"})
	assert.NoError(t, err)
	n, err := s.XLen("k")
	assert.NoError(t, err)
	assert.Equal(t, int64(0), n) // Redis 实测：MAXLEN 0 连新条目一并修剪
}

// TestStreamAudit_XRangeSemantics 守卫 ST-11/12/13/14：区间语义。
func TestStreamAudit_XRangeSemantics(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)
	streamAuditSetup(t, s)

	// 部分终点 ID：ts=100 → 100-MaxSeq（全部 ts=100 条目）
	entries, err := s.XRange("k", "100", "100", -1)
	assert.NoError(t, err)
	assert.Equal(t, 5, len(entries))

	// 完整 ID 终点：单条
	entries, err = s.XRange("k", "100-2", "100-2", -1)
	assert.NoError(t, err)
	assert.Equal(t, 1, len(entries))

	// exclusive 起终点
	entries, err = s.XRange("k", "(100-2", "(100-5", -1)
	assert.NoError(t, err)
	assert.Equal(t, []string{"100-3", "100-4"},
		[]string{entries[0].ID, entries[1].ID})

	// COUNT 0 → 空
	entries, err = s.XRange("k", "-", "+", 0)
	assert.NoError(t, err)
	assert.Equal(t, 0, len(entries))

	// XREVRANGE COUNT 取高端
	rev, err := s.XRevRange("k", "+", "-", 2)
	assert.NoError(t, err)
	assert.Equal(t, []string{"100-5", "100-4"}, []string{rev[0].ID, rev[1].ID})

	// XREVRANGE exclusive
	rev, err = s.XRevRange("k", "(100-4", "-", -1)
	assert.NoError(t, err)
	assert.Equal(t, []string{"100-3", "100-2", "100-1"},
		[]string{rev[0].ID, rev[1].ID, rev[2].ID})
}

// TestStreamAudit_XReadIncludesOnlyMatching 守卫 ST-17：仅包含有匹配条目的流。
func TestStreamAudit_XReadIncludesOnlyMatching(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)
	streamAuditSetup(t, s)

	// 有匹配 → 包含
	r, err := s.XRead(nil, -1, -1, "k", "100-3")
	assert.NoError(t, err)
	assert.Equal(t, 1, len(r))

	// 无匹配（last 之后）→ 省略
	r, err = s.XRead(nil, -1, -1, "k", "100-5")
	assert.NoError(t, err)
	assert.Equal(t, 0, len(r))

	// 不存在的 key → 省略
	r, err = s.XRead(nil, -1, -1, "nokey", "0")
	assert.NoError(t, err)
	assert.Equal(t, 0, len(r))
}

// TestStreamAudit_XGroupSemantics 守卫 ST-19/20/21/22/23。
func TestStreamAudit_XGroupSemantics(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	// nokey → 错误
	err := s.XGroupCreate("nokey", "g", "$", false)
	assert.Error(t, err)
	assert.Equal(t, ErrXGroupKeyRequired, err)

	// MKSTREAM → 创建空流
	err = s.XGroupCreate("nk", "g", "$", true)
	assert.NoError(t, err)

	streamAuditSetup(t, s)

	// 重复 CREATE → BUSYGROUP
	err = s.XGroupCreate("k", "g", "0", false)
	assert.NoError(t, err)
	err = s.XGroupCreate("k", "g", "0", false)
	assert.Error(t, err)
	assert.Equal(t, ErrBusyGroup, err)

	// "$" → 解析为当前 last
	groups, err := s.XInfoGroups("k")
	assert.NoError(t, err)
	assert.Equal(t, 1, len(groups))
	err = s.XGroupCreate("k", "g2", "$", false)
	assert.NoError(t, err)
	groups, err = s.XInfoGroups("k")
	assert.NoError(t, err)
	assert.Equal(t, "100-5", groups[1].LastDeliveredID)

	// SETID 缺组 → NOGROUP；"$" → last；显式 → lag 失效
	err = s.XGroupSetID("k", "nog", "0")
	assert.Error(t, err)
	var ncg *ErrNoSuchConsumerGroup
	assert.True(t, errors.As(err, &ncg))

	err = s.XGroupSetID("k", "g2", "$")
	assert.NoError(t, err)
	groups, _ = s.XInfoGroups("k")
	assert.Equal(t, "100-5", groups[1].LastDeliveredID)

	err = s.XGroupSetID("k", "g2", "100-3")
	assert.NoError(t, err)
	groups, _ = s.XInfoGroups("k")
	assert.False(t, groups[1].LagKnown)

	// DESTROY 返回是否真实删除
	destroyed, err := s.XGroupDestroy("k", "g2")
	assert.NoError(t, err)
	assert.True(t, destroyed)
	destroyed, err = s.XGroupDestroy("k", "g2")
	assert.NoError(t, err)
	assert.False(t, destroyed)
}

// TestStreamAudit_XReadGroupPEL 守卫 ST-26：具体 ID 的 PEL 读。
func TestStreamAudit_XReadGroupPEL(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)
	streamAuditSetup(t, s)
	assert.NoError(t, s.XGroupCreate("k", "g", "0", false))

	// ">" 全量投递给 c1（5 条）
	r, err := s.XReadGroup(nil, XReadGroupOptions{
		Group: "g", Consumer: "c1", Block: -1,
		Keys: []string{"k"}, IDs: []string{">"},
	})
	assert.NoError(t, err)
	assert.Equal(t, 1, len(r))
	assert.Equal(t, 5, len(r[0]["k"]))

	// ">" 无新消息 → 不返回
	r, err = s.XReadGroup(nil, XReadGroupOptions{
		Group: "g", Consumer: "c1", Block: -1,
		Keys: []string{"k"}, IDs: []string{">"},
	})
	assert.NoError(t, err)
	assert.Equal(t, 0, len(r))

	// "0" PEL 读：c1 的 PEL（5 条）
	r, err = s.XReadGroup(nil, XReadGroupOptions{
		Group: "g", Consumer: "c1", Block: -1,
		Keys: []string{"k"}, IDs: []string{"0"},
	})
	assert.NoError(t, err)
	assert.Equal(t, 1, len(r))
	assert.Equal(t, 5, len(r[0]["k"]))
	assert.Equal(t, "100-1", r[0]["k"][0].ID)

	// "100-1" PEL 读：只返回其后的（100-2..100-5）
	r, err = s.XReadGroup(nil, XReadGroupOptions{
		Group: "g", Consumer: "c1", Block: -1,
		Keys: []string{"k"}, IDs: []string{"100-1"},
	})
	assert.NoError(t, err)
	assert.Equal(t, 4, len(r[0]["k"]))

	// 其他 consumer 的 PEL 读：空但仍返回流
	r, err = s.XReadGroup(nil, XReadGroupOptions{
		Group: "g", Consumer: "c2", Block: -1,
		Keys: []string{"k"}, IDs: []string{"0"},
	})
	assert.NoError(t, err)
	assert.Equal(t, 1, len(r))
	assert.Equal(t, 0, len(r[0]["k"]))

	// PEL 读不新建 PEL 条目
	pending, err := s.XPending("k", "g")
	assert.NoError(t, err)
	assert.Equal(t, 5, len(pending))
}

// TestStreamAudit_XPendingOrdered 守卫 ST-32/33：有序 + NOGROUP。
func TestStreamAudit_XPendingOrdered(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)
	streamAuditSetup(t, s)
	assert.NoError(t, s.XGroupCreate("k", "g", "0", false))
	_, err := s.XReadGroup(nil, XReadGroupOptions{
		Group: "g", Consumer: "c1", Block: -1,
		Keys: []string{"k"}, IDs: []string{">"},
	})
	assert.NoError(t, err)

	pending, err := s.XPending("k", "g")
	assert.NoError(t, err)
	assert.Equal(t, 5, len(pending))
	for i := 1; i <= 5; i++ {
		assert.Equal(t, formatStreamID(100, int64(i)), pending[i-1].ID)
	}

	// 缺组 → NOGROUP
	_, err = s.XPending("k", "nog")
	assert.Error(t, err)
	var ng *ErrNOGroup
	assert.True(t, errors.As(err, &ng))
}

// TestStreamAudit_XAutoClaimSemantics 守卫 ST-43/44/45/46/47。
func TestStreamAudit_XAutoClaimSemantics(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)
	streamAuditSetup(t, s)
	assert.NoError(t, s.XGroupCreate("k", "g", "0", false))
	_, err := s.XReadGroup(nil, XReadGroupOptions{
		Group: "g", Consumer: "c1", Block: -1,
		Keys: []string{"k"}, IDs: []string{">"},
	})
	assert.NoError(t, err)

	// start 包含（>=）+ 有序 + 游标
	res, err := s.XAutoClaim("k", "g", "c2", 0, "100-1", XAutoClaimOptions{})
	assert.NoError(t, err)
	assert.Equal(t, 5, len(res.ClaimedIDs))
	assert.Equal(t, "100-1", res.ClaimedIDs[0])
	assert.Equal(t, "0-0", res.NextID)

	// COUNT 截断：游标 = 下一个未处理候选
	res, err = s.XAutoClaim("k", "g", "c2", 0, "100-1", XAutoClaimOptions{Count: 2})
	assert.NoError(t, err)
	assert.Equal(t, 2, len(res.ClaimedIDs))
	assert.Equal(t, "100-3", res.NextID)

	// deleted 条目：XDEL 后 PEL 清理 + deleted 清单
	_, xdelErr := s.XDel("k", "100-3")
	assert.NoError(t, xdelErr)
	res, err = s.XAutoClaim("k", "g", "c2", 0, "0-0", XAutoClaimOptions{})
	assert.NoError(t, err)
	assert.Equal(t, 1, len(res.DeletedIDs))
	assert.Equal(t, "100-3", res.DeletedIDs[0])
	for _, id := range res.ClaimedIDs {
		assert.True(t, id != "100-3")
	}
}

// TestStreamAudit_XTrimSemantics 守卫 ST-52/53/55/57/58。
func TestStreamAudit_XTrimSemantics(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)
	streamAuditSetup(t, s)

	// MINID：off-by-one 修复（删除全部 < minID；100-4/100-5 保留）
	trimmed, err := s.XTrim("k", -1, "100-4", 0)
	assert.NoError(t, err)
	assert.Equal(t, int64(3), trimmed)
	n, _ := s.XLen("k")
	assert.Equal(t, int64(2), n)

	// MAXLEN 0 → 全删（Redis 实测：连新条目一并修剪）
	trimmed, err = s.XTrim("k", 0, "", 0)
	assert.NoError(t, err)
	assert.Equal(t, int64(2), trimmed)
	n, _ = s.XLen("k")
	assert.Equal(t, int64(0), n)

	// FirstID 用实际剩余首条目恢复（跨 ts）
	streamAuditSetup(t, s, "k2")
	_, err = s.XTrim("k2", -1, "100-2", 0)
	assert.NoError(t, err)
	info, err := s.XInfo("k2")
	assert.NoError(t, err)
	assert.Equal(t, "100-2", info.FirstID)

	// LIMIT 限制删除条数（k2 当前 4 条：100-2..100-5；MINID 100-4 匹配 100-2/100-3，LIMIT 2 恰好删 2）
	trimmed, err = s.XTrim("k2", -1, "100-4", 2)
	assert.NoError(t, err)
	assert.Equal(t, int64(2), trimmed)
	n, _ = s.XLen("k2")
	assert.Equal(t, int64(2), n) // 4 条删 2 → 2 条
}

// TestStreamAudit_XInfoSemantics 守卫 ST-59/61/62/63。
func TestStreamAudit_XInfoSemantics(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	// no such key
	_, err := s.XInfo("nokey")
	assert.Error(t, err)
	assert.Equal(t, ErrNoSuchKey, err)

	_, err = s.XInfoGroups("nokey")
	assert.Error(t, err)

	_, _, err = s.XInfoConsumersWithPending("nokey", "g")
	assert.Error(t, err)

	streamAuditSetup(t, s)
	assert.NoError(t, s.XGroupCreate("k", "g", "0", false))
	_, err = s.XReadGroup(nil, XReadGroupOptions{
		Group: "g", Consumer: "c1", Count: 2, Block: -1,
		Keys: []string{"k"}, IDs: []string{">"},
	})
	assert.NoError(t, err)

	info, err := s.XInfo("k")
	assert.NoError(t, err)
	assert.Equal(t, int64(5), info.Length)
	assert.Equal(t, int64(5), info.EntriesAdded) // trim/XDEL 不减
	assert.Equal(t, "100-1", info.FirstID)
	assert.Equal(t, "100-5", info.LastID)
	assert.Equal(t, int64(1), info.RadixTreeKeys)
	assert.Equal(t, int64(2), info.RadixTreeNodes)

	// XDEL 后 entries-added 不减、max-deleted 更新
	_, xdelErr := s.XDel("k", "100-1")
	assert.NoError(t, xdelErr)
	info, err = s.XInfo("k")
	assert.NoError(t, err)
	assert.Equal(t, int64(4), info.Length)
	assert.Equal(t, int64(5), info.EntriesAdded)
	assert.Equal(t, "100-1", info.MaxDeletedID)

	// consumers pending 计数
	_, _, err = s.XInfoConsumersWithPending("k", "nog")
	assert.Error(t, err)
	cons, pending, err := s.XInfoConsumersWithPending("k", "g")
	assert.NoError(t, err)
	assert.Equal(t, 1, len(cons))
	assert.Equal(t, int64(2), pending["c1"])
}
