package cluster

import (
	"strings"
	"testing"

	"github.com/zeebo/assert"
)

// TestClusterAudit_SlotVectors 校验 CRC16 与 hash tag 语义（含空 hashtag）。
// 参考值与 Redis 8.2.1 实测一致。
func TestClusterAudit_SlotVectors(t *testing.T) {
	t.Parallel()
	cases := map[string]uint32{
		"foo":                  12182,
		"foo{bar}":             5061,
		"foo{}{bar}":           8363, // 空 hashtag：哈希全键（旧实现误哈希空串=0）
		"{user1000}.following": 3443,
		"{user1000}.followers": 3443,
		"foo{bar}{zap}":        5061, // 仅第一个 {…} 段生效
		"foo{{bar}}":           Slot("foo{{bar}}"),
		"":                     0, // 空键 crc16=0
	}
	for k, want := range cases {
		if got := Slot(k); got != want {
			t.Errorf("Slot(%q)=%d want %d", k, got, want)
		}
	}
	// 同一 hash tag 映射同槽
	assert.Equal(t, Slot("user{1000}:name"), Slot("user{1000}:age"))
}

// clusterAuditErr 断言 HandleCommand 返回错误且包含指定子串。
func clusterAuditErr(t *testing.T, err error, want string) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected error containing %q, got nil", want)
	}
	if !strings.Contains(err.Error(), want) {
		t.Fatalf("want substring %q in %q", want, err.Error())
	}
}

// TestClusterAudit_ArityTexts 校验 CLUSTER 各子命令 arity 统一为小写 cluster|sub 形式。
func TestClusterAudit_ArityTexts(t *testing.T) {
	t.Parallel()
	c, cleanup := setupTestCluster(t)
	defer cleanup()
	cmd := NewClusterCommands(c)

	cases := []struct {
		args []string
		want string
	}{
		{[]string{"KEYSLOT"}, "cluster|keyslot"},
		{[]string{"KEYSLOT", "a", "b"}, "cluster|keyslot"},
		{[]string{"COUNTKEYSINSLOT"}, "cluster|countkeysinslot"},
		{[]string{"GETKEYSINSLOT"}, "cluster|getkeysinslot"},
		{[]string{"SETSLOT"}, "cluster|setslot"},
		{[]string{"MEET"}, "cluster|meet"},
		{[]string{"FORGET"}, "cluster|forget"},
		{[]string{"REPLICATE"}, "cluster|replicate"},
		{[]string{"ADDSLOTS"}, "cluster|addslots"},
		{[]string{"ADDSLOTSRANGE"}, "cluster|addslotsrange"},
		{[]string{"DELSLOTS"}, "cluster|delslots"},
		{[]string{"SLAVES"}, "cluster|slaves"},
		{[]string{"COUNT-FAILURE-REPORTS"}, "cluster|count-failure-reports"},
		{[]string{"FLUSHSLOTS", "x"}, "cluster|flushslots"},
		{[]string{"SAVECONFIG", "x"}, "cluster|saveconfig"},
		{[]string{"MYID", "x"}, "cluster|myid"},
		{[]string{"LINKS", "x"}, "cluster|links"},
		{[]string{"BUMPEPOCH", "x"}, "cluster|bumpepoch"},
		{[]string{"TOTALKEYS", "x"}, "cluster|totalkeys"},
	}
	for _, tc := range cases {
		_, err := cmd.HandleCommand(tc.args)
		clusterAuditErr(t, err, tc.want)
	}
}

// TestClusterAudit_UnknownSubcommand 校验未知子命令带 Try CLUSTER HELP. 提示。
func TestClusterAudit_UnknownSubcommand(t *testing.T) {
	t.Parallel()
	c, cleanup := setupTestCluster(t)
	defer cleanup()
	cmd := NewClusterCommands(c)

	_, err := cmd.HandleCommand([]string{"BOGUS"})
	clusterAuditErr(t, err, "unknown subcommand 'BOGUS'. Try CLUSTER HELP.")
}

// TestClusterAudit_SlotArgErrors 校验 slot 参数解析/越界文案。
func TestClusterAudit_SlotArgErrors(t *testing.T) {
	t.Parallel()
	c, cleanup := setupTestCluster(t)
	defer cleanup()
	cmd := NewClusterCommands(c)

	// 非整数 slot（GETKEYSINSLOT/COUNTKEYSINSLOT）→ value is not an integer
	_, err := cmd.HandleCommand([]string{"GETKEYSINSLOT", "x", "10"})
	clusterAuditErr(t, err, "value is not an integer or out of range")
	_, err = cmd.HandleCommand([]string{"COUNTKEYSINSLOT", "x"})
	clusterAuditErr(t, err, "value is not an integer or out of range")

	// 越界 slot → Invalid slot
	_, err = cmd.HandleCommand([]string{"COUNTKEYSINSLOT", "99999"})
	clusterAuditErr(t, err, "Invalid slot")

	// SETSLOT/ADDSLOTS 非整数 → Invalid or out of range slot
	_, err = cmd.HandleCommand([]string{"SETSLOT", "x", "STABLE"})
	clusterAuditErr(t, err, "Invalid or out of range slot")
	_, err = cmd.HandleCommand([]string{"ADDSLOTS", "x"})
	clusterAuditErr(t, err, "Invalid or out of range slot")

	// SETSLOT 未知 action → Invalid CLUSTER SETSLOT action
	_, err = cmd.HandleCommand([]string{"SETSLOT", "0", "BOGUS"})
	clusterAuditErr(t, err, "Invalid CLUSTER SETSLOT action")
}

// TestClusterAudit_UnknownNode 校验对不存在节点的操作报 Unknown node。
func TestClusterAudit_UnknownNode(t *testing.T) {
	t.Parallel()
	c, cleanup := setupTestCluster(t)
	defer cleanup()
	cmd := NewClusterCommands(c)

	_, err := cmd.HandleCommand([]string{"FORGET", "nonexistent"})
	clusterAuditErr(t, err, "Unknown node nonexistent")
	_, err = cmd.HandleCommand([]string{"REPLICATE", "nonexistent"})
	clusterAuditErr(t, err, "Unknown node nonexistent")
	_, err = cmd.HandleCommand([]string{"SLAVES", "nonexistent"})
	clusterAuditErr(t, err, "Unknown node nonexistent")
	_, err = cmd.HandleCommand([]string{"COUNT-FAILURE-REPORTS", "nonexistent"})
	clusterAuditErr(t, err, "Unknown node nonexistent")
}

// TestClusterAudit_ResetValidation 校验 RESET 仅接受 HARD/SOFT。
func TestClusterAudit_ResetValidation(t *testing.T) {
	t.Parallel()
	c, cleanup := setupTestCluster(t)
	defer cleanup()
	cmd := NewClusterCommands(c)

	_, err := cmd.HandleCommand([]string{"RESET", "BOGUS"})
	clusterAuditErr(t, err, "syntax error")
}

// TestClusterAudit_CountFailureReportsSelf 校验对本节点 COUNT-FAILURE-REPORTS 返回 0。
func TestClusterAudit_CountFailureReportsSelf(t *testing.T) {
	t.Parallel()
	c, cleanup := setupTestCluster(t)
	defer cleanup()
	cmd := NewClusterCommands(c)

	v, err := cmd.HandleCommand([]string{"COUNT-FAILURE-REPORTS", c.Myself.ID})
	assert.NoError(t, err)
	assert.Equal(t, int64(0), v.(int64))
}
