package server

import (
	"bufio"
	"bytes"
	"strings"
	"testing"

	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/lbp0200/BoltDB/internal/replication"
	"github.com/zeebo/assert"
)

func replicationAuditManager(t *testing.T, h *Handler) {
	t.Helper()
	if h.Replication == nil {
		h.Replication = replication.NewReplicationManager(h.Db)
	}
}

func TestReplicationAudit_RoleMasterShapeAndArity(t *testing.T) {
	t.Parallel()
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	resp := adminExec(t, h, state, "ROLE")
	arr, ok := resp.(*proto.NestedArray)
	if !ok || len(arr.Elems) != 3 {
		t.Fatalf("ROLE master must have 3 elements, got %#v", resp)
	}
	role, ok := arr.Elems[0].(*proto.BulkString)
	assert.True(t, ok)
	assert.Equal(t, "master", string(*role))
	offset, ok := arr.Elems[1].(*proto.Integer)
	assert.True(t, ok)
	assert.Equal(t, int64(0), int64(*offset))
	replicas, ok := arr.Elems[2].(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 0, len(replicas.Elems))
	adminErr(t, adminExec(t, h, state, "ROLE", "x"), "wrong number of arguments for 'role' command")
}

func TestReplicationAudit_RoleMasterReplicaRows(t *testing.T) {
	t.Parallel()
	slave := &replication.SlaveConnection{Addr: "127.0.0.1:6380"}
	slave.UpdateReplAckTS(42)
	rows := roleMasterReplicas([]*replication.SlaveConnection{slave})
	if len(rows.Elems) != 1 {
		t.Fatalf("want one replica row, got %d", len(rows.Elems))
	}
	row, ok := rows.Elems[0].(*proto.NestedArray)
	assert.True(t, ok)
	assert.Equal(t, 3, len(row.Elems))
	port, ok := row.Elems[1].(*proto.BulkString)
	assert.True(t, ok)
	assert.Equal(t, "6380", string(*port))
	ack, ok := row.Elems[2].(*proto.Integer)
	assert.True(t, ok)
	assert.Equal(t, int64(42), int64(*ack))
}

func TestReplicationAudit_RoleSlaveShape(t *testing.T) {
	t.Parallel()
	h, state := setupTestHandler(t)
	defer h.Db.Close()
	replicationAuditManager(t, h)
	h.Replication.SetRole(replication.RoleSlave)
	h.Replication.SetMasterAddr("127.0.0.1:6379")

	resp := adminExec(t, h, state, "ROLE")
	arr, ok := resp.(*proto.NestedArray)
	if !ok || len(arr.Elems) != 5 {
		t.Fatalf("ROLE slave must have 5 elements, got %#v", resp)
	}
	link, ok := arr.Elems[3].(*proto.BulkString)
	assert.True(t, ok)
	assert.Equal(t, "connect", string(*link))
	offset, ok := arr.Elems[4].(*proto.Integer)
	assert.True(t, ok)
	assert.Equal(t, int64(-1), int64(*offset))
}

func TestReplicationAudit_ReplicaOfValidation(t *testing.T) {
	t.Parallel()
	h, state := setupTestHandler(t)
	defer h.Db.Close()
	replicationAuditManager(t, h)

	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"REPLICAOF"}, "wrong number of arguments for 'replicaof' command"},
		{[]string{"REPLICAOF", "NO"}, "wrong number of arguments for 'replicaof' command"},
		{[]string{"REPLICAOF", "NO", "ONE", "x"}, "wrong number of arguments for 'replicaof' command"},
		{[]string{"SLAVEOF", "NO"}, "wrong number of arguments for 'slaveof' command"},
		{[]string{"SLAVEOF", "NO", "ONE", "x"}, "wrong number of arguments for 'slaveof' command"},
		{[]string{"REPLICAOF", "127.0.0.1", "x"}, "ERR Invalid master port"},
		{[]string{"REPLICAOF", "127.0.0.1", "+1"}, "ERR Invalid master port"},
		{[]string{"REPLICAOF", "127.0.0.1", "01"}, "ERR Invalid master port"},
		{[]string{"REPLICAOF", "127.0.0.1", "65536"}, "ERR Invalid master port"},
	} {
		adminErr(t, adminExec(t, h, state, tc.args...), tc.want)
	}
	assert.Equal(t, replication.RoleMaster, h.Replication.GetRole())
	assert.Equal(t, proto.OK, adminExec(t, h, state, "REPLICAOF", "no", "one"))
}

func TestReplicationAudit_WaitNegativeTimeout(t *testing.T) {
	t.Parallel()
	h, state := setupTestHandler(t)
	defer h.Db.Close()
	adminErr(t, adminExec(t, h, state, "WAIT", "0", "-1"), "ERR timeout is negative")
	adminErr(t, adminExec(t, h, state, "WAIT", "+0", "0"), "value is not an integer or out of range")
	adminErr(t, adminExec(t, h, state, "WAIT", "0", "+0"), "timeout is not an integer or out of range")
	assert.Equal(t, proto.NewInteger(0), adminExec(t, h, state, "WAIT", "-1", "0"))
}

func TestReplicationAudit_ReplconfSurfaceAndNoReply(t *testing.T) {
	t.Parallel()
	h, state := setupTestHandler(t)
	defer h.Db.Close()
	replicationAuditManager(t, h)

	assert.Equal(t, proto.OK, adminExec(t, h, state, "REPLCONF"))
	assert.Equal(t, proto.OK, adminExec(t, h, state, "REPLCONF", "CAPA", "eof", "CAPA", "psync2"))
	for _, tc := range [][]string{
		{"REPLCONF", "BOGUS"},
		{"REPLCONF", "LISTENING-PORT"},
		{"REPLCONF", "LISTENING-PORT", "6379", "x"},
		{"REPLCONF", "CAPA"},
		{"REPLCONF", "CAPA", "eof", "psync2"},
		{"REPLCONF", "ACK"},
		{"REPLCONF", "ACK", "0", "1"},
		{"REPLCONF", "GETACK"},
		{"REPLCONF", "GETACK", "*", "x"},
		{"REPLCONF", "NOREPLY"},
	} {
		adminErr(t, adminExec(t, h, state, tc...), "ERR syntax error")
	}
	adminErr(t, adminExec(t, h, state, "REPLCONF", "LISTENING-PORT", "x"), "value is not an integer")
	adminErr(t, adminExec(t, h, state, "REPLCONF", "LISTENING-PORT", "01"), "value is not an integer")
	for _, tc := range [][]string{
		{"REPLCONF", "ACK", "x"},
		{"REPLCONF", "ACK", "0"},
		{"REPLCONF", "GETACK", "*"},
	} {
		_, ok := adminExec(t, h, state, tc...).(*NoReplySignal)
		assert.True(t, ok)
	}
}

func TestReplicationAudit_NoReplyDoesNotSuppressPipeline(t *testing.T) {
	t.Parallel()
	h, state := setupTestHandler(t)
	defer h.Db.Close()
	var out bytes.Buffer
	writer := bufio.NewWriter(&out)
	_, ok := h.writeCommandResponses(state, writer, "127.0.0.1:1", []proto.RESP{
		&NoReplySignal{},
		proto.NewSimpleString("PONG"),
	})
	assert.True(t, ok)
	assert.Equal(t, "+PONG\r\n", out.String())
}

func TestReplicationAudit_FailoverGrammarAndPrecondition(t *testing.T) {
	t.Parallel()
	h, state := setupTestHandler(t)
	defer h.Db.Close()
	replicationAuditManager(t, h)

	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"FAILOVER"}, "FAILOVER requires connected replicas."},
		{[]string{"FAILOVER", "FORCE"}, "FAILOVER requires connected replicas."},
		{[]string{"FAILOVER", "TIMEOUT", "100"}, "FAILOVER requires connected replicas."},
		{[]string{"FAILOVER", "TO", "127.0.0.1", "16379"}, "FAILOVER requires connected replicas."},
		{[]string{"FAILOVER", "ABORT"}, "No failover in progress."},
		{[]string{"FAILOVER", "ABORT", "FORCE"}, "ERR syntax error"},
		{[]string{"FAILOVER", "TO", "127.0.0.1", "16379", "ABORT"}, "ERR syntax error"},
		{[]string{"FAILOVER", "TIMEOUT"}, "ERR syntax error"},
		{[]string{"FAILOVER", "TIMEOUT", "x"}, "value is not an integer or out of range"},
		{[]string{"FAILOVER", "TIMEOUT", "+1"}, "value is not an integer or out of range"},
		{[]string{"FAILOVER", "TIMEOUT", "0"}, "FAILOVER timeout must be greater than 0"},
		{[]string{"FAILOVER", "TO", "127.0.0.1", "x"}, "value is not an integer or out of range"},
		{[]string{"FAILOVER", "TO", "127.0.0.1", "+1"}, "value is not an integer or out of range"},
	} {
		adminErr(t, adminExec(t, h, state, tc.args...), tc.want)
	}
	assert.Equal(t, replication.RoleMaster, h.Replication.GetRole())
}

func TestReplicationAudit_PsyncValidationAndCommandInfo(t *testing.T) {
	t.Parallel()
	h, _ := setupTestHandler(t)
	defer h.Db.Close()
	adminErr(t, h.handlePSyncWithRDB(handlePSyncWithRDBOptions{}), "wrong number of arguments for 'psync' command")
	adminErr(t, h.handlePSyncWithRDB(handlePSyncWithRDBOptions{
		Args: [][]byte{[]byte("?"), []byte("x")},
	}), "value is not an integer or out of range")
	adminErr(t, h.handlePSyncWithRDB(handlePSyncWithRDBOptions{
		Args: [][]byte{[]byte("?"), []byte("+0")},
	}), "value is not an integer or out of range")
	for _, info := range commandRegistry {
		if info.name == "FAILOVER" {
			assert.Equal(t, -1, info.arity)
			return
		}
	}
	t.Fatal("FAILOVER missing from command registry")
}

func TestReplicationAudit_ErrorTextsRemainRESPCompatible(t *testing.T) {
	t.Parallel()
	h, state := setupTestHandler(t)
	defer h.Db.Close()
	resp := adminExec(t, h, state, "ROLE", "unexpected")
	if !strings.HasPrefix(resp.String(), "-ERR ") {
		t.Fatalf("expected RESP error, got %q", resp.String())
	}
}
