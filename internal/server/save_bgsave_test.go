package server

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lbp0200/BoltDB/internal/backup"
	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/lbp0200/BoltDB/internal/testutil"
	"github.com/zeebo/assert"
)

// setupSaveTestHandler 构造带 BackupManager 的 Handler（自动保存需要）。
func setupSaveTestHandler(t *testing.T) (*Handler, *connState, string) {
	t.Helper()
	h, state := setupTestHandler(t)
	backupDir := filepath.Join(t.TempDir(), "backup")
	h.Backup = backup.NewBackupManager(h.Db, backupDir)
	t.Cleanup(func() {
		h.Shutdown()
		h.Backup.Wait()
		_ = h.Db.Close()
	})
	return h, state, backupDir
}

func saveTestConfigValue(t *testing.T, h *Handler, state *connState, name string) string {
	t.Helper()
	resp := adminExec(t, h, state, "CONFIG", "GET", name)
	arr, ok := resp.(*proto.Array)
	if !ok || len(arr.Args) != 2 || string(arr.Args[0]) != name {
		t.Fatalf("CONFIG GET %s = %#v", name, resp)
	}
	return string(arr.Args[1])
}

func saveTestSimpleString(t *testing.T, resp proto.RESP) string {
	t.Helper()
	s, ok := resp.(*proto.SimpleString)
	if !ok {
		t.Fatalf("expected SimpleString, got %#v", resp)
	}
	return string(*s)
}

func saveTestInfoField(t *testing.T, h *Handler, state *connState, section, field string) string {
	t.Helper()
	resp, ok := adminExec(t, h, state, "INFO", section).(*proto.BulkString)
	assert.True(t, ok)
	for line := range strings.SplitSeq(string(*resp), "\n") {
		line = strings.TrimSpace(line)
		if after, isField := strings.CutPrefix(line, field+":"); isField {
			return after
		}
	}
	t.Fatalf("INFO %s missing field %q in:\n%s", section, field, string(*resp))
	return ""
}

func saveTestRDBFiles(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil
	}
	out := make([]string, 0, len(entries))
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".rdb") {
			out = append(out, e.Name())
		}
	}
	return out
}

// TestSaveConfigParsingDefaults 对齐 Redis 8.2.1：默认 save 规则、save 参数校验/
// 规范化、appendonly 仅 no（AOF 未实现明确拒绝 yes）。
func TestSaveConfigParsingDefaults(t *testing.T) {
	t.Parallel()
	h, state := setupTestHandler(t)
	defer h.Db.Close()

	assert.Equal(t, "3600 1 300 100 60 10000", saveTestConfigValue(t, h, state, "save"))
	assert.Equal(t, "no", saveTestConfigValue(t, h, state, "appendonly"))

	for _, tc := range []struct{ in, want string }{
		{"900 1", "900 1"},
		{"100 10 60 10000", "100 10 60 10000"},
		{"900 0", "900 0"},
		{"1 0 60 100", "1 0 60 100"},
		{"+5 2", "5 2"},
		{"", ""},
	} {
		resp := adminExec(t, h, state, "CONFIG", "SET", "save", tc.in)
		assert.Equal(t, proto.OK, resp)
		assert.Equal(t, tc.want, saveTestConfigValue(t, h, state, "save"))
	}

	// 非法：奇数个、非整数、seconds<1、changes<0、空白切割产生空 token。
	for _, bad := range []string{
		"900", "900 x", "900 -1", "0 0", "0 1", "-1 1", "1 2 3",
		" 900 1", "900  1", "900 1 ", "abc 1",
	} {
		resp := adminExec(t, h, state, "CONFIG", "SET", "save", bad)
		adminErr(t, resp, "CONFIG SET failed (possibly related to argument 'save') - Invalid save parameters")
	}
	// 失败不改变已生效值（最后一次成功为 ""）。
	assert.Equal(t, "", saveTestConfigValue(t, h, state, "save"))

	// appendonly：非法值用 Redis 通用文案；yes 明确拒绝（不伪装 AOF 已实现）。
	adminErr(t,
		adminExec(t, h, state, "CONFIG", "SET", "appendonly", "maybe"),
		"CONFIG SET failed (possibly related to argument 'appendonly') - argument must be 'yes' or 'no'")
	adminErr(t,
		adminExec(t, h, state, "CONFIG", "SET", "appendonly", "yes"),
		"not supported")
	assert.Equal(t, "no", saveTestConfigValue(t, h, state, "appendonly"))
	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "appendonly", "no"))
	assert.Equal(t, "no", saveTestConfigValue(t, h, state, "appendonly"))

	// 启动配置：save "" 可显式禁用；非法 save 回退默认；appendonly yes 告警回退 no。
	h2, state2 := setupTestHandler(t)
	defer h2.Db.Close()
	h2.InitRuntimeConfig(map[string]string{"save": ""})
	assert.Equal(t, "", saveTestConfigValue(t, h2, state2, "save"))
	h2.InitRuntimeConfig(map[string]string{"save": "bogus"})
	assert.Equal(t, "3600 1 300 100 60 10000", saveTestConfigValue(t, h2, state2, "save"))
	h2.InitRuntimeConfig(map[string]string{"appendonly": "yes"})
	assert.Equal(t, "no", saveTestConfigValue(t, h2, state2, "appendonly"))
}

// TestSaveDirtyAndPersistenceInfo 验证 INFO persistence 全字段、脏计数（失败写不增、
// 事务入队不增/执行增）、SAVE/BGSAVE/LASTSAVE 状态更新。
func TestSaveDirtyAndPersistenceInfo(t *testing.T) {
	t.Parallel()
	h, state, backupDir := setupSaveTestHandler(t)

	initialSave := saveTestInfoField(t, h, state, "persistence", "rdb_last_save_time")
	assert.True(t, initialSave != "0")
	assert.Equal(t, "0", saveTestInfoField(t, h, state, "persistence", "rdb_changes_since_last_save"))
	assert.Equal(t, "0", saveTestInfoField(t, h, state, "persistence", "rdb_bgsave_in_progress"))
	assert.Equal(t, "ok", saveTestInfoField(t, h, state, "persistence", "rdb_last_bgsave_status"))
	assert.Equal(t, "-1", saveTestInfoField(t, h, state, "persistence", "rdb_last_bgsave_time_sec"))
	assert.Equal(t, "-1", saveTestInfoField(t, h, state, "persistence", "rdb_current_bgsave_time_sec"))
	assert.Equal(t, "0", saveTestInfoField(t, h, state, "persistence", "rdb_saves"))

	adminExec(t, h, state, "SET", "dirty:1", "v")
	assert.Equal(t, "1", saveTestInfoField(t, h, state, "persistence", "rdb_changes_since_last_save"))
	adminExec(t, h, state, "GET", "dirty:1")
	assert.Equal(t, "1", saveTestInfoField(t, h, state, "persistence", "rdb_changes_since_last_save"))
	// 失败写不增加 dirty。
	adminExec(t, h, state, "SET", "dirty:str", "abc")
	adminRsp := adminExec(t, h, state, "INCR", "dirty:str")
	assert.True(t, isErrorResponse(adminRsp))
	assert.Equal(t, "2", saveTestInfoField(t, h, state, "persistence", "rdb_changes_since_last_save"))

	// MULTI 入队不增加 dirty；EXEC 执行后增加。
	assert.Equal(t, proto.OK, adminExec(t, h, state, "MULTI"))
	assert.Equal(t, "QUEUED", saveTestSimpleString(t, adminExec(t, h, state, "SET", "dirty:2", "v")))
	assert.Equal(t, int64(2), h.rdbChangesSinceLastSave())
	assert.True(t, adminExec(t, h, state, "EXEC") != nil)
	assert.Equal(t, "3", saveTestInfoField(t, h, state, "persistence", "rdb_changes_since_last_save"))

	// SAVE 成功：清零 dirty、更新 LASTSAVE、rdb_saves++、落盘文件；不改变 last_bgsave_time_sec。
	beforeSave := saveTestInfoField(t, h, state, "persistence", "rdb_last_save_time")
	assert.Equal(t, proto.OK, adminExec(t, h, state, "SAVE"))
	assert.Equal(t, "0", saveTestInfoField(t, h, state, "persistence", "rdb_changes_since_last_save"))
	afterSave := saveTestInfoField(t, h, state, "persistence", "rdb_last_save_time")
	assert.True(t, afterSave >= beforeSave)
	lastSaveResp, ok := adminExec(t, h, state, "LASTSAVE").(*proto.Integer)
	assert.True(t, ok)
	assert.Equal(t, afterSave, fmt.Sprintf("%d", int64(*lastSaveResp)))
	assert.Equal(t, "1", saveTestInfoField(t, h, state, "persistence", "rdb_saves"))
	assert.Equal(t, "-1", saveTestInfoField(t, h, state, "persistence", "rdb_last_bgsave_time_sec"))
	assert.Equal(t, "ok", saveTestInfoField(t, h, state, "persistence", "rdb_last_bgsave_status"))
	files := saveTestRDBFiles(t, backupDir)
	assert.Equal(t, 1, len(files))

	// BGSAVE：立即返回 started；完成后 dirty 清零、saves++、last_time>=0、当前耗时归 -1。
	adminExec(t, h, state, "SET", "dirty:3", "v")
	assert.Equal(t, "1", saveTestInfoField(t, h, state, "persistence", "rdb_changes_since_last_save"))
	assert.Equal(t, "Background saving started", saveTestSimpleString(t, adminExec(t, h, state, "BGSAVE")))
	ok = testutil.Poll(t.Context(), 5*time.Second, func() bool {
		return saveTestInfoField(t, h, state, "persistence", "rdb_bgsave_in_progress") == "0" &&
			saveTestInfoField(t, h, state, "persistence", "rdb_saves") == "2"
	})
	assert.True(t, ok)
	assert.Equal(t, "0", saveTestInfoField(t, h, state, "persistence", "rdb_changes_since_last_save"))
	assert.Equal(t, "-1", saveTestInfoField(t, h, state, "persistence", "rdb_current_bgsave_time_sec"))
	assert.True(t, saveTestInfoField(t, h, state, "persistence", "rdb_last_bgsave_time_sec") != "-1")
	assert.Equal(t, "ok", saveTestInfoField(t, h, state, "persistence", "rdb_last_bgsave_status"))
}

// TestSaveCommandValidation 对齐 Redis：SAVE/LASTSAVE 多余参数 arity 错误；
// BGSAVE 仅接受空参数或 SCHEDULE；BGSAVE 在 EXEC 内返回 scheduled。
func TestSaveCommandValidation(t *testing.T) {
	t.Parallel()
	h, state, _ := setupSaveTestHandler(t)

	adminErr(t, adminExec(t, h, state, "SAVE", "extra"), "wrong number of arguments for 'save' command")
	adminErr(t, adminExec(t, h, state, "LASTSAVE", "extra"), "wrong number of arguments for 'lastsave' command")
	adminErr(t, adminExec(t, h, state, "BGSAVE", "FOO"), "ERR syntax error")
	adminErr(t, adminExec(t, h, state, "BGSAVE", "SCHEDULE", "x"), "ERR syntax error")
	assert.Equal(t, "Background saving started",
		saveTestSimpleString(t, adminExec(t, h, state, "BGSAVE", "SCHEDULE")))
	ok := testutil.Poll(t.Context(), 5*time.Second, func() bool {
		return saveTestInfoField(t, h, state, "persistence", "rdb_bgsave_in_progress") == "0"
	})
	assert.True(t, ok)

	assert.Equal(t, proto.OK, adminExec(t, h, state, "MULTI"))
	assert.Equal(t, "QUEUED", saveTestSimpleString(t, adminExec(t, h, state, "BGSAVE")))
	execResp, ok := adminExec(t, h, state, "EXEC").(*proto.NestedArray)
	assert.True(t, ok && len(execResp.Elems) == 1)
	assert.Equal(t, "Background saving scheduled", saveTestSimpleString(t, execResp.Elems[0]))
}

// TestAutoSaveRuleTrigger 验证 save "1 1" 自动 BGSAVE：只读命令不触发、写入后
// 约 1s 触发并清零 dirty/落盘。
func TestAutoSaveRuleTrigger(t *testing.T) {
	t.Parallel()
	h, state, backupDir := setupSaveTestHandler(t)
	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "save", "1 1"))

	// 只有 GET（dirty=0）不应触发。
	adminExec(t, h, state, "GET", "missing")
	time.Sleep(1300 * time.Millisecond)
	assert.Equal(t, "0", saveTestInfoField(t, h, state, "persistence", "rdb_saves"))

	// 写 1 个 key 满足 dirty >= 1；距 startup lastsave > 1s 后触发。
	start := time.Now()
	adminExec(t, h, state, "SET", "auto:1", "v")
	ok := testutil.Poll(t.Context(), 5*time.Second, func() bool {
		return saveTestInfoField(t, h, state, "persistence", "rdb_saves") == "1" &&
			saveTestInfoField(t, h, state, "persistence", "rdb_bgsave_in_progress") == "0"
	})
	assert.True(t, ok)
	assert.True(t, time.Since(start) < 4*time.Second)
	assert.Equal(t, "0", saveTestInfoField(t, h, state, "persistence", "rdb_changes_since_last_save"))
	assert.True(t, len(saveTestRDBFiles(t, backupDir)) >= 1)

	// 禁用后不再自动保存。
	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "save", ""))
	adminExec(t, h, state, "SET", "auto:2", "v")
	time.Sleep(1400 * time.Millisecond)
	assert.Equal(t, "1", saveTestInfoField(t, h, state, "persistence", "rdb_saves"))
}

// TestAutoSaveRuleChangesAndMultiRule 验证 changes 阈值与多规则 OR 语义。
func TestAutoSaveRuleChangesAndMultiRule(t *testing.T) {
	t.Parallel()
	h, state, _ := setupSaveTestHandler(t)
	// 规则 1：1 秒内 5 次变更才保存。
	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "save", "1 5"))
	for i := range 4 {
		adminExec(t, h, state, "SET", fmt.Sprintf("thr:%d", i), "v")
	}
	time.Sleep(1300 * time.Millisecond)
	assert.Equal(t, "0", saveTestInfoField(t, h, state, "persistence", "rdb_saves"))
	adminExec(t, h, state, "SET", "thr:4", "v")
	ok := testutil.Poll(t.Context(), 4*time.Second, func() bool {
		return saveTestInfoField(t, h, state, "persistence", "rdb_saves") == "1" &&
			saveTestInfoField(t, h, state, "persistence", "rdb_bgsave_in_progress") == "0"
	})
	assert.True(t, ok)

	// 多规则 OR："1 100 2 1" 在 1 次变更下应按第二条（2s,1）触发，而非等待 100 次。
	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "save", "1 100 2 1"))
	start := time.Now()
	adminExec(t, h, state, "SET", "multi:1", "v")
	ok = testutil.Poll(t.Context(), 5*time.Second, func() bool {
		return saveTestInfoField(t, h, state, "persistence", "rdb_saves") == "2" &&
			saveTestInfoField(t, h, state, "persistence", "rdb_bgsave_in_progress") == "0"
	})
	assert.True(t, ok)
	// 2 秒规则（严格 >）至少等待 ~1s 以上，且 5s 内完成。
	assert.True(t, time.Since(start) >= 900*time.Millisecond)
}

// TestAutoSaveFailureRetry 验证失败：状态置 err、dirty/lastsave 不变；5 秒后自动重试
// 并在目标可写后成功。
func TestAutoSaveFailureRetry(t *testing.T) {
	t.Parallel()
	h, state := setupTestHandler(t)
	parent := t.TempDir()
	backupDir := filepath.Join(parent, "backup")
	// 用普通文件占住 backupDir，MkdirAll 失败 → 保存失败。
	assert.NoError(t, os.WriteFile(backupDir, []byte("block"), 0o600))
	h.Backup = backup.NewBackupManager(h.Db, backupDir)
	t.Cleanup(func() {
		h.Shutdown()
		h.Backup.Wait()
		_ = h.Db.Close()
	})
	initialSave := saveTestInfoField(t, h, state, "persistence", "rdb_last_save_time")
	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "save", "1 1"))
	adminExec(t, h, state, "SET", "fail:1", "v")

	ok := testutil.Poll(t.Context(), 5*time.Second, func() bool {
		return saveTestInfoField(t, h, state, "persistence", "rdb_last_bgsave_status") == "err" &&
			saveTestInfoField(t, h, state, "persistence", "rdb_saves") == "1"
	})
	assert.True(t, ok)
	assert.Equal(t, initialSave, saveTestInfoField(t, h, state, "persistence", "rdb_last_save_time"))
	assert.Equal(t, "1", saveTestInfoField(t, h, state, "persistence", "rdb_changes_since_last_save"))

	// 解除故障；5 秒重试延迟后自动重试成功。
	assert.NoError(t, os.Remove(backupDir))
	ok = testutil.Poll(t.Context(), 9*time.Second, func() bool {
		return saveTestInfoField(t, h, state, "persistence", "rdb_last_bgsave_status") == "ok" &&
			saveTestInfoField(t, h, state, "persistence", "rdb_saves") == "2" &&
			saveTestInfoField(t, h, state, "persistence", "rdb_changes_since_last_save") == "0"
	})
	assert.True(t, ok)
	assert.True(t, len(saveTestRDBFiles(t, backupDir)) >= 1)
}

// TestAutoSaveStopsOnShutdown 验证 Shutdown 停止调度：即使规则为 "1 0"（无写也保存），
// 关闭后不再产生保存。
func TestAutoSaveStopsOnShutdown(t *testing.T) {
	t.Parallel()
	h, state := setupTestHandler(t)
	backupDir := filepath.Join(t.TempDir(), "backup")
	h.Backup = backup.NewBackupManager(h.Db, backupDir)
	assert.Equal(t, proto.OK, adminExec(t, h, state, "CONFIG", "SET", "save", "1 0"))
	ok := testutil.Poll(t.Context(), 5*time.Second, func() bool {
		return saveTestInfoField(t, h, state, "persistence", "rdb_saves") == "1"
	})
	assert.True(t, ok)
	h.Shutdown()
	filesAfterShutdown := len(saveTestRDBFiles(t, backupDir))
	assert.True(t, filesAfterShutdown >= 1)
	time.Sleep(1500 * time.Millisecond)
	// Shutdown 后调度 goroutine 已停止：即使规则 "1 0" 到期也不产生新文件。
	assert.Equal(t, filesAfterShutdown, len(saveTestRDBFiles(t, backupDir)))
	_ = h.Db.Close()
}
