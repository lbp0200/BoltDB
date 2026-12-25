package integration

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/lbp0200/BoltDB/internal/backup"
	"github.com/lbp0200/BoltDB/internal/testutil"
	"github.com/zeebo/assert"
)

func saveIntegrationInfoField(t *testing.T, info, field string) string {
	t.Helper()
	for line := range strings.SplitSeq(info, "\n") {
		if after, ok := strings.CutPrefix(strings.TrimSpace(line), field+":"); ok {
			return after
		}
	}
	t.Fatalf("INFO missing field %q in:\n%s", field, info)
	return ""
}

// TestSaveAutoBGSAVEIntegration 端到端验证：默认 save 规则（Redis 默认）、save 规则
// 校验、save "1 1" 自动 BGSAVE、INFO persistence 状态与 RDB 备份落盘。
func TestSaveAutoBGSAVEIntegration(t *testing.T) {
	ctx := t.Context()
	srv := StartIsolatedServer(t)
	backupDir := filepath.Join(t.TempDir(), "backup")
	srv.Handler.Backup = backup.NewBackupManager(srv.DB, backupDir)

	cfg, err := srv.Client.ConfigGet(ctx, "save").Result()
	assert.NoError(t, err)
	assert.Equal(t, "3600 1 300 100 60 10000", cfg["save"])

	_, err = srv.Client.Do(ctx, "CONFIG", "SET", "save", "bad").Result()
	assert.Error(t, err)
	assert.True(t, strings.Contains(err.Error(), "Invalid save parameters"))

	_, err = srv.Client.Do(ctx, "CONFIG", "SET", "save", "1 1").Result()
	assert.NoError(t, err)
	assert.NoError(t, srv.Client.Set(ctx, "auto:key", "v", 0).Err())

	var lastInfo string
	ok := testutil.Poll(ctx, 5*time.Second, func() bool {
		info, err := srv.Client.Info(ctx, "persistence").Result()
		if err != nil {
			return false
		}
		lastInfo = info
		return saveIntegrationInfoField(t, info, "rdb_saves") == "1" &&
			saveIntegrationInfoField(t, info, "rdb_changes_since_last_save") == "0" &&
			saveIntegrationInfoField(t, info, "rdb_bgsave_in_progress") == "0" &&
			saveIntegrationInfoField(t, info, "rdb_last_bgsave_status") == "ok"
	})
	assert.True(t, ok)
	lastSave := saveIntegrationInfoField(t, lastInfo, "rdb_last_save_time")
	ts, err := strconv.ParseInt(lastSave, 10, 64)
	assert.NoError(t, err)
	assert.True(t, ts > 0)

	entries, err := os.ReadDir(backupDir)
	assert.NoError(t, err)
	rdbs := 0
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".rdb") {
			rdbs++
		}
	}
	assert.True(t, rdbs >= 1)

	// BGSAVE 参数/状态响应对齐 Redis。
	_, err = srv.Client.Do(ctx, "BGSAVE", "FOO").Result()
	assert.Error(t, err)
	assert.True(t, strings.Contains(err.Error(), "ERR syntax error"))
}
