package store

// key_audit_fixes_test.go — 通用键命令审核报告
// （docs/audits/key-code-audit-2026-12-21.md）store 层修复项守卫。

import (
	"testing"
	"time"

	"github.com/zeebo/assert"
)

// TestKeyAudit_Store_RenameSameKeyExists 守卫 K-05：同键 RENAME 仅在键存在时 no-op。
func TestKeyAudit_Store_RenameSameKeyExists(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	assert.NoError(t, s.Set("a", "1"))
	assert.NoError(t, s.Rename("a", "a")) // 存在：no-op OK
	v, err := s.Get("a")
	assert.NoError(t, err)
	assert.Equal(t, "1", v)

	err = s.Rename("nokey", "nokey")
	assert.Error(t, err)
	assert.Equal(t, "no such key", err.Error())
}

// TestKeyAudit_Store_RenameExpiredKeys 守卫 K-05：过期源/目标键语义。
func TestKeyAudit_Store_RenameExpiredKeys(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	// 过期源 → no such key（TYPE_ 残留不得被搬走）
	assert.NoError(t, s.Set("src", "1"))
	ok, err := s.ExpireAt("src", time.Now().Unix()-10)
	assert.NoError(t, err)
	_ = ok
	err = s.Rename("src", "dst")
	assert.Error(t, err)
	assert.Equal(t, "no such key", err.Error())

	// 过期目标不阻塞 RENAME 覆盖
	assert.NoError(t, s.Set("src2", "2"))
	assert.NoError(t, s.Set("dst2", "old"))
	_, _ = s.ExpireAt("dst2", time.Now().Unix()-10)
	assert.NoError(t, s.Rename("src2", "dst2"))
	v, err := s.Get("dst2")
	assert.NoError(t, err)
	assert.Equal(t, "2", v)

	// 过期目标不阻塞 RENAMENX
	assert.NoError(t, s.Set("src3", "3"))
	assert.NoError(t, s.Set("dst3", "old"))
	_, _ = s.ExpireAt("dst3", time.Now().Unix()-10)
	done, err := s.RenameNX("src3", "dst3")
	assert.NoError(t, err)
	assert.Equal(t, true, done)
	v, err = s.Get("dst3")
	assert.NoError(t, err)
	assert.Equal(t, "3", v)

	// TTL 随 RENAME 迁移
	assert.NoError(t, s.Set("src4", "4"))
	_, _ = s.Expire("src4", 100)
	assert.NoError(t, s.Rename("src4", "dst4"))
	ttl, err := s.TTL("dst4")
	assert.NoError(t, err)
	assert.True(t, ttl > 90)
}

// TestKeyAudit_Store_RestoreCRC 守卫 K-12：CRC 校验 + payload 错误文案。
func TestKeyAudit_Store_RestoreCRC(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	assert.NoError(t, s.Set("src", "hello"))
	payload, err := s.Dump("src")
	assert.NoError(t, err)
	assert.True(t, len(payload) > 14)

	// 正常回环
	assert.NoError(t, s.Restore("dst", payload, 0, false))
	v, err := s.Get("dst")
	assert.NoError(t, err)
	assert.Equal(t, "hello", v)

	// BUSYKEY
	err = s.Restore("dst", payload, 0, false)
	assert.Error(t, err)
	assert.Equal(t, "BUSYKEY Target key name already exists.", err.Error())

	// REPLACE
	assert.NoError(t, s.Restore("dst", payload, 0, true))

	// 篡改 CRC → Redis payload 文案
	corrupt := make([]byte, len(payload))
	copy(corrupt, payload)
	corrupt[len(corrupt)-1] ^= 0xFF
	err = s.Restore("dst2", corrupt, 0, false)
	assert.Error(t, err)
	assert.Equal(t, "ERR DUMP payload version or checksum are wrong", err.Error())

	// 截断 payload → 同文案
	err = s.Restore("dst3", payload[:10], 0, false)
	assert.Error(t, err)
	assert.Equal(t, "ERR DUMP payload version or checksum are wrong", err.Error())

	// 垃圾 payload → 同文案（旧格式冒号兼容不劫持协议错误）
	err = s.Restore("dst4", []byte("not-a-payload"), 0, false)
	assert.Error(t, err)
	assert.Equal(t, "ERR DUMP payload version or checksum are wrong", err.Error())

	// 带 TTL 恢复
	assert.NoError(t, s.Restore("dst5", payload, time.Minute, false))
	ttl, err := s.TTL("dst5")
	assert.NoError(t, err)
	assert.True(t, ttl > 50)
}
