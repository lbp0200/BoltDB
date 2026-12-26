package replication

import (
	"bytes"
	"errors"
	"testing"

	"github.com/zeebo/assert"
)

type failingRDBWriter struct {
	err error
}

func (w failingRDBWriter) Write([]byte) (int, error) { return 0, w.err }

// TestGenerateRDBToWriterMatchesGenerateRDB 是流式编码的线格式守护：
// 同一数据集的流式输出必须与既有 GenerateRDB 字节完全一致（含 footer CRC）。
func TestGenerateRDBToWriterMatchesGenerateRDB(t *testing.T) {
	t.Parallel()
	src := setupTestStore(t)
	assert.NoError(t, src.Set("stream:string", "value"))
	_, err := src.RPush("stream:list", "a", "b")
	assert.NoError(t, err)
	assert.NoError(t, src.HSet("stream:hash", "field", "value"))
	_, err = src.SAdd("stream:set", "m1", "m2")
	assert.NoError(t, err)
	_, err = src.Expire("stream:string", 3600)
	assert.NoError(t, err)

	expected, err := GenerateRDB(src)
	assert.NoError(t, err)
	var streamed bytes.Buffer
	assert.NoError(t, GenerateRDBToWriter(src, &streamed))
	assert.True(t, bytes.Equal(expected, streamed.Bytes()))

	dst := setupTestStore(t)
	rm := NewReplicationManager(dst)
	defer rm.Stop()
	assert.NoError(t, rm.LoadRDB(streamed.Bytes()))
	value, err := dst.Get("stream:string")
	assert.NoError(t, err)
	assert.Equal(t, "value", value)
}

func TestGenerateRDBToWriterPropagatesError(t *testing.T) {
	t.Parallel()
	src := setupTestStore(t)
	assert.NoError(t, src.Set("stream:error", "value"))
	writeErr := errors.New("injected writer failure")
	err := GenerateRDBToWriter(src, failingRDBWriter{err: writeErr})
	assert.True(t, errors.Is(err, writeErr))
}
