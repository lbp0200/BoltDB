package store

import (
	"bytes"
	"hash/crc64"
	"runtime"
	"strings"
	"testing"

	"github.com/zeebo/assert"
)

// rdbSeal 给 RDB body 追加 0xFF footer + CRC64，生成合法校验和的 payload。
func rdbSeal(body []byte) []byte {
	out := make([]byte, 0, len(body)+9)
	out = append(out, body...)
	out = append(out, 0xFF)
	h := crc64.New(crc64.MakeTable(crc64.ECMA))
	_, _ = h.Write(out)
	out = append(out, h.Sum(nil)...)
	return out
}

func rdbBody(parts ...[]byte) []byte {
	body := []byte("REDIS0009")
	for _, p := range parts {
		body = append(body, p...)
	}
	return body
}

func rdbLen(n uint64) []byte {
	var buf bytes.Buffer
	writeRDBLength(&buf, n)
	return buf.Bytes()
}

func rdbStr(s string) []byte {
	var buf bytes.Buffer
	writeRDBString(&buf, s)
	return buf.Bytes()
}

// rdbHugeSetPayload 声明 length 巨大但内容字节极少的 SET payload（恶意 OOM 向量）。
func rdbHugeSetPayload(length uint64) []byte {
	return rdbSeal(rdbBody(
		[]byte{2}, // SET
		rdbStr("k"),
		rdbLen(length),
		[]byte("x"),
	))
}

// rdbHugeZSetPayload 同上，类型 ZSET（成员结构更大，预分配更危险）。
func rdbHugeZSetPayload(length uint64) []byte {
	return rdbSeal(rdbBody(
		[]byte{4}, // ZSET
		rdbStr("k"),
		rdbLen(length),
		[]byte("x"),
	))
}

// rdbHugeTimeSeriesPayload 同上，类型 16（TIMESERIES with metadata）。
func rdbHugeTimeSeriesPayload(length uint64) []byte {
	return rdbSeal(rdbBody(
		[]byte{16}, // TIMESERIES
		rdbStr("k"),
		rdbStr("{}"),
		rdbLen(length),
		[]byte("x"),
	))
}

// rdbHugeStreamFieldsPayload 同上：stream 单条目声明 numFields 巨大。
func rdbHugeStreamFieldsPayload(numFields uint64) []byte {
	return rdbSeal(rdbBody(
		[]byte{15}, // STREAM with groups
		rdbStr("k"),
		rdbLen(1), // length (entries)
		rdbStr("1-1"),
		rdbStr("1-1"),
		rdbLen(1), // numEntries
		rdbStr("1-1"),
		rdbLen(numFields),
		[]byte("x"),
	))
}

// TestRestoreRejectsTrailingGarbage 守卫基本校验：合法 CRC 但 payload 有尾随垃圾
// 必须被拒绝（对齐 Redis：两种 sanitize 模式均报 DUMP payload 错误）。
func TestRestoreRejectsTrailingGarbage(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)
	assert.NoError(t, s.Set("k", "v"))
	dump, err := s.Dump("k")
	assert.NoError(t, err)

	body := dump[:len(dump)-9]
	payload := rdbSeal(append(append([]byte{}, body...), 0x00))

	err = s.Restore("k2", payload, 0, false)
	assert.True(t, err != nil && strings.Contains(err.Error(), "DUMP payload"))
	err = s.RestoreWithOptions("k3", payload, 0, false, RestoreOptions{DeepValidation: false})
	assert.True(t, err != nil && strings.Contains(err.Error(), "DUMP payload"))
}

// TestRestoreBoundsPreallocWithHugeLength 守卫：恶意 payload 的巨型声明长度不得
// 触发巨额内存预分配（深度校验直接拒绝；非深度模式钳制预分配容量后由读循环报错）。
// 注意：本测试用 process-global MemStats 度量分配，不得与平行测试并发（不能 t.Parallel）。
func TestRestoreBoundsPreallocWithHugeLength(t *testing.T) {
	cases := []struct {
		name    string
		payload []byte
	}{
		{"set", rdbHugeSetPayload(1 << 20)},
		{"zset", rdbHugeZSetPayload(1 << 20)},
		{"timeseries", rdbHugeTimeSeriesPayload(1 << 20)},
		{"stream_fields", rdbHugeStreamFieldsPayload(1 << 20)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, deep := range []bool{true, false} {
				s := setupTestStore(t)
				runtime.GC()
				var before runtime.MemStats
				runtime.ReadMemStats(&before)
				err := s.RestoreWithOptions(
					"k",
					tc.payload,
					0,
					false,
					RestoreOptions{DeepValidation: deep},
				)
				var after runtime.MemStats
				runtime.ReadMemStats(&after)
				assert.True(t, err != nil)
				allocated := after.TotalAlloc - before.TotalAlloc
				// 1<<20 个元素若按声明长度预分配：SET 16MB / ZSET 24MB / TS 16MB。
				const limit = 2 << 20
				if allocated > limit {
					t.Fatalf("deep=%v allocated %d bytes (>%d): huge length preallocated", deep, allocated, limit)
				}
			}
		})
	}
}

// TestRestoreDeepValidationRejectsHugeLengths 守卫深度校验对 0xFFFFFFFF 级声明长度
// 快速拒绝（不分配、不长时间循环）。
func TestRestoreDeepValidationRejectsHugeLengths(t *testing.T) {
	t.Parallel()
	const huge = uint64(0xFFFFFFFF)
	cases := []struct {
		name    string
		payload []byte
	}{
		{"set", rdbHugeSetPayload(huge)},
		{"zset", rdbHugeZSetPayload(huge)},
		{"timeseries", rdbHugeTimeSeriesPayload(huge)},
		{"stream_fields", rdbHugeStreamFieldsPayload(huge)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s := setupTestStore(t)
			err := s.RestoreWithOptions("k", tc.payload, 0, false, RestoreOptions{DeepValidation: true})
			assert.True(t, err != nil && strings.Contains(err.Error(), "DUMP payload"))
			assert.Equal(t, int64(0), s.GetDumpPayloadSanitizations())
		})
	}
}

// TestRestoreSanitizationCounterAndModes 守卫计数只统计成功的深度校验，且复制重放
// 路径按 sanitize-dump-payload 模式（yes 校验 / clients、no 跳过）决定是否深校验。
func TestRestoreSanitizationCounterAndModes(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)
	assert.NoError(t, s.Set("k", "v"))
	dump, err := s.Dump("k")
	assert.NoError(t, err)
	assert.Equal(t, int64(0), s.GetDumpPayloadSanitizations())

	assert.NoError(t, s.RestoreWithOptions("k1", dump, 0, false, RestoreOptions{DeepValidation: true}))
	assert.Equal(t, int64(1), s.GetDumpPayloadSanitizations())
	assert.NoError(t, s.RestoreWithOptions("k2", dump, 0, false, RestoreOptions{DeepValidation: false}))
	assert.Equal(t, int64(1), s.GetDumpPayloadSanitizations())

	// 失败不计数。
	body := dump[:len(dump)-9]
	bad := rdbSeal(append(append([]byte{}, body...), 0x00))
	err = s.RestoreWithOptions("k3", bad, 0, false, RestoreOptions{DeepValidation: true})
	assert.True(t, err != nil)
	assert.Equal(t, int64(1), s.GetDumpPayloadSanitizations())

	// 复制重放语义：默认 yes 校验；clients / no 跳过。
	assert.True(t, s.replicationRestoreDeepValidation())
	s.SetSanitizeDumpPayloadMode("clients")
	assert.False(t, s.replicationRestoreDeepValidation())
	s.SetSanitizeDumpPayloadMode("no")
	assert.False(t, s.replicationRestoreDeepValidation())
	s.SetSanitizeDumpPayloadMode("yes")
	assert.True(t, s.replicationRestoreDeepValidation())
}
