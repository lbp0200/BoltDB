package store

import (
	"fmt"
	"testing"
)

func BenchmarkStringMGet_5(b *testing.B) {
	b.ReportAllocs()
	store := setupTestStoreBenchmark(b)

	for i := range 5 {
		_ = store.Set(fmt.Sprintf("key%d", i), "value")
	}

	keys := []string{"key0", "key1", "key2", "key3", "key4"}

	b.ResetTimer()
	for b.Loop() {
		_, _, _ = store.MGet(keys...)
	}
}

func BenchmarkStringMGet_10(b *testing.B) {
	b.ReportAllocs()
	store := setupTestStoreBenchmark(b)

	for i := range 10 {
		_ = store.Set(fmt.Sprintf("key%d", i), "value")
	}

	keys := make([]string, 10)
	for i := range keys {
		keys[i] = fmt.Sprintf("key%d", i)
	}

	b.ResetTimer()
	for b.Loop() {
		_, _, _ = store.MGet(keys...)
	}
}

func BenchmarkStringMGet_100(b *testing.B) {
	b.ReportAllocs()
	store := setupTestStoreBenchmark(b)

	for i := range 100 {
		_ = store.Set(fmt.Sprintf("key%d", i), "value")
	}

	keys := make([]string, 100)
	for i := range keys {
		keys[i] = fmt.Sprintf("key%d", i)
	}

	b.ResetTimer()
	for b.Loop() {
		_, _, _ = store.MGet(keys...)
	}
}
