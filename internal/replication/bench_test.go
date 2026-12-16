package replication

import (
	"testing"

	"github.com/lbp0200/BoltDB/internal/store"
)

// BenchmarkSerializeCommand tests serializeCommand performance
func BenchmarkSerializeCommand(b *testing.B) {
	b.ReportAllocs()
	cmd := [][]byte{[]byte("SET"), []byte("key"), []byte("value")}

	b.ResetTimer()
	for b.Loop() {
		serializeCommand(cmd)
	}
}

// BenchmarkGenerateRDB_Empty tests GenerateRDB with empty store
func BenchmarkGenerateRDB_Empty(b *testing.B) {
	b.ReportAllocs()
	testStore, err := store.NewBadgerStore(b.TempDir())
	if err != nil {
		b.Fatalf("NewBadgerStore: %v", err)
	}
	defer testStore.Close()

	b.ResetTimer()
	for b.Loop() {
		GenerateRDB(testStore)
	}
}

// BenchmarkGenerateRDB_WithData tests GenerateRDB with data
func BenchmarkGenerateRDB_WithData(b *testing.B) {
	b.ReportAllocs()
	testStore, err := store.NewBadgerStore(b.TempDir())
	if err != nil {
		b.Fatalf("NewBadgerStore: %v", err)
	}
	defer testStore.Close()

	// Add some data
	for i := range 100 {
		testStore.Set(string(rune('a'+i%26)), "value")
	}

	b.ResetTimer()
	for b.Loop() {
		GenerateRDB(testStore)
	}
}

// BenchmarkReplicationManager_GetRole tests ReplicationManager GetRole
func BenchmarkReplicationManager_GetRole(b *testing.B) {
	b.ReportAllocs()
	testStore, err := store.NewBadgerStore(b.TempDir())
	if err != nil {
		b.Fatalf("NewBadgerStore: %v", err)
	}
	defer testStore.Close()
	rm := NewReplicationManager(testStore)

	b.ResetTimer()
	for b.Loop() {
		rm.GetRole()
	}
}

// BenchmarkReplicationManager_GetSlaves tests ReplicationManager GetSlaves
func BenchmarkReplicationManager_GetSlaves(b *testing.B) {
	b.ReportAllocs()
	testStore, err := store.NewBadgerStore(b.TempDir())
	if err != nil {
		b.Fatalf("NewBadgerStore: %v", err)
	}
	defer testStore.Close()
	rm := NewReplicationManager(testStore)

	b.ResetTimer()
	for b.Loop() {
		rm.GetSlaves()
	}
}
