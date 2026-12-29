package store

import (
	"bytes"
	"testing"
	"time"
)

func TestReplPolicyLocalOnlySetWritesNoop(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)
	if err := s.Set("policy:before", "v"); err != nil {
		t.Fatal(err)
	}
	before, err := s.ReplLogEntries()
	if err != nil {
		t.Fatal(err)
	}
	var setErr error
	s.WithLocalOnlyReplication(func() {
		setErr = s.Set("policy:local", "v")
	})
	if setErr != nil {
		t.Fatalf("local-only Set: %v", setErr)
	}
	if got, err := s.Get("policy:local"); err != nil || got != "v" {
		t.Fatalf("local data = %q, %v; want v", got, err)
	}
	after, err := s.ReplLogEntries()
	if err != nil {
		t.Fatal(err)
	}
	if len(after) != len(before)+1 {
		t.Fatalf("REPLLOG entries = %d, want %d", len(after), len(before)+1)
	}
	last := after[len(after)-1]
	if !bytes.Equal(last.Value, noopLogValue()) {
		t.Fatalf("local-only REPLLOG frame = %q, want NOOP", last.Value)
	}
	if prev := after[len(after)-2]; last.TS != prev.TS+1 {
		t.Fatalf("REPLLOG ts gap: %d -> %d", prev.TS, last.TS)
	}
	currentTS, err := s.ReplLogCurrentTS()
	if err != nil {
		t.Fatal(err)
	}
	if currentTS != last.TS {
		t.Fatalf("current ts = %d, want %d", currentTS, last.TS)
	}
}

func TestReplPolicyLocalOnlyLazyLogWritesNoop(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)
	before, err := s.ReplLogEntries()
	if err != nil {
		t.Fatal(err)
	}
	var addErr error
	s.WithLocalOnlyReplication(func() {
		_, _, addErr = s.XAdd("policy:stream", StreamXAddOptions{}, "*", map[string]string{"f": "v"})
	})
	if addErr != nil {
		t.Fatalf("local-only XAdd: %v", addErr)
	}
	if n, err := s.XLen("policy:stream"); err != nil || n != 1 {
		t.Fatalf("stream length = %d, %v; want 1", n, err)
	}
	after, err := s.ReplLogEntries()
	if err != nil {
		t.Fatal(err)
	}
	if len(after) != len(before)+1 {
		t.Fatalf("REPLLOG entries = %d, want %d", len(after), len(before)+1)
	}
	last := after[len(after)-1]
	if !bytes.Equal(last.Value, noopLogValue()) {
		t.Fatalf("lazy local-only REPLLOG frame = %q, want NOOP", last.Value)
	}
}

func TestReplPolicyLocalOnlyPreservesEmptyLogAndFailure(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)
	if err := s.Set("policy:strkey", "v"); err != nil {
		t.Fatal(err)
	}
	before, err := s.ReplLogEntries()
	if err != nil {
		t.Fatal(err)
	}
	var saveErr, pushErr error
	s.WithLocalOnlyReplication(func() {
		saveErr = s.SaveReplID("policy-repl-id")
		_, pushErr = s.LPush("policy:strkey", "x")
	})
	if saveErr != nil {
		t.Fatalf("empty-log SaveReplID inside scope: %v", saveErr)
	}
	if id, err := s.LoadReplID(); err != nil || id != "policy-repl-id" {
		t.Fatalf("repl id = %q, %v; want policy-repl-id", id, err)
	}
	if pushErr == nil {
		t.Fatal("LPush over STRING key unexpectedly succeeded")
	}
	after, err := s.ReplLogEntries()
	if err != nil {
		t.Fatal(err)
	}
	if len(after) <= len(before) {
		t.Fatalf("REPLLOG entries after empty-log + failure = %d, want > %d",
			len(after), len(before))
	}
	for _, e := range after[len(before):] {
		if !bytes.Equal(e.Value, noopLogValue()) {
			t.Fatalf("local-only empty/failed commit frame = %q, want NOOP tombstone", e.Value)
		}
	}
	for i := len(before); i < len(after); i++ {
		if i > 0 && after[i].TS != after[i-1].TS+1 {
			t.Fatalf("REPLLOG ts gap %d -> %d", after[i-1].TS, after[i].TS)
		}
	}
	// 作用域退出后恢复普通复制帧。
	if err := s.Set("policy:after", "v"); err != nil {
		t.Fatal(err)
	}
	final, err := s.ReplLogEntries()
	if err != nil {
		t.Fatal(err)
	}
	if len(final) != len(after)+1 || bytes.Equal(final[len(final)-1].Value, noopLogValue()) ||
		!bytes.Contains(final[len(final)-1].Value, []byte("policy:after")) {
		t.Fatalf("post-scope REPLLOG frame = %q, want data SET", final[len(final)-1].Value)
	}
}

func TestReplPolicyExternalWriteBlocksLocalOnlyScope(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	entered := make(chan struct{})
	release := make(chan struct{})
	localDone := make(chan error, 1)
	go func() {
		var setErr error
		s.WithLocalOnlyReplication(func() {
			setErr = s.Set("policy:local", "v")
			close(entered)
			<-release
		})
		localDone <- setErr
	}()
	<-entered

	extDone := make(chan error, 1)
	go func() {
		s.BeginExternalReplWrite()
		defer s.EndExternalReplWrite()
		extDone <- s.Set("policy:external", "v")
	}()
	select {
	case err := <-extDone:
		close(release)
		<-localDone
		t.Fatalf("external write completed while local-only scope held gate (err=%v)", err)
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	if err := <-localDone; err != nil {
		t.Fatalf("local-only Set: %v", err)
	}
	if err := <-extDone; err != nil {
		t.Fatalf("external Set: %v", err)
	}

	entries, err := s.ReplLogEntries()
	if err != nil {
		t.Fatal(err)
	}
	noops, extFrames := 0, 0
	for _, e := range entries {
		if bytes.Equal(e.Value, noopLogValue()) {
			noops++
			continue
		}
		if bytes.Contains(e.Value, []byte("policy:local")) {
			t.Fatalf("local-only write leaked into data frame: %q", e.Value)
		}
		if bytes.Contains(e.Value, []byte("policy:external")) {
			extFrames++
			continue
		}
		t.Fatalf("unexpected REPLLOG frame ts=%d value=%q", e.TS, e.Value)
	}
	if noops != 1 || extFrames != 1 {
		t.Fatalf("frames: NOOP=%d external=%d, want 1/1", noops, extFrames)
	}
}

// TestReplPolicyLocalOnlyFlushDBPreservesReplLog 回归 local-only FLUSHDB：
// 不能走 ClearAllData 删除旧 REPLLOG（否则从侧 ts 空洞断连/FULLRESYNC，
// 会把本应 local-only 的数据集同步到副本）；旧日志保留、清库帧为连续 NOOP。
func TestReplPolicyLocalOnlyFlushDBPreservesReplLog(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)
	if err := s.Set("flush:seed", "v"); err != nil {
		t.Fatal(err)
	}
	before, err := s.ReplLogEntries()
	if err != nil {
		t.Fatal(err)
	}
	beforeCurrent, err := s.ReplLogCurrentTS()
	if err != nil {
		t.Fatal(err)
	}
	if len(before) == 0 || beforeCurrent == 0 {
		t.Fatal("seed write did not produce REPLLOG baseline")
	}
	var flushErr, setErr error
	s.WithLocalOnlyReplication(func() {
		flushErr = s.FlushDB()
		setErr = s.Set("flush:local", "v")
	})
	if flushErr != nil {
		t.Fatalf("local-only FlushDB: %v", flushErr)
	}
	if setErr != nil {
		t.Fatalf("local-only SET after FlushDB: %v", setErr)
	}
	if exists, err := s.Exists("flush:seed"); err != nil || exists {
		t.Fatalf("local-only FLUSHDB did not clear local seed: exists=%v err=%v", exists, err)
	}
	if got, err := s.Get("flush:local"); err != nil || got != "v" {
		t.Fatalf("local-only SET after FLUSHDB = %q, %v; want v", got, err)
	}
	after, err := s.ReplLogEntries()
	if err != nil {
		t.Fatal(err)
	}
	if len(after) <= len(before)+1 {
		t.Fatalf("local-only FLUSHDB produced too few frames: before=%d after=%d",
			len(before), len(after))
	}
	for i, e := range before {
		if after[i].TS != e.TS || !bytes.Equal(after[i].Value, e.Value) {
			t.Fatalf("old REPLLOG entry %d changed: ts %d -> %d", i, e.TS, after[i].TS)
		}
	}
	if len(after) > 1 && after[0].TS != before[0].TS {
		t.Fatalf("REPLLOG start changed: before=%d after=%d", before[0].TS, after[0].TS)
	}
	for _, e := range after[len(before):] {
		if !bytes.Equal(e.Value, noopLogValue()) {
			t.Fatalf("local-only FLUSHDB/SET frame = %q, want NOOP", e.Value)
		}
	}
	for i := 1; i < len(after); i++ {
		if after[i].TS != after[i-1].TS+1 {
			t.Fatalf("REPLLOG ts gap: %d -> %d", after[i-1].TS, after[i].TS)
		}
	}
	if got, err := s.ReplLogCurrentTS(); err != nil || got != after[len(after)-1].TS {
		t.Fatalf("current ts = %d, %v; want %d", got, err, after[len(after)-1].TS)
	}
	// 普通 SET 继续在保留的日志末尾写数据帧。
	if err := s.Set("flush:external", "v"); err != nil {
		t.Fatal(err)
	}
	final, err := s.ReplLogEntries()
	if err != nil {
		t.Fatal(err)
	}
	last := final[len(final)-1]
	if bytes.Equal(last.Value, noopLogValue()) || !bytes.Contains(last.Value, []byte("flush:external")) {
		t.Fatalf("post-local-only SET frame = %q, want data SET", last.Value)
	}
}
