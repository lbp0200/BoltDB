package server

import (
	"os"
	"runtime"
	"strconv"
	"strings"
	"testing"
)

func TestInfoMemoryRSSUsesProcessResidentPages(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("proc statm assertion is Linux-specific")
	}
	h, _ := setupTestHandler(t)
	defer h.Db.Close()

	info := h.buildInfoResponse("MEMORY")
	if !strings.Contains(info, "used_memory_rss_source:proc_statm\n") {
		t.Fatalf("INFO memory must identify the real RSS source:\n%s", info)
	}
	actual, err := strconv.ParseUint(infoValue(info, "used_memory_rss"), 10, 64)
	if err != nil || actual == 0 {
		t.Fatalf("used_memory_rss = %q, err=%v; want a positive byte count", infoValue(info, "used_memory_rss"), err)
	}
	expected, err := testProcStatmRSS()
	if err != nil {
		t.Fatal(err)
	}
	// Other tests can allocate while INFO is rendered; allow normal RSS movement
	// while still rejecting the old MemStats.Sys approximation.
	tolerance := uint64(64 << 20)
	if actual > expected+tolerance || expected > actual+tolerance {
		t.Fatalf("used_memory_rss=%d, /proc/self/statm=%d, tolerance=%d", actual, expected, tolerance)
	}
}

func infoValue(info, key string) string {
	for line := range strings.SplitSeq(info, "\n") {
		if after, ok := strings.CutPrefix(line, key+":"); ok {
			return after
		}
	}
	return ""
}

func testProcStatmRSS() (uint64, error) {
	data, err := os.ReadFile("/proc/self/statm")
	if err != nil {
		return 0, err
	}
	fields := strings.Fields(string(data))
	if len(fields) < 2 {
		return 0, strconv.ErrSyntax
	}
	pages, err := strconv.ParseUint(fields[1], 10, 64)
	if err != nil {
		return 0, err
	}
	return pages * uint64(os.Getpagesize()), nil
}
