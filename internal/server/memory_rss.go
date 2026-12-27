package server

import (
	"os"
	"runtime"
	"strconv"
	"strings"
)

// readProcessRSS returns the process resident set size in bytes and its source.
// Linux exposes the current resident page count through proc statm. Other
// platforms deliberately report unsupported instead of substituting Go's Sys,
// which is runtime address-space reservation rather than process RSS.
func readProcessRSS() (uint64, string) {
	if runtime.GOOS != "linux" {
		return 0, "unsupported"
	}
	data, err := os.ReadFile("/proc/self/statm")
	if err != nil {
		return 0, "error"
	}
	fields := strings.Fields(string(data))
	if len(fields) < 2 {
		return 0, "error"
	}
	pages, err := strconv.ParseUint(fields[1], 10, 64)
	if err != nil {
		return 0, "error"
	}
	pageSize := uint64(os.Getpagesize())
	if pageSize == 0 || pages > ^uint64(0)/pageSize {
		return 0, "error"
	}
	return pages * pageSize, "proc_statm"
}
