package main

import (
	"math"
	"os"
	"runtime/debug"
	"strconv"
	"strings"
)

// limitMemory makes the garbage collector run more often close to the memory limit of the
// container. By default it lets the heap double, no matter whether that gets the process killed.
func limitMemory() {
	if os.Getenv("GOMEMLIMIT") != "" {
		return
	}
	for _, path := range []string{
		"/sys/fs/cgroup/memory.max",                   // v2
		"/sys/fs/cgroup/memory/memory.limit_in_bytes", // v1
	} {
		if raw, err := os.ReadFile(path); err == nil {
			if limit, ok := heapLimit(string(raw)); ok {
				debug.SetMemoryLimit(limit)
			}
			return
		}
	}
}

// heapLimit leaves a tenth of the limit for what the Go runtime does not know of. It fails if
// there is no limit, which cgroup v1 expresses as a huge one.
func heapLimit(cgroup string) (int64, bool) {
	limit, err := strconv.ParseInt(strings.TrimSpace(cgroup), 10, 64)
	if err != nil || limit <= 0 || limit > math.MaxInt64/2 {
		return 0, false
	}
	return limit / 10 * 9, true
}
