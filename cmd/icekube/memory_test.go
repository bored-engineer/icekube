package main

import "testing"

func TestHeapLimit(t *testing.T) {
	for raw, want := range map[string]int64{
		"2147483640\n":          1932735276,
		"max\n":                 0,
		"":                      0,
		"0":                     0,
		"9223372036854771712\n": 0, // none, with cgroup v1
	} {
		if got, ok := heapLimit(raw); got != want || ok != (want > 0) {
			t.Errorf("heapLimit(%q) = %d, %t, want %d", raw, got, ok, want)
		}
	}
}
