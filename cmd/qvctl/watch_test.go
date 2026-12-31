package main

import "testing"

func TestWatchInterval(t *testing.T) {
	a := sample{Started: 1, Uptime: 10, Points: 4}
	b := sample{Started: 1, Uptime: 2010, Points: 16, Requests: map[string]counters{"query": {Completed: 3, Buckets: [32]uint64{1, 0, 2}}}}
	v := interval(a, b)
	if v["points_per_second"] != float64(6) || v["requests"].(argsMap)["query"].(argsMap)["p99_us"] != uint64(4) {
		t.Fatal(v)
	}
	b.Started++
	if interval(a, b)["reset"] != true {
		t.Fatal("missed restart")
	}
}
