package main

import (
	"encoding/json"
	"errors"
	"io"
	"strconv"
	"time"
)

type counters struct {
	Completed, Rejected uint64
	Buckets             [32]uint64
}
type sample struct {
	Started   int64  `json:"started_ms"`
	Uptime    int64  `json:"uptime_ms"`
	Points    uint64 `json:"confirmed_points"`
	Pending   int64  `json:"sync_pending_points"`
	Heap      uint64 `json:"heap_bytes"`
	Free      uint64 `json:"free_bytes"`
	Blocked   bool   `json:"writes_blocked"`
	Resources struct {
		OpenDatabases, ResidentTables   int
		MemtableBytes, CachedFrameBytes int64
	}
	Requests map[string]counters
}

func interval(a, b sample) argsMap {
	if b.Started != a.Started || b.Uptime <= a.Uptime || b.Points < a.Points {
		return argsMap{"reset": true}
	}
	sec := float64(b.Uptime-a.Uptime) / 1000
	requests := argsMap{}
	for name, current := range b.Requests {
		prev := a.Requests[name]
		var n, seen, p99 uint64
		for i, v := range current.Buckets {
			n += v - prev.Buckets[i]
		}
		if n > 0 {
			for i, v := range current.Buckets {
				seen += v - prev.Buckets[i]
				if seen*100 >= 99*n {
					p99 = 1 << i
					break
				}
			}
		}
		requests[name] = argsMap{"per_second": float64(current.Completed-prev.Completed) / sec, "rejected": current.Rejected - prev.Rejected, "p99_us": p99}
	}
	return argsMap{"seconds": sec, "points_per_second": float64(b.Points-a.Points) / sec, "pending_points": b.Pending, "heap_bytes": b.Heap, "free_bytes": b.Free, "writes_blocked": b.Blocked, "resources": b.Resources, "requests": requests}
}
func watch(args []string, fetch func() ([]byte, error), out io.Writer) error {
	period, count := 2, 0
	bad := errors.New("watch [seconds 1..3600] [positive count]")
	if len(args) > 2 {
		return bad
	}
	if len(args) > 0 {
		v, e := strconv.Atoi(args[0])
		if e != nil || v < 1 || v > 3600 {
			return bad
		}
		period = v
	}
	if len(args) > 1 {
		v, e := strconv.Atoi(args[1])
		if e != nil || v < 1 {
			return bad
		}
		count = v
	}
	var last sample
	for i := 0; ; i++ {
		raw, e := fetch()
		if e != nil {
			return e
		}
		var cur sample
		if json.Unmarshal(raw, &cur) != nil || cur.Started == 0 || len(cur.Requests) == 0 {
			return errors.New("invalid metrics")
		}
		if i > 0 {
			if e = json.NewEncoder(out).Encode(interval(last, cur)); e != nil {
				return e
			}
			if count == i {
				return nil
			}
		}
		last = cur
		time.Sleep(time.Duration(period) * time.Second)
	}
}
