package engine

import (
	"runtime"
	"testing"
	"time"
)

// Use the same monotonic clock for scheduling and every sample boundary.
// The Windows performance counter also resolves calls shorter than a tick.
func mixedLoadClock() func() int64 {
	if runtime.GOOS == "windows" {
		return monotonicNanos
	}
	origin := time.Now()
	return func() int64 { return time.Since(origin).Nanoseconds() }
}

type mixedRead struct{ due, began, end int64 }

type mixedWorstRead struct {
	Index                         int
	BacklogMs, DispatchMs, CallMs float64
	TimerArrivalMs                *float64 `json:",omitempty"`
}

type mixedReadStats struct {
	total, arrival, call mixedLatency
	worst                mixedWorstRead
}

// The two readers issue requests serially. A late start can come from the
// previous request still running or from the reader waking/dispatching late.
// Keep the components and the optional timer control at the same index.
func mixedReadReport(samples, timer []mixedRead) mixedReadStats {
	total := make([]time.Duration, len(samples))
	arrival := make([]time.Duration, len(samples))
	call := make([]time.Duration, len(samples))
	var worst mixedWorstRead
	for i, s := range samples {
		total[i] = time.Duration(s.end - s.due)
		arrival[i] = time.Duration(s.began - s.due)
		call[i] = time.Duration(s.end - s.began)
		if i > 0 && total[i] <= total[worst.Index] {
			continue
		}
		ready := s.due
		if i > 0 {
			ready = max(ready, samples[i-1].end)
		}
		worst = mixedWorstRead{Index: i, BacklogMs: float64(ready-s.due) / 1e6,
			DispatchMs: float64(s.began-ready) / 1e6, CallMs: float64(call[i]) / 1e6}
	}
	if timer != nil && len(samples) > 0 {
		t := timer[worst.Index]
		ms := float64(t.began-t.due) / 1e6
		worst.TimerArrivalMs = &ms
	}
	return mixedReadStats{latencyReport(total), latencyReport(arrival), latencyReport(call), worst}
}

func TestMixedWorstReadUsesOneRequest(t *testing.T) {
	const ms = int64(time.Millisecond)
	samples := []mixedRead{{0, 0, 4 * ms}, {2 * ms, 5 * ms, 7 * ms}, {4 * ms, 11 * ms, 14 * ms}}
	timer := []mixedRead{{0, 20 * ms, 20 * ms}, {2 * ms, 20 * ms, 20 * ms}, {4 * ms, 20 * ms, 20 * ms}}
	report := mixedReadReport(samples, timer)
	w := report.worst
	if w.Index != 2 || w.BacklogMs != 3 || w.DispatchMs != 4 || w.CallMs != 3 || w.TimerArrivalMs == nil || *w.TimerArrivalMs != 16 {
		t.Fatalf("components of slowest request: %+v", w)
	}
	if report.total.Maxms != w.BacklogMs+w.DispatchMs+w.CallMs || report.call.Maxms != 4 {
		t.Fatalf("end-to-end and service maxima: %+v", report)
	}
	first := mixedReadReport(samples[:1], nil).worst
	if first.Index != 0 || first.BacklogMs != 0 || first.CallMs != 4 || first.TimerArrivalMs != nil {
		t.Fatalf("first request without a timer control: %+v", first)
	}
}
