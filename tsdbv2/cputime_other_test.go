//go:build !windows

package tsdbv2

import "time"

// cpuNanos falls back to wall time where the process CPU time is not read.
var cpuStart = time.Now()

func cpuNanos() int64 { return time.Since(cpuStart).Nanoseconds() }
