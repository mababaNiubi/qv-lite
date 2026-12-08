package engine

import (
	"sync"
	"time"
)

var (
	cyclesOnce sync.Once
	cyclesRate float64 // thread cycles per second while the thread runs
	cycleSink  float64 // keeps the calibration loop alive
)

// threadCyclesPerSecond calibrates threadCycles against the monotonic clock
// with a busy loop on the calling thread. The busy thread may be taken off
// its core now and then, which would only ever lower the rate, so the
// fastest of a few runs is kept. Where cycles cannot be read it is 0.
func threadCyclesPerSecond() float64 {
	cyclesOnce.Do(func() {
		if threadCycles() == 0 {
			return
		}
		x := 1.0000001
		for r := 0; r < 6; r++ {
			c0, t0 := threadCycles(), time.Now()
			for time.Since(t0) < 100*time.Millisecond {
				for i := 0; i < 1000; i++ {
					x = x*1.0000001 + 1e-9
				}
			}
			c, dt := float64(threadCycles()-c0), time.Since(t0).Seconds()
			if dt > 0 {
				cyclesRate = max(cyclesRate, c/dt)
			}
		}
		cycleSink = x
	})
	return cyclesRate
}

// cyclesToNanos converts a difference of threadCycles to nanoseconds at the
// calibrated rate. It is for comparing runs, not for absolute time.
func cyclesToNanos(c uint64) float64 {
	if r := threadCyclesPerSecond(); r > 0 {
		return float64(c) / r * 1e9
	}
	return 0
}
