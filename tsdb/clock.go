package tsdb

import (
	"sync/atomic"
	"time"
)

// Clock supplies the current wall time used by the engine. Now must be safe
// for concurrent calls, including calls from background flush and cleanup tasks.
type Clock interface {
	Now() time.Time
}

// ClockFunc adapts a function to Clock. A nil function uses the system clock.
type ClockFunc func() time.Time

// Now calls f, or returns time.Now when f is nil.
func (f ClockFunc) Now() time.Time {
	if f == nil {
		return time.Now()
	}
	return f()
}

// clockSource wraps a Clock for atomic storage; a nil pointer means the system
// clock.
type clockSource struct {
	clock Clock
}

// A nil source selects the system clock without requiring initialization.
var registeredClock atomic.Pointer[clockSource]

// RegisterClock replaces the process-wide wall clock for all databases,
// including databases that are already open. Passing nil restores the system
// clock. It is safe to call concurrently with database operations.
//
// This only controls wall time (timestamp validation, expiration and file names).
// Background task intervals, timeouts and elapsed-time measurements continue to
// use Go's system timers.
func RegisterClock(clock Clock) {
	if clock == nil {
		registeredClock.Store(nil)
		return
	}
	registeredClock.Store(&clockSource{clock: clock})
}

// Now returns the registered clock's current time, or time.Now by default.
// Callers generating point timestamps can use it to share the engine's clock.
func Now() time.Time {
	if source := registeredClock.Load(); source != nil {
		return source.clock.Now()
	}
	return time.Now()
}
