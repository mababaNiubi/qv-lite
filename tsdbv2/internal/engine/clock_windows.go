//go:build windows

package engine

import (
	"sync"
	"syscall"
	"time"
	"unsafe"
)

// On this machine Go's monotonic clock only advances at timer interrupts,
// about once per millisecond: a 15 microsecond interval reads as 0 in 98% of
// runs and as one tick otherwise. Latencies are therefore measured with the
// performance counter, which runs at 100 ns.

var (
	kernel32 = syscall.NewLazyDLL("kernel32.dll")
	procQPC  = kernel32.NewProc("QueryPerformanceCounter")
	procQPF  = kernel32.NewProc("QueryPerformanceFrequency")

	qpcOnce  sync.Once
	qpcAddr  uintptr
	qpcValid bool
	qpcHz    int64
)

// monotonicNanos returns a high-resolution monotonic time in nanoseconds,
// or falls back to time.Now when the counter is unavailable.
func monotonicNanos() int64 {
	qpcOnce.Do(func() {
		// Addr panics when the procedure is missing, which only ancient
		// Windows lacks; recover and fall back.
		defer func() {
			if recover() != nil {
				qpcValid = false
			}
		}()
		qpcAddr = procQPC.Addr()
		procQPF.Call(uintptr(unsafe.Pointer(&qpcHz)))
		qpcValid = qpcHz > 0
	})
	if !qpcValid {
		return time.Now().UnixNano()
	}
	var c int64
	syscall.SyscallN(qpcAddr, uintptr(unsafe.Pointer(&c)))
	// Split the division so the product cannot overflow.
	return c/qpcHz*1e9 + c%qpcHz*1e9/qpcHz
}

// sinceNanos is the duration from a earlier monotonicNanos reading.
func sinceNanos(earlier int64) time.Duration { return time.Duration(monotonicNanos() - earlier) }
