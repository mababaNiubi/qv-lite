//go:build windows

package engine

import (
	"syscall"
	"time"
	"unsafe"
)

var (
	kernel32P             = syscall.NewLazyDLL("kernel32.dll")
	getThreadTimesP       = kernel32P.NewProc("GetThreadTimes")
	queryThreadCycleTimeP = kernel32P.NewProc("QueryThreadCycleTime")
)

// threadCPUNanos is the CPU time, user and kernel, of the calling OS
// thread. The worker is locked to one thread, so this is what it costs.
func threadCPUNanos() int64 {
	// The current thread's pseudo-handle is (HANDLE)-2.
	const currentThread = ^uintptr(1)
	var creation, exit, kernel, user syscall.Filetime
	r, _, _ := getThreadTimesP.Call(currentThread, uintptr(unsafe.Pointer(&creation)), uintptr(unsafe.Pointer(&exit)),
		uintptr(unsafe.Pointer(&kernel)), uintptr(unsafe.Pointer(&user)))
	if r == 0 {
		return 0
	}
	ticks := func(t syscall.Filetime) int64 {
		return (int64(t.HighDateTime)<<32 + int64(t.LowDateTime)) * 100
	}
	return (ticks(kernel) + ticks(user)) * int64(time.Nanosecond)
}

// threadCycles is the cycle count of the calling OS thread, as the processor
// books it while the thread runs. Unlike the CPU time it is not quantised to
// the clock interrupt's 15.625 ms, so a short run can be measured; it does
// not convert to nanoseconds exactly, since the rate is not the core's
// frequency at the time. threadCyclesPerSecond calibrates it.
func threadCycles() uint64 {
	const currentThread = ^uintptr(1)
	var cycles uint64
	r, _, _ := queryThreadCycleTimeP.Call(currentThread, uintptr(unsafe.Pointer(&cycles)))
	if r == 0 {
		return 0
	}
	return cycles
}
