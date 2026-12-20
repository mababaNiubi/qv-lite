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

// threadCPUNanos 返回当前调用 OS 线程累计的用户态+内核态 CPU 时间（写线程已锁 OS 线程）。
func threadCPUNanos() int64 {
	// 当前线程伪句柄在 Windows 上固定为 (HANDLE)-2。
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

// threadCycles 返回当前 OS 线程的 CPU 周期计数（不受 15.625ms 时钟中断量化影响，适合测量短批）。
// 因核心动态调频，不能精确换算纳秒，需由测试侧 threadCyclesPerSecond 标定。
func threadCycles() uint64 {
	const currentThread = ^uintptr(1)
	var cycles uint64
	r, _, _ := queryThreadCycleTimeP.Call(currentThread, uintptr(unsafe.Pointer(&cycles)))
	if r == 0 {
		return 0
	}
	return cycles
}
