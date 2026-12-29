//go:build windows

package engine

import (
	"syscall"
	"unsafe"
)

var (
	kernel32P             = syscall.NewLazyDLL("kernel32.dll")
	queryThreadCycleTimeP = kernel32P.NewProc("QueryThreadCycleTime")
)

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
