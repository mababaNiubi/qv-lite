//go:build windows

package engine

import (
	"sync"
	"syscall"
	"time"
	"unsafe"
)

// Windows 上 Go 单调时钟只在约 1ms 的定时器中断时跳变，15us 间隔大多测出 0。
// 因此延迟探针改用 QueryPerformanceCounter（100ns 级分辨率）。

var (
	kernel32 = syscall.NewLazyDLL("kernel32.dll")
	procQPC  = kernel32.NewProc("QueryPerformanceCounter")
	procQPF  = kernel32.NewProc("QueryPerformanceFrequency")

	qpcOnce  sync.Once
	qpcAddr  uintptr
	qpcValid bool
	qpcHz    int64
)

// monotonicNanos 返回高精度单调纳秒时间戳；计数器不可用时退回 time.Now。
func monotonicNanos() int64 {
	qpcOnce.Do(func() {
		// 仅极老版本 Windows 缺失该符号时会触发 Addr panic，捕获后安全降级。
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
	// 先整除再算余数，避免 c * 1e9 溢出 int64。
	return c/qpcHz*1e9 + c%qpcHz*1e9/qpcHz
}

// sinceNanos 返回距此前 monotonicNanos 读数经过的时长。
func sinceNanos(earlier int64) time.Duration { return time.Duration(monotonicNanos() - earlier) }
