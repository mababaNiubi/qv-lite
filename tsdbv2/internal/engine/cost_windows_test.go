//go:build windows

package engine

import (
	"syscall"
	"time"
	"unsafe"
)

var (
	procTimesP       = kernel32P.NewProc("GetProcessTimes")
	procIOCountersP  = kernel32P.NewProc("GetProcessIoCounters")
	procCycleTimeP   = kernel32P.NewProc("QueryProcessCycleTime")
	threadTimesP     = kernel32P.NewProc("GetThreadTimes")
	kernel32Filetime = 100 * time.Nanosecond
)

// procTimes is the CPU time the process has used, split into the time spent
// in user mode and in kernel mode. Kernel time is what system calls cost.
type procTimes struct{ user, kernel time.Duration }

func processTimes() procTimes {
	h, err := syscall.GetCurrentProcess()
	if err != nil {
		return procTimes{}
	}
	var creation, exit, kernel, user syscall.Filetime
	r, _, _ := procTimesP.Call(uintptr(h), uintptr(unsafe.Pointer(&creation)), uintptr(unsafe.Pointer(&exit)),
		uintptr(unsafe.Pointer(&kernel)), uintptr(unsafe.Pointer(&user)))
	if r == 0 {
		return procTimes{}
	}
	ticks := func(t syscall.Filetime) time.Duration {
		return time.Duration(int64(t.HighDateTime)<<32+int64(t.LowDateTime)) * kernel32Filetime
	}
	return procTimes{ticks(user), ticks(kernel)}
}

// ioCounts is the process's I/O accounting: operations and bytes of file,
// device and pipe reads, writes and everything else (opens, renames...).
// Both engines are measured with this one ruler, from outside.
type ioCounts struct {
	readOps, writeOps, otherOps       uint64
	readBytes, writeBytes, otherBytes uint64
}

func ioCounters() ioCounts {
	h, err := syscall.GetCurrentProcess()
	if err != nil {
		return ioCounts{}
	}
	var c ioCounts
	r, _, _ := procIOCountersP.Call(uintptr(h), uintptr(unsafe.Pointer(&c)))
	if r == 0 {
		return ioCounts{}
	}
	return c
}

// procCycles is the CPU cycle count of all the process's threads. Unlike
// the CPU times, which this machine books in 15.6 ms steps, cycles are
// counted at every context switch, so they are the finer second opinion.
func procCycles() uint64 {
	h, err := syscall.GetCurrentProcess()
	if err != nil {
		return 0
	}
	var c uint64
	r, _, _ := procCycleTimeP.Call(uintptr(h), uintptr(unsafe.Pointer(&c)))
	if r == 0 {
		return 0
	}
	return c
}

// threadTimes is the CPU time of the calling OS thread. A goroutine that
// locked its thread gets its own share of the work this way.
func threadTimes() procTimes {
	// The current thread's pseudo-handle is (HANDLE)-2.
	const currentThread = ^uintptr(1)
	var creation, exit, kernel, user syscall.Filetime
	r, _, _ := threadTimesP.Call(currentThread, uintptr(unsafe.Pointer(&creation)), uintptr(unsafe.Pointer(&exit)),
		uintptr(unsafe.Pointer(&kernel)), uintptr(unsafe.Pointer(&user)))
	if r == 0 {
		return procTimes{}
	}
	ticks := func(t syscall.Filetime) time.Duration {
		return time.Duration(int64(t.HighDateTime)<<32+int64(t.LowDateTime)) * kernel32Filetime
	}
	return procTimes{ticks(user), ticks(kernel)}
}
