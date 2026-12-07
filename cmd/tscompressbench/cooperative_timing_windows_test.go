package main

import (
	"syscall"
	"testing"
	"unsafe"
)

const cooperativeTimingUnit = "cpu-cycles/row"

var queryProcessCycleTime = syscall.NewLazyDLL("kernel32.dll").NewProc("QueryProcessCycleTime")

func cooperativeCounter(t testing.TB) uint64 {
	t.Helper()
	var cycles uint64
	// The current-process pseudo-handle is (HANDLE)-1.
	ok, _, err := queryProcessCycleTime.Call(^uintptr(0), uintptr(unsafe.Pointer(&cycles)))
	if ok == 0 {
		t.Fatal(err)
	}
	return cycles
}
