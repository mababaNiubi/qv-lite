//go:build !windows

package engine

// threadCPUNanos cannot be read per thread here; the worker's CPU time is
// then simply not reported.
func threadCPUNanos() int64 { return 0 }

// threadCycles is not available here either.
func threadCycles() uint64 { return 0 }
