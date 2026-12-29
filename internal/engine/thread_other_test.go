//go:build !windows

package engine

func threadCycles() uint64 { return 0 }
