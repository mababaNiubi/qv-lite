//go:build !windows

package engine

// 非 Windows 平台暂不上报单线程 CPU 时间与周期数。
func threadCPUNanos() int64 { return 0 }

func threadCycles() uint64 { return 0 }
