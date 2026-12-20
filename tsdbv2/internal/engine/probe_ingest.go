package engine

import "sync/atomic"

// 仅启用 CPU 周期探针的写线程会访问 OS 线程时钟；起止时刻由写线程独占，测试侧只读原子累计计数。
type ingestProfile struct {
	turnStart, workStart, worked uint64
	cpuStart                     int64
	cpuNanos                     atomic.Int64
	cpuCycles, loopCycles        atomic.Uint64
	drainCycles, wrapCycles      atomic.Uint64
}

func (p *ingestProfile) beginTurn() {
	if p != nil {
		p.turnStart = threadCycles()
	}
}

func (p *ingestProfile) beginWork() {
	if p != nil {
		p.cpuStart, p.workStart = threadCPUNanos(), threadCycles()
	}
}

func (p *ingestProfile) endWork() {
	if p != nil {
		p.worked = threadCycles() - p.workStart
		p.cpuNanos.Add(threadCPUNanos() - p.cpuStart)
		p.cpuCycles.Add(p.worked)
	}
}

func (p *ingestProfile) endTurn() {
	if p != nil {
		p.wrapCycles.Add(threadCycles() - p.turnStart - p.worked)
	}
}
