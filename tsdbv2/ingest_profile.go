package tsdbv2

import "sync/atomic"

// Only a profiled worker accesses the OS thread clock. The worker owns
// the start times, and the cost tests sample the cumulative counters.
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
