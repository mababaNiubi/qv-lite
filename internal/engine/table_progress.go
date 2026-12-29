package engine

import (
	"sync"
	"sync/atomic"
	"time"
)

// WriteProgress 仅统计本次打开后在线接收的原始点（含重复、后续过期，不含回放）。
// 各阶段独立采样。失败后差额包含未完成的写入，不能用作确认或重试凭证。
// 等待按条件变量实际休眠次数累计，含重新拿锁，可跨写者重叠。
type WriteProgress struct {
	// CheckpointLSN 为本表已提交水位。其余两项属于整个库，不可逐表相加。
	// WALSyncedLSN 仅记本次打开后确认的同步，尚未同步时为零。
	CheckpointLSN, WALSyncedLSN                uint64
	WALRetainedBytes                           int64
	AcceptedRows, PublishedRows, CommittedRows uint64
	AcceptedBatches, PublishedBatches          uint64
	UnpublishedRows, UncommittedRows           uint64 // 接收减发布、发布减提交
	QueueWaits, MemoryWaits, WALWaits          uint64
	QueueWait, MemoryWait, WALWait             time.Duration
	// 只计已提交的合并，按点次累计。重编指输出中没有直搬值列的行。
	MergeInputRows, MergeOutputRows, MergeReencodedRows uint64
	PendingPartitions                                   int // 等待后台检查的分区，可能无需合并
	MergeRunning                                        bool
}

type writeCounters struct {
	accepted, published, batches atomic.Uint64
	queue, memory, wal           waitCounter
}
type waitCounter struct {
	count   atomic.Uint64
	elapsed atomic.Int64
}

func (w *waitCounter) wait(c *sync.Cond) {
	w.count.Add(1)
	start := time.Now()
	c.Wait()
	w.elapsed.Add(int64(time.Since(start)))
}

func (tbl *Table) sampleProgress(s *WriteProgress) {
	if tbl.owner != nil && tbl.owner.journal != nil && tbl.owner.journal.wal != nil {
		w := tbl.owner.journal.wal
		s.WALSyncedLSN = w.DurableThrough()
		s.WALRetainedBytes = w.RetainedSize()
	}
	p := &tbl.progress
	// 已取得提交计数，按流水线逆序取样，避免并发推进导致无符号下溢。
	s.PublishedBatches = p.batches.Load()
	s.PublishedRows = p.published.Load()
	s.AcceptedBatches = tbl.ingest.publication.accepted.Load()
	s.AcceptedRows = p.accepted.Load()
	s.UnpublishedRows = s.AcceptedRows - s.PublishedRows
	s.UncommittedRows = s.PublishedRows - s.CommittedRows
	s.QueueWaits, s.MemoryWaits, s.WALWaits = p.queue.count.Load(), p.memory.count.Load(), p.wal.count.Load()
	s.QueueWait, s.MemoryWait, s.WALWait = time.Duration(p.queue.elapsed.Load()), time.Duration(p.memory.elapsed.Load()), time.Duration(p.wal.elapsed.Load())
	tbl.merge.mu.Lock()
	s.PendingPartitions = len(tbl.merge.pending)
	s.MergeRunning = tbl.merge.running
	tbl.merge.mu.Unlock()
}
