package engine

import (
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/wal"
)

// databaseWALLimits 根据 WALBudgetBytes（默认 4*64 MiB = 256 MiB）推导：
//   - segment：单段轮转阈值，取 min(64 MiB, hard/4)
//   - soft：   软水位（75%），到达后后台 flushUnderPressure 主动刷出阻塞最老日志段的表
//   - hard：   硬水位（100%），到达后 admit() 阻塞新写入（此时调用方不持有任何表锁，不堵刷盘）
func databaseWALLimits(opts Options) (segment, soft, hard int64) {
	hard = opts.WALBudgetBytes
	if hard <= 0 {
		hard = 4 * wal.DefaultSegmentBytes
	}
	return max(1, min(wal.DefaultSegmentBytes, hard/4)), hard - hard/4, hard
}

type journalWrite struct {
	records []wal.Record
	done    chan error
}

// dbJournal 协调命名库内所有表对共享 WAL 的写入、同步、预算背压与回收触发。
// 每张表最多同时有一个写请求在队列中；writeLoop 会顺手合批（最多 64 个请求或 1 MiB 载荷）。
type dbJournal struct {
	wal        *wal.Shared
	flush      func(uint32) error
	soft, hard int64
	writes     chan journalWrite
	pressure   chan struct{}
	stopWatch  chan struct{}
	watchers   sync.WaitGroup
	stopWrite  chan struct{}
	writeDone  chan struct{}
	stopOnce   sync.Once
	failure    atomic.Pointer[tableFailure]
	stopping   atomic.Bool
	admission  *sync.Cond
}

func newDBJournal(w *wal.Shared, opts Options, flush func(uint32) error) *dbJournal {
	_, soft, hard := databaseWALLimits(opts)
	j := &dbJournal{
		wal: w, soft: soft, hard: hard, flush: flush,
		writes: make(chan journalWrite), pressure: make(chan struct{}, 1),
		stopWatch: make(chan struct{}),
		stopWrite: make(chan struct{}), writeDone: make(chan struct{}),
		admission: sync.NewCond(new(sync.Mutex)),
	}
	go j.writeLoop()
	j.watchers.Add(1)
	go j.flushUnderPressure()
	if opts.Sync == Synced {
		j.watchers.Add(1)
		go j.syncPeriodically(opts.SyncInterval)
	}
	return j
}

func (j *dbJournal) fail(err error) error {
	if err != nil && j.failure.CompareAndSwap(nil, &tableFailure{err}) {
		j.wakeWriters()
	}
	return err
}

func (j *dbJournal) admissionError() error {
	if f := j.failure.Load(); f != nil {
		return f.err
	}
	if j.stopping.Load() {
		return ErrClosed
	}
	return nil
}

// A waiting caller has no ticket or table lock. Previously accepted writes
// and the targeted flush can therefore complete without waiting on it.
func (j *dbJournal) admit() error {
	if j.wal.RetainedSize() < j.hard {
		return j.admissionError()
	}
	j.admission.L.Lock()
	defer j.admission.L.Unlock()
	for {
		if err := j.admissionError(); err != nil {
			return err
		}
		size, blocker := j.wal.Pressure()
		if size < j.hard || blocker == 0 {
			return nil
		}
		j.checkPressure()
		j.admission.Wait()
	}
}

func (j *dbJournal) wakeWriters() {
	j.admission.L.Lock()
	j.admission.Broadcast()
	j.admission.L.Unlock()
}

func (j *dbJournal) append(records []wal.Record) error {
	if f := j.failure.Load(); f != nil {
		return f.err
	}
	req := journalWrite{records, make(chan error, 1)}
	select {
	case <-j.stopWrite:
		return ErrClosed
	case j.writes <- req:
		return <-req.done
	}
}

func writeSize(req journalWrite) int {
	n := 0
	for _, r := range req.records {
		n += len(r.Payload)
	}
	return n
}

func (j *dbJournal) writeLoop() {
	defer close(j.writeDone)
	var group []journalWrite
	var records []wal.Record
	for {
		var first journalWrite
		select {
		case <-j.stopWrite:
			return
		case first = <-j.writes:
		}
		group = append(group[:0], first)
		size := writeSize(first)
	collect:
		for size < 1<<20 && len(group) < 64 {
			select {
			case next := <-j.writes:
				group = append(group, next)
				size += writeSize(next)
			default:
				break collect
			}
		}
		batch := first.records
		if len(group) > 1 {
			for _, req := range group {
				records = append(records, req.records...)
			}
			batch = records
		}
		var err error
		if f := j.failure.Load(); f != nil {
			err = f.err
		} else {
			err = j.fail(j.wal.Append(batch))
		}
		if err == nil {
			j.checkPressure()
		}
		for _, req := range group {
			if len(group) > 1 {
				copy(req.records, batch[:len(req.records)])
				batch = batch[len(req.records):]
			}
			req.done <- err
		}
		clear(group)
		clear(records)
		records = records[:0]
	}
}

func (j *dbJournal) checkPressure() {
	size := j.wal.RetainedSize()
	if size >= j.soft {
		select {
		case j.pressure <- struct{}{}:
		default:
		}
	}
}

func (j *dbJournal) checkpoint(tableID uint32, through uint64) error {
	if err := j.wal.Checkpoint(tableID, through); err != nil {
		return j.fail(err)
	}
	j.checkPressure()
	j.wakeWriters()
	return nil
}

func (j *dbJournal) sync() error {
	return j.syncThrough(0)
}

func (j *dbJournal) syncThrough(lsn uint64) error {
	if f := j.failure.Load(); f != nil {
		return f.err
	}
	return j.fail(j.wal.SyncThrough(lsn))
}

func (j *dbJournal) syncPeriodically(interval time.Duration) {
	defer j.watchers.Done()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-j.stopWatch:
			return
		case <-ticker.C:
			if j.sync() != nil {
				return
			}
		}
	}
}

func (j *dbJournal) flushUnderPressure() {
	defer j.watchers.Done()
	for {
		select {
		case <-j.stopWatch:
			return
		case <-j.pressure:
			size, table := j.wal.Pressure()
			if table != 0 && size >= j.soft {
				if j.fail(j.flush(table)) != nil {
					return
				}
			}
		}
	}
}

func (j *dbJournal) stopPressure() {
	j.stopOnce.Do(func() {
		j.stopping.Store(true)
		j.wakeWriters()
		close(j.stopWatch)
	})
	j.watchers.Wait()
}

func (j *dbJournal) close() error {
	j.stopPressure()
	close(j.stopWrite)
	<-j.writeDone
	err := j.wal.Close()
	if f := j.failure.Load(); f != nil {
		return errors.Join(f.err, err)
	}
	return err
}
