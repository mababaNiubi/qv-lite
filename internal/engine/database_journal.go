package engine

import (
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mababaNiubi/qv-lite/internal/wal"
)

// 本文件实现库级共享 WAL 协调器 dbJournal（所有表共用同一份 wal/ 目录）。
// 注意与 table_mem_budget.go 的“表级写内存预算”（Options.WriteBufferBytes）区分：
// 本文件只管【磁盘 WAL 占盘预算】（Options.WALBudgetBytes，默认 4*64 MiB = 256 MiB）。
//
// 生命周期与协作：
//   - newDBJournal 启动 1–2 个后台协程：flushUnderPressure（软水位主动刷表）与可选 syncPeriodically（Options.Sync == Synced）。
//   - 写入前调用方先过 admit()（硬水位 100% 时阻塞新写入；此时不持有任何表锁，不堵刷盘释放日志段）。
//   - 表写线程通过 appendFramed() / append() 直接持 wal.Shared 内部互斥锁写盘，避免额外的 channel 交接、
//     done channel 堆分配与跨协程唤醒开销（单表写路径与旧独立 WAL 一样原地完成追加）。
//   - 表刷盘提交 MANIFEST 后调 checkpoint(tableID, lsn)；只有所有表水位都越过某旧段时，底层 wal.Shared 才回收该段。
//   - 关闭顺序：stopPressure()（停压力刷盘和周期同步并唤醒阻塞写方）→ 各表 close（排干已入队批次）→ close()（关 wal.Shared）。

// databaseWALLimits 由 WALBudgetBytes 推导三个阈值：
//   - segment：单段轮转上限，取 min(64 MiB, hard/4)
//   - soft：   软水位（75%），触发后台主动刷出卡住最老日志段的表
//   - hard：   硬水位（100%），admit() 阻塞新写入直到日志段回收
func databaseWALLimits(opts Options) (segment, soft, hard int64) {
	hard = opts.WALBudgetBytes
	if hard <= 0 {
		hard = 4 * wal.DefaultSegmentBytes
	}
	return max(1, min(wal.DefaultSegmentBytes, hard/4)), hard - hard/4, hard
}

// dbJournal 协调库内所有表对共享 WAL 的写入、同步、盘预算背压与段回收。
type dbJournal struct {
	wal        *wal.Shared
	flush      func(uint32) error
	soft, hard int64
	pressure   chan struct{}
	stopWatch  chan struct{}
	watchers   sync.WaitGroup
	stopOnce   sync.Once
	failure    atomic.Pointer[tableFailure]
	stopping   atomic.Bool
	admission  *sync.Cond
}

func newDBJournal(w *wal.Shared, opts Options, flush func(uint32) error) *dbJournal {
	_, soft, hard := databaseWALLimits(opts)
	j := &dbJournal{
		wal: w, soft: soft, hard: hard, flush: flush,
		pressure:  make(chan struct{}, 1),
		stopWatch: make(chan struct{}),
		admission: sync.NewCond(new(sync.Mutex)),
	}
	j.watchers.Add(1)
	go j.flushUnderPressure()
	if opts.Sync == Synced {
		j.watchers.Add(1)
		go j.syncPeriodically(opts.SyncInterval)
	}
	return j
}

// -----------------------------------------------------------------------------
// 准入控制：硬水位背压发生在拿任何表锁之前，防止反堵负责释段的刷盘任务
// -----------------------------------------------------------------------------

func (j *dbJournal) admit() error { return j.admitTracked(nil) }
func (j *dbJournal) admitTracked(w *waitCounter) error {
	// 常见无压力路径：一次原子读跳过加锁。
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
		// blocker == 0 表示已没有可刷盘的脏表可继续推进，放行避免永久死等。
		if size < j.hard || blocker == 0 {
			return nil
		}
		j.checkPressure()
		if w == nil {
			j.admission.Wait()
		} else {
			w.wait(j.admission)
		}
	}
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

func (j *dbJournal) fail(err error) error {
	if err != nil && j.failure.CompareAndSwap(nil, &tableFailure{err}) {
		j.wakeWriters()
	}
	return err
}

func (j *dbJournal) wakeWriters() {
	j.admission.L.Lock()
	j.admission.Broadcast()
	j.admission.L.Unlock()
}

// -----------------------------------------------------------------------------
// 直写共享 WAL：无 channel 交接，由 wal.Shared 内部锁串行化多表追加
// -----------------------------------------------------------------------------

// appendFramed 在调用方已预留前 SharedFrameHeaderSize(29B) 字节的帧缓冲上零拷贝追加。
// 注意：关库时 stopPressure() 先置 stopping=true，随后各表 close() 仍需排干已入队批次，
// 因此此处只拦截 j.failure，不拦截 j.stopping（与旧 writeLoop 一致；wal.Close 后由 wal.Shared 返回 ErrClosed）。
func (j *dbJournal) appendFramed(tableID, schema uint32, frame []byte) (uint64, error) {
	if f := j.failure.Load(); f != nil {
		return 0, f.err
	}
	lsn, err := j.wal.AppendFramed(tableID, schema, frame)
	if err != nil {
		return 0, j.fail(err)
	}
	j.checkPressure()
	return lsn, nil
}

func (j *dbJournal) append(records []wal.Record) error {
	if f := j.failure.Load(); f != nil {
		return f.err
	}
	if err := j.fail(j.wal.Append(records)); err != nil {
		return err
	}
	j.checkPressure()
	return nil
}

// -----------------------------------------------------------------------------
// 水位检查、同步与关闭
// -----------------------------------------------------------------------------

func (j *dbJournal) checkPressure() {
	if j.wal.RetainedSize() >= j.soft {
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
	err := j.wal.Close()
	if f := j.failure.Load(); f != nil {
		return errors.Join(f.err, err)
	}
	return err
}
