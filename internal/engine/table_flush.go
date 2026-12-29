package engine

import (
	"sync"
	"time"
)

// 本文件管理“封表”与“后台刷盘循环”（tableFlush）。
//
// 生命周期与流转：
//   active（tableWrite.active，可边写边发布）
//     ──sealLocked──► snapshot.sealed（对读者立即可见）+ flush.queue（最多 maxSealedMemtables=2）
//     ──flushLoop───► commit(m)（写入 QVP2 → MANIFEST 提交 → 从 snapshot.sealed 移出并换上新 part）
//     ──退出引用────► 若启用 WriteBufferBytes，刷盘任务单独 Retain/Release，等最后一份引用退出才归还额度
//
// 触发封表的全部入口：
//   - 活动内存表 >= MemtableBytes（table_write.go）
//   - 活动表龄 >= FlushInterval（本文件 ageLoop）
//   - 显式 Flush()
//   - 表级写内存预算压力（table_mem_budget.go 的 sealForWritePressure）
//   - 库级共享 WAL 盘预算软水位压力（database_journal.go 的 flushUnderPressure）
//   - 正常关闭（table_close.go）
//
// 关键不变量：
//   - sealLocked 必须【先】把旧表挂入 snapshot.sealed 并换上新 active，【再】放入 flush.queue。
//     若反过来，刷盘协程可能在 snapshot 切换前完成提交并移除它，导致读者短暂看丢数据或重复可见。
//   - flush.mu 只保护队列与 running 状态，真正的排序、压缩和写盘都在 flush.mu 锁外执行，不挡写线程。
//
// 阅读顺序：状态结构与等待辅助 → 封表与显式 Flush → 后台刷盘循环 flushLoop → 超龄封表协程 ageLoop。

// maxSealedMemtables 是等待刷盘的封存内存表队列上限。队列满时封表阻塞等待空位，向写线程传递背压。
const maxSealedMemtables = 2

type sealReason uint8

const (
	sealSize sealReason = iota
	sealAge
	sealExplicit
	sealClose
	sealMemory
	sealWAL
	sealReplay
	sealStore
)

// SealStats 按实际发起切换的入口计数，空表不计。ReachedSize 和 ReachedAge
// 是封表时同时满足的条件，可重叠。容量仅包含表内结构，不能代替进程峰值。
type SealStats struct {
	StorePressure                                                   uint64 // 实例活动表容量触发的封表
	Size, Age, Explicit, Close, MemoryPressure, WALPressure, Replay uint64
	ReachedSize, ReachedAge                                         uint64
	Rows, SeriesSlots                                               uint64
	LastLogicalBytes, LastCapacityBytes, PeakCapacityBytes          int64
	LastChargedBytes, PeakChargedBytes                              int64 // 封表口径，结构容量加变长正文
}

func (tbl *Table) recordSeal(m *tableBuffer, why sealReason) {
	bytes := m.CapacityBytes()
	age := tbl.opts.FlushInterval > 0 && m.maxSeq > 0 && time.Since(m.created) >= tbl.opts.FlushInterval
	tbl.addStat(func(s *Stats) {
		tbl.activeCapacity.Store(0)
		tbl.chargeActive(0)
		m.sealedBytes = bytes
		life := &s.Memtables
		life.SealedBytes += bytes
		life.Sealed++
		life.PeakSealedBytes = max(life.PeakSealedBytes, life.SealedBytes)
		life.PeakNonActiveBytes = max(life.PeakNonActiveBytes, life.SealedBytes+life.RetainedBytes)
		a := &s.Seals
		switch why {
		case sealSize:
			a.Size++
		case sealAge:
			a.Age++
		case sealExplicit:
			a.Explicit++
		case sealClose:
			a.Close++
		case sealMemory:
			a.MemoryPressure++
		case sealWAL:
			a.WALPressure++
		case sealStore:
			a.StorePressure++
		case sealReplay:
			a.Replay++
		}
		charged := m.sealCharge(bytes)
		a.LastChargedBytes = charged
		a.PeakChargedBytes = max(a.PeakChargedBytes, charged)
		if charged >= tbl.opts.MemtableBytes {
			a.ReachedSize++
		}
		if age {
			a.ReachedAge++
		}
		a.Rows += uint64(m.Rows)
		a.SeriesSlots += uint64(m.SeriesCount())
		a.LastLogicalBytes = m.Bytes
		a.LastCapacityBytes = bytes
		a.PeakCapacityBytes = max(a.PeakCapacityBytes, bytes)
	})
}

// tableFlush 保存封表队列和后台刷盘任务状态。
type tableFlush struct {
	mu      sync.Mutex
	cond    *sync.Cond
	queue   []*tableBuffer // 按封表顺序排列，队头最早
	running bool
	// 单表 FIFO。issued 在 write.mu 和 flush.mu 下递增，completed 在 flush.mu 下推进。
	issued, completed uint64
	err               error // 首次刷盘错误会立刻终止所有等待方
	closing           bool  // 兼作表级“是否已开始关闭”标志，见 table_close.go

	scratch flushScratch // 刷盘排序复用工作区：运行期仅 flushLoop 独占，启动阶段由回放流程独占
	timing  flushTiming
}

// waitLocked 等待当前队列及正在执行的刷盘任务全部完成（调用方必须持有 flush.mu）。
func (f *tableFlush) waitLocked() error {
	for (len(f.queue) > 0 || f.running) && f.err == nil {
		f.cond.Wait()
	}
	return f.err
}

// -----------------------------------------------------------------------------
// 封表与显式 Flush
// -----------------------------------------------------------------------------

// sealLocked 交换活动内存表并把旧表交给后台刷盘（调用方必须持有 write.mu）。
func (tbl *Table) sealLocked(why sealReason) {
	m := tbl.write.active
	if m.Rows == 0 && m.maxSeq == 0 {
		return
	}
	wait0 := monotonicNanos()
	tbl.flush.mu.Lock()
	blocked := false
	for len(tbl.flush.queue) >= maxSealedMemtables && tbl.flush.err == nil {
		blocked = true
		tbl.flush.cond.Wait()
	}
	err := tbl.err()
	if err == nil {
		err = tbl.flush.err
	}
	tbl.flush.mu.Unlock()
	tbl.flush.timing.sealed(wait0, blocked)
	if err != nil {
		return
	}
	tbl.recordSeal(m, why)
	if tbl.write.budget != nil {
		tbl.returnWriteBuffer(m.SealBudget())
	}
	m.sealedAt = monotonicNanos()
	fresh := tbl.newActiveMemtable()
	tbl.write.active = fresh
	// 关键顺序：先更新读快照（让旧表进 sealed、新表成 active），再入 flush.queue 交给后台刷盘。
	tbl.swap(func(s *snapshot) {
		s.active = fresh
		s.sealed = append([]*tableBuffer{m}, s.sealed...)
	})
	tbl.flush.mu.Lock()
	tbl.flush.issued++
	tbl.flush.queue = append(tbl.flush.queue, m)
	tbl.flush.cond.Broadcast()
	tbl.flush.mu.Unlock()
}

// Flush 等待调用前的写入发布并完成其所在表代的提交，不追赶之后持续入队的新表。
func (tbl *Table) Flush() error { return tbl.flushThrough(sealExplicit) }

func (tbl *Table) flushThrough(why sealReason) error {
	if err := tbl.waitIngest(); err != nil {
		return err
	}
	tbl.write.mu.Lock()
	if err := tbl.err(); err != nil {
		tbl.write.mu.Unlock()
		return err
	}
	tbl.sealLocked(why)
	target := tbl.flush.issued
	err := tbl.err()
	tbl.write.mu.Unlock()
	if err != nil {
		return err
	}
	return tbl.waitFlushThrough(target)
}

func (tbl *Table) waitFlushThrough(target uint64) error {
	f := &tbl.flush
	f.mu.Lock()
	for f.completed < target && f.err == nil && !f.closing {
		f.cond.Wait()
	}
	if f.completed < target {
		err := f.err
		f.mu.Unlock()
		if err != nil {
			return err
		}
		return ErrClosed
	}
	f.mu.Unlock()
	return tbl.mergeErr()
}

// -----------------------------------------------------------------------------
// 后台刷盘与超龄封表协程
// -----------------------------------------------------------------------------

func (tbl *Table) flushLoop() {
	defer tbl.done.Done()
	tbl.flush.mu.Lock()
	for {
		for (len(tbl.flush.queue) == 0 || tbl.flush.err != nil) && !tbl.flush.closing {
			tbl.flush.cond.Wait()
		}
		if tbl.flush.closing {
			tbl.flush.queue = nil
			tbl.flush.cond.Broadcast()
			tbl.flush.mu.Unlock()
			return
		}
		m := tbl.flush.queue[0]
		// 队列底层数组仍会存在，显式置 nil 释放已取出内存表的指针引用。
		tbl.flush.queue[0] = nil
		tbl.flush.queue = tbl.flush.queue[1:]
		tbl.flush.running = true
		tbl.flush.mu.Unlock()

		start, sealedAt := monotonicNanos(), m.sealedAt
		m.sortNanos = 0
		// 提交过程中会切换读快照；刷盘任务单独持有引用，确保额度在任务结束且无读者后再释放。
		if tbl.write.budget != nil {
			m.Retain()
		}
		pids, err := tbl.commit(m)
		// 提交 L0 后立即释放内存表预算引用，再按需等待硬上限背压，避免合并期间干等额度。
		if tbl.write.budget != nil {
			tbl.releaseWriteMemtable(m)
		}
		if err == nil {
			err = tbl.waitMergeBackpressure(pids)
		}
		tbl.flush.timing.flushed(sealedAt, start, m.sortNanos)

		tbl.flush.mu.Lock()
		tbl.flush.running = false
		if err == nil {
			tbl.flush.completed++
		}
		if err != nil && tbl.flush.err == nil {
			tbl.flush.err = err
			tbl.fail(err)
		}
		tbl.flush.cond.Broadcast()
		tbl.notifyWriteBuffer()
	}
}

func (tbl *Table) ageLoop() {
	defer tbl.done.Done()
	interval := max(tbl.opts.FlushInterval/4, time.Millisecond)
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-tbl.quit:
			return
		case <-t.C:
			tbl.write.mu.Lock()
			if tbl.err() == nil && tbl.write.active.maxSeq > 0 && time.Since(tbl.write.active.created) >= tbl.opts.FlushInterval {
				tbl.sealLocked(sealAge)
			}
			tbl.write.mu.Unlock()
		}
	}
}
