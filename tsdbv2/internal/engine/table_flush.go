package engine

import (
	"sync"
	"time"
)

// 本文件管理封表与后台刷盘循环：
//   - 触发封表的入口：内存表满 MemtableBytes（table_write.go）、表龄满 FlushInterval（本文件 ageLoop）、
//     显式 Flush()、表级内存预算压力（table_mem_budget.go）、库级 WAL 预算压力（database_journal.go）、关闭（table_close.go）。
//   - 关键顺序：sealLocked 必须先把旧表挂进 snapshot.sealed，再放进 flush.queue，避免切换瞬间查询“把这块数据看丢”。
//   - 队列上限 maxSealedMemtables = 2：刷盘来不及时写线程在 sealLocked 里反压等待，同时刷盘编码本身在 flush.mu 锁外执行。

// maxSealedMemtables 是等待刷出的封存内存表上限。队列满时封表阻塞等待空位。
const maxSealedMemtables = 2

// tableFlush 保存封表队列和刷出任务状态。刷出协程在 mu 内取任务，
// 释放 mu 后再压缩和提交，使写线程可以继续追加到新的活动内存表。
type tableFlush struct {
	mu      sync.Mutex
	cond    *sync.Cond
	queue   []*tableBuffer // 按封表顺序排列，最早的在前
	running bool
	err     error // 首次刷出错误会结束排干等待
	closing bool  // 通知刷出协程退出

	scratch flushScratch // 仅刷出协程使用，打开时由回放流程独占
	timing  flushTiming
}

// waitLocked 等待已排队和正在执行的刷出任务结束。调用者持有 mu，
// 等待期间由 cond 释放 mu，刷出协程仍能更新结果。
func (f *tableFlush) waitLocked() error {
	for (len(f.queue) > 0 || f.running) && f.err == nil {
		f.cond.Wait()
	}
	return f.err
}

// sealLocked 交换活动内存表，把旧表交给后台刷出。调用者持有 write.mu。
// 查询快照先登记封表，刷出协程随后才能取得它。
func (tbl *Table) sealLocked() {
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
	m.sealedAt = monotonicNanos()
	fresh := tbl.newActiveMemtable()
	tbl.write.active = fresh
	tbl.swap(func(s *snapshot) {
		s.active = fresh
		s.sealed = append([]*tableBuffer{m}, s.sealed...)
	})
	tbl.flush.mu.Lock()
	tbl.flush.queue = append(tbl.flush.queue, m)
	tbl.flush.cond.Broadcast()
	tbl.flush.mu.Unlock()
}

// Flush 等待调用前已接收的批次发布，再封表并等待后台刷出。
func (tbl *Table) Flush() error {
	if err := tbl.waitIngest(); err != nil {
		return err
	}
	if err := tbl.sealActive(); err != nil {
		return err
	}
	tbl.flush.mu.Lock()
	defer tbl.flush.mu.Unlock()
	return tbl.flush.waitLocked()
}

func (tbl *Table) sealActive() error {
	tbl.write.mu.Lock()
	defer tbl.write.mu.Unlock()
	if err := tbl.err(); err != nil {
		return err
	}
	tbl.sealLocked()
	return tbl.err()
}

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
		// 队列仍持有底层数组，清空槽位以释放已取出的内存表。
		tbl.flush.queue[0] = nil
		tbl.flush.queue = tbl.flush.queue[1:]
		tbl.flush.running = true
		tbl.flush.mu.Unlock()

		start, sealedAt := monotonicNanos(), m.sealedAt
		m.sortNanos = 0
		// 提交会切换快照。刷出任务单独持有一份引用，直到任务结束才释放。
		if tbl.write.budget != nil {
			m.Retain()
		}
		err := tbl.commit(m)
		if tbl.write.budget != nil {
			tbl.releaseWriteMemtable(m)
		}
		tbl.flush.timing.flushed(sealedAt, start, m.sortNanos)

		tbl.flush.mu.Lock()
		tbl.flush.running = false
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
				tbl.sealLocked()
			}
			tbl.write.mu.Unlock()
		}
	}
}
