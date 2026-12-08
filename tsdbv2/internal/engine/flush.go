package engine

import (
	"sync"
	"time"
)

// maxSealedMemtables 是等待刷出的内存表上限。队列满时，封表等待有空位。
const maxSealedMemtables = 2

// tableFlush 保存封表队列和刷出任务状态。刷出协程在 mu 内取任务，
// 释放 mu 后再压缩和提交，使写线程可以继续追加到新的活动内存表。
type tableFlush struct {
	mu      sync.Mutex
	cond    *sync.Cond
	queue   []*memtable // 按封表顺序排列，最早的在前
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
func (db *DB) sealLocked() {
	m := db.write.active
	if m.rows == 0 && m.maxSeq == 0 {
		return
	}
	wait0 := monotonicNanos()
	db.flush.mu.Lock()
	blocked := false
	for len(db.flush.queue) >= maxSealedMemtables && db.flush.err == nil {
		blocked = true
		db.flush.cond.Wait()
	}
	err := db.err()
	if err == nil {
		err = db.flush.err
	}
	db.flush.mu.Unlock()
	db.flush.timing.sealed(wait0, blocked)
	if err != nil {
		return
	}
	m.sealedAt = monotonicNanos()
	fresh := db.newActiveMemtable()
	db.write.active = fresh
	db.swap(func(s *snapshot) {
		s.active = fresh
		s.sealed = append([]*memtable{m}, s.sealed...)
	})
	db.flush.mu.Lock()
	db.flush.queue = append(db.flush.queue, m)
	db.flush.cond.Broadcast()
	db.flush.mu.Unlock()
}

// Flush 等待调用前已接收的批次发布，再封表并等待后台刷出。
func (db *DB) Flush() error {
	if err := db.waitIngest(); err != nil {
		return err
	}
	if err := db.sealActive(); err != nil {
		return err
	}
	db.flush.mu.Lock()
	defer db.flush.mu.Unlock()
	return db.flush.waitLocked()
}

func (db *DB) sealActive() error {
	db.write.mu.Lock()
	defer db.write.mu.Unlock()
	if err := db.err(); err != nil {
		return err
	}
	db.sealLocked()
	return db.err()
}

func (db *DB) flushLoop() {
	defer db.done.Done()
	db.flush.mu.Lock()
	for {
		for (len(db.flush.queue) == 0 || db.flush.err != nil) && !db.flush.closing {
			db.flush.cond.Wait()
		}
		if db.flush.closing {
			db.flush.queue = nil
			db.flush.cond.Broadcast()
			db.flush.mu.Unlock()
			return
		}
		m := db.flush.queue[0]
		// 队列仍持有底层数组，清空槽位以释放已取出的内存表。
		db.flush.queue[0] = nil
		db.flush.queue = db.flush.queue[1:]
		db.flush.running = true
		db.flush.mu.Unlock()

		start, sealedAt := monotonicNanos(), m.sealedAt
		m.sortNanos = 0
		// 提交会切换快照。刷出任务单独持有一份引用，直到任务结束才释放。
		if db.write.budget != nil {
			m.writeRefs.Add(1)
		}
		err := db.commit(m)
		if db.write.budget != nil {
			db.releaseWriteMemtable(m)
		}
		db.flush.timing.flushed(sealedAt, start, m.sortNanos)

		db.flush.mu.Lock()
		db.flush.running = false
		if err != nil && db.flush.err == nil {
			db.flush.err = err
			db.fail(err)
		}
		db.flush.cond.Broadcast()
		db.notifyWriteBuffer()
	}
}

func (db *DB) ageLoop() {
	defer db.done.Done()
	interval := max(db.opts.FlushInterval/4, time.Millisecond)
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-db.quit:
			return
		case <-t.C:
			db.write.mu.Lock()
			if db.err() == nil && db.write.active.maxSeq > 0 && time.Since(db.write.active.created) >= db.opts.FlushInterval {
				db.sealLocked()
			}
			db.write.mu.Unlock()
		}
	}
}
