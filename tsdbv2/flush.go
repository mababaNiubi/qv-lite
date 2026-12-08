package tsdbv2

import (
	"time"
)

// maxSealedMemtables bounds the memtables waiting for a flush. The worker
// that would exceed it waits, and the callers feel that through the ingest
// queue (ingest.go), which is the other place the write path applies
// backpressure.
const maxSealedMemtables = 2

// sealLocked swaps in an empty memtable and queues the old one. The caller
// holds sealMu, so no block is being appended.
// Writers do not wait for the flush; they only wait when too many memtables
// are already waiting.
func (db *DB) sealLocked() {
	m := db.active
	if m.rows == 0 && m.maxSeq == 0 {
		return
	}
	wait0 := monotonicNanos()
	db.mu.Lock()
	blocked := false
	for len(db.sealedQ) >= maxSealedMemtables && db.flushErr == nil {
		blocked = true
		db.cond.Wait()
	}
	err := db.err()
	if err == nil {
		err = db.flushErr
	}
	db.mu.Unlock()
	db.ftiming.sealed(wait0, blocked)
	if err != nil {
		return
	}
	m.sealedAt = monotonicNanos()
	fresh := db.newActiveMemtable()
	db.active = fresh
	// The snapshot lists m as sealed before the flush goroutine can pick
	// it up, so the two never disagree about who owns it.
	db.swap(func(s *snapshot) {
		s.active = fresh
		s.sealed = append([]*memtable{m}, s.sealed...)
	})
	db.mu.Lock()
	db.sealedQ = append(db.sealedQ, m)
	db.cond.Broadcast()
	db.mu.Unlock()
}

// Flush waits until every point handed over before the call is committed:
// first for the worker, then for the flush of the memtable that holds them.
func (db *DB) Flush() error {
	if err := db.waitIngest(); err != nil {
		return err
	}
	db.sealMu.Lock()
	err := db.sealActive()
	db.sealMu.Unlock()
	if err != nil {
		return err
	}
	db.mu.Lock()
	for (len(db.sealedQ) > 0 || db.flushing) && db.flushErr == nil {
		db.cond.Wait()
	}
	err = db.flushErr
	db.mu.Unlock()
	return err
}

// sealActive seals the active memtable when the DB is healthy. It runs
// under sealMu, which the caller releases even if sealing panics.
func (db *DB) sealActive() error {
	if err := db.err(); err != nil {
		return err
	}
	db.sealLocked()
	return db.err()
}

func (db *DB) flushLoop() {
	defer db.done.Done()
	db.mu.Lock()
	for {
		for (len(db.sealedQ) == 0 || db.flushErr != nil) && !db.closing {
			db.cond.Wait()
		}
		if db.closing {
			db.sealedQ = nil
			db.cond.Broadcast()
			db.mu.Unlock()
			return
		}
		m := db.sealedQ[0]
		// The popped slice keeps its backing array, so the pointer has to go
		// there too, or every memtable committed stays reachable.
		db.sealedQ[0] = nil
		db.sealedQ = db.sealedQ[1:]
		db.flushing = true
		db.mu.Unlock()

		start, sealedAt := monotonicNanos(), m.sealedAt
		m.sortNanos = 0
		if db.writeBudget != nil {
			m.writeRefs.Add(1)
		}
		err := db.commit(m)
		if db.writeBudget != nil {
			db.releaseWriteMemtable(m)
		}
		db.ftiming.flushed(sealedAt, start, m.sortNanos)

		db.mu.Lock()
		db.flushing = false
		if err != nil && db.flushErr == nil {
			db.flushErr = err
			db.fail(err)
		}
		db.cond.Broadcast()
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
			db.sealMu.Lock()
			if db.err() == nil && db.active.maxSeq > 0 && time.Since(db.active.created) >= db.opts.FlushInterval {
				db.sealLocked()
			}
			db.sealMu.Unlock()
		}
	}
}
