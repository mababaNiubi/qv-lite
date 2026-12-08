package engine

import (
	"errors"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/wal"
)

var ErrClosed = wal.ErrClosed

// Close 停止接收，排干写入和刷出任务，按配置同步，再关闭文件。
func (db *DB) Close() error {
	db.closeMu.Lock()
	defer db.closeMu.Unlock()
	if db.isClosing() {
		return ErrClosed
	}
	// From here on WriteBatch refuses points, and the worker finishes the
	// batches already handed over.
	err := db.stopIngest()
	db.write.mu.Lock()
	db.sealLocked()
	if err == nil {
		err = db.err()
	}
	db.write.mu.Unlock()

	db.flush.mu.Lock()
	flushErr := db.flush.waitLocked()
	if err == nil {
		err = flushErr
	}
	db.flush.closing = true
	db.flush.cond.Broadcast()
	db.flush.mu.Unlock()

	close(db.quit)
	db.done.Wait()
	if err == nil && db.opts.Sync != SyncOff {
		err = db.syncAll()
	}
	db.fail(ErrClosed)
	if cerr := db.closeFiles(); err == nil {
		err = cerr
	}
	return err
}

// errClosed is ErrClosed once Close or abandon has run. The files of a
// closed database are gone, so a read must not reach them.
func (db *DB) errClosed() error {
	if db.isClosing() {
		return ErrClosed
	}
	return nil
}

// isClosing reports whether Close or abandon already stopped the DB.
func (db *DB) isClosing() bool {
	db.flush.mu.Lock()
	defer db.flush.mu.Unlock()
	return db.flush.closing
}

// abandon stops the background goroutines and releases the files without
// flushing anything, which is what a crash leaves behind. It exists for
// crash-injection tests and must not run while a flush is in progress.
func (db *DB) abandon() {
	in := &db.ingest
	in.mu.Lock()
	in.closing, in.abort = true, true
	if in.err == nil {
		in.err = ErrClosed
	}
	in.cond.Broadcast()
	in.mu.Unlock()
	db.fail(ErrClosed)
	db.flush.mu.Lock()
	db.flush.closing = true
	db.flush.cond.Broadcast()
	db.flush.mu.Unlock()
	close(db.quit)
	db.done.Wait()
	db.closeFiles()
}

func (db *DB) syncAll() error {
	if err := db.cat.sync(); err != nil {
		return err
	}
	if err := db.man.sync(); err != nil {
		return err
	}
	if db.shared != nil {
		return db.shared.owner.journal.sync()
	}
	return db.wal.Sync()
}

func (db *DB) closeFiles() error {
	db.filesMu.Lock()
	defer db.filesMu.Unlock()
	db.mergeMu.Lock()
	defer db.mergeMu.Unlock()
	db.flush.scratch = flushScratch{}
	var err error
	if s := db.view.current.Load(); s != nil {
		for _, p := range s.parts {
			err = errors.Join(err, p.close())
		}
		if db.write.budget != nil {
			// Keep a terminal view for writes that raced with Close before
			// they reach admission. Retire the engine's ownership of rows.
			db.swap(func(next *snapshot) {
				next.active, next.sealed, next.parts = nil, nil, nil
			})
			if s.active != nil {
				s.active.Detach()
			}
			for _, m := range s.sealed {
				m.Detach()
			}
			db.write.active = nil
		}
	}
	if db.write.budget != nil {
		db.closeWriteBuffer()
	}
	if db.wal != nil {
		err = errors.Join(err, db.wal.Close())
	}
	if db.cat != nil {
		err = errors.Join(err, db.cat.close())
	}
	if db.man != nil {
		err = errors.Join(err, db.man.close())
	}
	err = errors.Join(err, db.parts.close())
	return errors.Join(err, db.owner.Close())
}
