package engine

import (
	"errors"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/wal"
)

var ErrClosed = wal.ErrClosed

// 本文件实现表的正常关闭（close）与模拟崩溃停止（abortWorkers）。
//
// 正常关闭顺序（每一步都依赖前一步完成）：
//  1. 拿 closeMu（阻止与 PrepareTag(s) 并发创建新序列）
//  2. stopIngest()：拒收新批并把已入队批次全部跑完、写 WAL、发布
//  3. sealLocked()：封存最后一张活动内存表
//  4. flush.waitLocked()：等所有封表刷盘完成，再置 flush.closing 通知刷盘协程退出
//  5. close(quit) + done.Wait()：等后台协程全部退出
//  6. 若 Sync != SyncOff，执行 syncAll()；标记 fail(ErrClosed)
//  7. closeFiles()：拿 filesMu 写锁与 mergeMu，确保没有在途查询/同步后关闭所有句柄
func (tbl *Table) close() error {
	tbl.closeMu.Lock()
	defer tbl.closeMu.Unlock()
	if tbl.isClosing() {
		return ErrClosed
	}
	// From here on WriteBatch refuses points, and the worker finishes the
	// batches already handed over.
	err := tbl.stopIngest()
	tbl.write.mu.Lock()
	tbl.sealLocked()
	if err == nil {
		err = tbl.err()
	}
	tbl.write.mu.Unlock()

	tbl.flush.mu.Lock()
	flushErr := tbl.flush.waitLocked()
	if err == nil {
		err = flushErr
	}
	tbl.flush.closing = true
	tbl.flush.cond.Broadcast()
	tbl.flush.mu.Unlock()

	close(tbl.quit)
	tbl.done.Wait()
	if err == nil && tbl.opts.Sync != SyncOff {
		err = tbl.syncAll()
	}
	tbl.fail(ErrClosed)
	if cerr := tbl.closeFiles(); err == nil {
		err = cerr
	}
	return err
}

// errClosed is ErrClosed once Close or abandon has run. The files of a
// closed database are gone, so a read must not reach them.
func (tbl *Table) errClosed() error {
	if tbl.isClosing() {
		return ErrClosed
	}
	return nil
}

// isClosing reports whether Close or abandon already stopped the DB.
func (tbl *Table) isClosing() bool {
	tbl.flush.mu.Lock()
	defer tbl.flush.mu.Unlock()
	return tbl.flush.closing
}

// abandon stops the background goroutines and releases the files without
// flushing anything, which is what a crash leaves behind. It exists for
// crash-injection tests and must not run while a flush is in progress.
func (tbl *Table) abortWorkers() {
	in := &tbl.ingest
	in.mu.Lock()
	in.closing, in.abort = true, true
	if in.err == nil {
		in.err = ErrClosed
	}
	in.cond.Broadcast()
	in.mu.Unlock()
	tbl.fail(ErrClosed)
	tbl.flush.mu.Lock()
	tbl.flush.closing = true
	tbl.flush.cond.Broadcast()
	tbl.flush.mu.Unlock()
	close(tbl.quit)
	tbl.done.Wait()
	tbl.closeFiles()
}

func (tbl *Table) syncAll() error {
	if err := tbl.series.sync(); err != nil {
		return err
	}
	if err := tbl.man.sync(); err != nil {
		return err
	}
	return tbl.owner.journal.sync()
}

func (tbl *Table) closeFiles() error {
	tbl.filesMu.Lock()
	defer tbl.filesMu.Unlock()
	tbl.mergeMu.Lock()
	defer tbl.mergeMu.Unlock()
	tbl.flush.scratch = flushScratch{}
	var err error
	if s := tbl.view.current.Load(); s != nil {
		if tbl.write.budget != nil {
			// Keep a terminal view for writes that raced with Close before
			// they reach admission. Retire the engine's ownership of rows.
			tbl.swap(func(next *snapshot) {
				next.active, next.sealed, next.parts = nil, nil, nil
			})
			if s.active != nil {
				s.active.Detach()
			}
			for _, m := range s.sealed {
				m.Detach()
			}
			tbl.write.active = nil
		}
	}
	if tbl.write.budget != nil {
		tbl.closeWriteBuffer()
	}
	if tbl.series != nil {
		err = errors.Join(err, tbl.series.close())
	}
	if tbl.man != nil {
		err = errors.Join(err, tbl.man.close())
	}
	err = errors.Join(err, tbl.parts.close())
	return errors.Join(err, tbl.lock.Close())
}
