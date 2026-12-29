package engine

import (
	"errors"

	"github.com/mababaNiubi/qv-lite/internal/wal"
)

var ErrClosed = wal.ErrClosed

// 本文件实现表的正常关闭（close）与模拟崩溃停止（abortWorkers）。
//
// 正常关闭必须按以下依赖顺序执行（严禁调换）：
//  1. 拿 closeMu：阻止 PrepareTag(s) 在关表关闭 SERIES 后仍注册新序列。
//  2. stopIngest()：拒收新写入并排干此前已接收的全部批次（写 WAL + Publish）。
//  3. sealLocked()：封存最后一张活动内存表。
//  4. flush.waitLocked()：等所有封表刷盘完成，再置 flush.closing 通知刷盘协程退出。
//  5. close(quit) + done.Wait()：等写线程、刷盘协程与 ageLoop 全部退出。
//  6. 若 Sync != SyncOff，执行 syncAll()；随后记 tbl.fail(ErrClosed) 唤醒可能等待预算的写方。
//  7. closeFiles()：拿 filesMu 写锁与 mergeMu，保证没有在途查询/同步后关闭所有句柄。
//
// 表级关闭/失败状态分工（三套标记不要混淆）：
//   - flush.closing（isClosing / errClosed）：查询与过期入口用于快速拒绝已关闭表；
//   - failed（tbl.err）：记录首个致命错误，关闭末尾也会置为 ErrClosed；
//   - ingest.err / ingest.fail（见 table_ingest.go）：只在接入队列锁内拦截新写入。

func (tbl *Table) close() error {
	tbl.closeMu.Lock()
	defer tbl.closeMu.Unlock()
	if tbl.isClosing() {
		return ErrClosed
	}
	// 此后新 WriteBatch 都会被拒绝，表写线程把之前已接收的批次全部处理完再退出。
	err := tbl.stopIngest()
	tbl.write.mu.Lock()
	tbl.sealLocked(sealClose)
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

	tbl.stopMerge()
	close(tbl.quit)
	tbl.done.Wait()
	if err == nil {
		err = tbl.mergeErr()
	}
	// 自动回收保持同一次开库的目录语义。仅 Prepare 而未写入的名称可能
	// 尚未随任何内存表提交，不能在重开时将空测线变成未知测线。
	if err == nil && tbl.use != nil && tbl.use.done != nil {
		_, _, err = tbl.series.persist()
	}
	if err == nil && tbl.opts.Sync != SyncOff {
		err = tbl.syncAll()
	}
	tbl.fail(ErrClosed)
	if cerr := tbl.closeFiles(); err == nil {
		err = cerr
	}
	return err
}

// errClosed 在 close 或 abortWorkers 已开始后返回 ErrClosed，防止查询触碰即将关闭的文件句柄。
func (tbl *Table) errClosed() error {
	if tbl.isClosing() {
		return ErrClosed
	}
	return nil
}

// isClosing 报告当前表是否已进入关闭或中止状态。
func (tbl *Table) isClosing() bool {
	tbl.flush.mu.Lock()
	defer tbl.flush.mu.Unlock()
	return tbl.flush.closing
}

// abortWorkers 不刷盘直接停掉后台协程并释放文件句柄，用于模拟进程崩溃现场。
// 仅供崩溃注入/启动回滚使用，调用时不应有正在进行中的刷盘需要保留。
func (tbl *Table) abortWorkers() {
	in := &tbl.ingest
	in.mu.Lock()
	in.closing, in.abort = true, true
	if in.err == nil {
		in.err = ErrClosed
		in.notifyPublicationLocked()
	}
	in.cond.Broadcast()
	in.mu.Unlock()
	tbl.fail(ErrClosed)
	tbl.flush.mu.Lock()
	tbl.flush.closing = true
	tbl.flush.cond.Broadcast()
	tbl.flush.mu.Unlock()
	tbl.stopMerge()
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
	if tbl.identity != nil {
		tbl.identity.direct.Store(nil)
	}
	tbl.chargeActive(0)
	tbl.filesMu.Lock()
	defer tbl.filesMu.Unlock()
	tbl.mergeMu.Lock()
	defer tbl.mergeMu.Unlock()
	tbl.flush.scratch = flushScratch{}
	var err error
	if s := tbl.view.current.Load(); s != nil {
		if tbl.write.budget != nil {
			// 启用表级预算时换入空快照并 Detach 旧内存表以释放行引用；
			// 无论是否启用预算，view.current 都保持非空，避免不持 filesMu 就读 expireBefore 的 writeCutoff() 空指针解引用。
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
