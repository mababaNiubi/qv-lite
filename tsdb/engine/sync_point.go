package engine

// SyncPoint 标记一次开库期间已经发布的写入前缀。只保留库引用和共享 WAL
// 序号，不持有内存表、快照或文件锁。零值不可用于确认。
type SyncPoint struct {
	db  *Database
	lsn uint64
}

// SyncPoint 等待本表在调用前已接收的批次发布。返回不代表已持久化。
// 同一次开库内，可以只对 LSN 最大的点调用 Sync。其他表无需先排空。
func (d *Database) SyncPoint(table string) (SyncPoint, error) {
	t, err := d.resolveExistingTable(table)
	if err != nil {
		return SyncPoint{}, err
	}
	defer t.unpin()
	t.filesMu.RLock()
	defer t.filesMu.RUnlock()
	if err = t.err(); err != nil {
		return SyncPoint{}, err
	}
	lsn, err := t.publishedThrough()
	if err != nil {
		return SyncPoint{}, err
	}
	if f := d.journal.failure.Load(); f != nil {
		return SyncPoint{}, f.err
	}
	return SyncPoint{d, lsn}, nil
}

// Database 返回所属库对象。不可跨实例或重开前后比较 LSN。
func (p SyncPoint) Database() *Database { return p.db }

// LSN 是已发布前缀对应的共享日志序号。零表示本次开表没有新发布的块。
func (p SyncPoint) LSN() uint64 { return p.lsn }

// Sync 等待 WAL 数据及目录项持久化。已由其他请求或检查点同步时复用结果。
func (p SyncPoint) Sync() error {
	if p.db == nil || p.db.closedFlag.Load() {
		return ErrClosed
	}
	return p.db.journal.syncThrough(p.lsn)
}
