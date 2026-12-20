package engine

import (
	"errors"
	"io"
	"math"
	"sync"
	"sync/atomic"
	"time"
)

// Point is one value offered to WriteBatch.
type Point struct {
	Tag       string
	Timestamp int64 // nanoseconds since the Unix epoch
	Value     float64
}

// Sample is one value returned by a query.
type Sample struct {
	Tms int64
	V   float64
}

var (
	ErrTagNotFound       = errors.New("tsdbv2: tag not found")
	ErrTagTooLong        = errors.New("tsdbv2: tag name exceeds the catalog record length")
	ErrPartitionInterval = errors.New("tsdbv2: partition interval conflicts with stored data")
	ErrExpired           = errors.New("tsdbv2: point is older than the retention")
	// Timestamps are Unix nanoseconds starting at the epoch.
	ErrNegativeTime = errors.New("tsdbv2: timestamp before the Unix epoch")
)

// Stats counts commits, merges and the bytes they wrote. One commit writes
// one part per partition the flushed memtable touches.
type Stats struct {
	Commits      int
	PartsWritten int
	Merges       int
	PartBytes    int64
	MergeBytes   int64
	// DamagedParts counts the parts recovery found unreadable and set aside.
	// Their rows are gone; the rest of the database opens as usual.
	DamagedParts int
}

// DB 只管理一张表。日志写入、同步和回收由所属库协调。
type DB struct {
	dir   string
	opts  Options
	owner io.Closer

	cat    *catalog
	shared *sharedTable
	man    *manifest
	parts  *partStore

	ingest ingest
	write  tableWrite
	flush  tableFlush
	view   tableView

	noBufCache bool // 测试用开关，强制通过索引查找当前序列缓冲
	failed     atomic.Pointer[dbFailure]
	now        func() int64

	closeMu sync.Mutex   // 串行关闭入口
	filesMu sync.RWMutex // 查询和显式同步结束之前保留文件句柄
	mergeMu sync.Mutex   // 串行发布刷出、合并和过期结果

	// CommitHook 在提交阶段之间注入错误，用于模拟崩溃边界。
	CommitHook func(CommitStep) error

	quit chan struct{}
	done sync.WaitGroup

	statsMu sync.Mutex
	stats   Stats
}

func openTableEngine(dir string, opts Options, shared *sharedTable) (*DB, error) {
	opts.setDefaults()
	budget, err := newWriteBufferBudget(opts.WriteBufferBytes)
	if err != nil {
		return nil, err
	}
	owner, err := acquireTable(dir)
	if err != nil {
		return nil, err
	}
	parts, err := openPartStore(dir, opts)
	if err != nil {
		_ = owner.Close()
		return nil, err
	}
	db := &DB{
		dir: dir, opts: opts, parts: parts, owner: owner, shared: shared,
		quit: make(chan struct{}), write: tableWrite{budget: budget},
	}
	db.flush.cond = sync.NewCond(&db.flush.mu)
	db.ingest.profile = opts.profile
	db.ingest.cond = sync.NewCond(&db.ingest.mu)
	db.ingest.blockPoints, db.ingest.maxQueued = opts.IngestBlock, 1
	if budget != nil {
		db.ingest.blockPoints = min(db.ingest.blockPoints, budget.maxBatchRows)
	}

	db.now = func() int64 { return time.Now().UnixNano() }

	if opts.FloatPrecision > 0 {
		db.write.precMul = math.Pow10(opts.FloatPrecision)
	}
	if err := db.recover(); err != nil {
		db.closeFiles()
		return nil, err
	}
	return db, nil
}

func (db *DB) startWorkers() {
	db.done.Add(1)
	go db.flushLoop()
	db.done.Add(1)
	go db.ingestLoop()
	if db.opts.FlushInterval > 0 {
		db.done.Add(1)
		go db.ageLoop()
	}
}

// Sync 等待已接收批次发布，再同步这些批次需要的序列定义和日志。
// 仍处于内存表的行可以通过 WAL 恢复。
func (db *DB) Sync() error {
	db.filesMu.RLock()
	defer db.filesMu.RUnlock()
	if err := db.err(); err != nil {
		return err
	}
	if err := db.waitIngest(); err != nil {
		return err
	}
	err := db.shared.owner.journal.sync()
	db.fail(err)
	return err
}

// err returns the first fatal error recorded since table startup.
func (db *DB) err() error {
	if f := db.failed.Load(); f != nil {
		return f.err
	}
	return nil
}

type dbFailure struct{ err error }

// fail records the first fatal error.
func (db *DB) fail(err error) {
	if err != nil && db.failed.CompareAndSwap(nil, &dbFailure{err}) {
		db.notifyWriteBuffer()
	}
}

func (db *DB) addStat(f func(*Stats)) {
	db.statsMu.Lock()
	f(&db.stats)
	db.statsMu.Unlock()
}

// DamagedParts returns how many parts recovery found unreadable and set
// aside; damaged bodies are copied to *.part.bad.
func (db *DB) DamagedParts() int { return db.stats.DamagedParts }

// Stats returns the commit and merge counters.
func (db *DB) Stats() Stats {
	db.statsMu.Lock()
	defer db.statsMu.Unlock()
	return db.stats
}

// PartCount returns the number of live parts.
func (db *DB) PartCount() int {
	return len(db.view.current.Load().parts)
}
