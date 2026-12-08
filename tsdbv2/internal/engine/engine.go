package engine

import (
	"errors"
	"io"
	"math"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/wal"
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
	// DamagedParts counts the parts Open found unreadable and set aside.
	// Their rows are gone; the rest of the database opens as usual.
	DamagedParts int
}

// DB 管理一张表的读写、后台任务与恢复。独立表拥有自己的 WAL，
// 命名库下的表通过所属 Database 追加共享 WAL。
type DB struct {
	dir   string
	opts  Options
	owner io.Closer

	cat    *catalog
	wal    *wal.Log
	shared *sharedTable
	man    *manifest
	parts  *partStore

	ingest ingest
	write  tableWrite
	flush  tableFlush
	view   tableView

	noBufCache bool // 测试用开关，强制通过索引查找当前序列缓冲
	ablate     int  // 测试用开关，跳过指定写阶段以测量各阶段的成本
	failed     atomic.Pointer[dbFailure]
	now        func() int64

	closeMu sync.Mutex   // 串行关闭入口
	filesMu sync.RWMutex // 查询和显式同步结束之前保留文件句柄
	mergeMu sync.Mutex   // 串行发布刷出、合并和过期结果

	// CommitHook 在提交阶段之间注入错误，用于模拟崩溃边界。
	CommitHook func(CommitStep) error

	quit chan struct{}
	done sync.WaitGroup

	droppedRows int // 回放时缺少序列定义的行数
	statsMu     sync.Mutex
	stats       Stats
}

// Open 打开独立浮点表，恢复完成后才启动写入和刷出协程。
func Open(dir string, opts Options) (*DB, error) {
	return openDB(dir, opts, nil)
}

func openDB(dir string, opts Options, profile *ingestProfile) (*DB, error) {
	return openTableEngine(dir, opts, profile, nil)
}

func openTableEngine(dir string, opts Options, profile *ingestProfile, shared *sharedTable) (*DB, error) {
	limit := maxScale
	if shared != nil {
		limit = maxManagedPrecision
	}
	opts.setTableDefaults(limit)
	budget, err := newWriteBufferBudget(opts.WriteBufferBytes)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	owner, err := acquireTable(dir)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Join(dir, "data"), 0o755); err != nil {
		_ = owner.Close()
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
	db.ingest.cond = sync.NewCond(&db.ingest.mu)
	db.ingest.blockPoints, db.ingest.maxQueued = opts.IngestBlock, 1
	if budget != nil {
		db.ingest.blockPoints = min(db.ingest.blockPoints, budget.maxBatchRows)
	}
	db.ingest.profile = profile
	db.now = func() int64 { return time.Now().UnixNano() }

	if opts.FloatPrecision > 0 {
		db.write.precMul = math.Pow10(opts.FloatPrecision)
	}
	if err := db.recover(); err != nil {
		db.closeFiles()
		return nil, err
	}
	if shared == nil {
		db.startWorkers()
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
	if db.shared == nil && db.opts.Sync == Synced {
		db.done.Add(1)
		go db.syncLoop()
	}
}

// 多张表的检查点共同决定库级 WAL 的回收水位。
// 托管表的检查点必须可恢复，即使当前关闭了周期 WAL 同步。
func (db *DB) synced() bool { return db.shared != nil || db.opts.Sync == Synced || db.write.recovering }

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
	var err error
	if db.shared != nil {
		err = db.shared.owner.journal.sync()
	} else {
		err = db.wal.SyncAfter(db.cat.sync)
	}
	db.fail(err)
	return err
}

// err returns the first fatal error recorded since Open.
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

func (db *DB) syncLoop() {
	defer db.done.Done()
	t := time.NewTicker(db.opts.SyncInterval)
	defer t.Stop()
	for {
		select {
		case <-db.quit:
			return
		case <-t.C:
			if db.wal.Dirty() {
				if err := db.Sync(); err != nil && !errors.Is(err, ErrClosed) {
					db.fail(err)
					return
				}
			}
		}
	}
}

func (db *DB) addStat(f func(*Stats)) {
	db.statsMu.Lock()
	f(&db.stats)
	db.statsMu.Unlock()
}

// DamagedParts returns how many parts Open found unreadable and set
// aside; their files are renamed to *.part.bad.
func (db *DB) DamagedParts() int { return db.stats.DamagedParts }

// DroppedRows returns how many replayed WAL rows were dropped at Open
// because their series record was missing.
func (db *DB) DroppedRows() int { return db.droppedRows }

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
