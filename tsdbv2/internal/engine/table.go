package engine

import (
	"errors"
	"io"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/columncodec"
	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp"
)

// Point 是写入浮点表的单个采样点。
type Point struct {
	Tag       string
	Timestamp int64 // Unix 纪元起的纳秒时间戳
	Value     float64
}

// Sample 是从浮点表读出的单个采样点。
type Sample struct {
	Tms int64
	V   float64
}

var (
	ErrTagNotFound       = errors.New("tsdbv2: tag not found")
	ErrTagTooLong        = errors.New("tsdbv2: tag name exceeds the catalog record length")
	ErrPartitionInterval = errors.New("tsdbv2: partition interval conflicts with stored data")
	ErrExpired           = errors.New("tsdbv2: point is older than the retention")
	// 时间戳统一使用 Unix 纪元起的非负纳秒。
	ErrNegativeTime = errors.New("tsdbv2: timestamp before the Unix epoch")
)

// Stats 统计刷盘提交、合并和写入字节数。一次刷盘会在内存表涉及的每个分区各写一个 data part。
type Stats struct {
	Commits      int
	PartsWritten int
	Merges       int
	PartBytes    int64
	MergeBytes   int64
	// DamagedParts 记录恢复时确认损坏并隔离到 *.bad 的数据区数量。
	DamagedParts int
}

// Table 是单张表的存储引擎。WAL 的追加、同步和回收统一由所属 Database 的 journal 协调。
type Table struct {
	dir   string
	opts  Options
	owner *Database // 所属命名库
	lock  io.Closer // 持有表目录 SERIES 的进程独占锁

	id           uint32
	kind         columncodec.Kind
	schema       atomic.Pointer[tableSchema]
	schemaGate   sync.RWMutex // 保证结构表一次写批使用同一个不可变模式版本
	nextDeclared uint32       // 已分配且按序随 WAL 块声明的下一个序列 ID
	replay       *replayState // 仅启动回放阶段使用，start 后置空释放

	series *seriesCatalog
	man    *manifest
	parts  *partStore

	ingest ingest
	write  tableWrite
	flush  tableFlush
	view   tableView

	noBufCache bool // 测试开关：强制跳过序列缓冲指针缓存，走索引查找
	failed     atomic.Pointer[tableFailure]
	now        func() int64

	closeMu sync.Mutex   // 串行关闭入口与 PrepareTag(s)
	filesMu sync.RWMutex // 查询和显式 Sync 期间保活底层句柄
	mergeMu sync.Mutex   // 串行发布刷出、合并和过期结果

	// CommitHook 在提交阶段之间注入错误，用于模拟崩溃边界。
	CommitHook func(CommitStep) error

	quit chan struct{}
	done sync.WaitGroup

	statsMu sync.Mutex
	stats   Stats
}

// replayState 保存启动回放期间的临时工作区，回放结束后立即清空。
type replayState struct {
	byID    map[uint32]*series
	scratch scratchRows
	cutoff  int64
}

func openTable(dir string, opts Options, id uint32, owner *Database, definition *tableSchema) (*Table, error) {
	kind, err := definition.Kind.codecKind()
	if err != nil {
		return nil, err
	}
	// 变长表按实际载荷封表；定长槽位预算只覆盖 Float、Int、Bool。
	if qvp.VariablePayload(kind) {
		opts.WriteBufferBytes = 0
	}
	opts.setDefaults()
	budget, err := newWriteBufferBudget(opts.WriteBufferBytes)
	if err != nil {
		return nil, err
	}
	lock, err := acquireTable(dir)
	if err != nil {
		return nil, err
	}
	parts, err := openPartStore(dir, opts)
	if err != nil {
		_ = lock.Close()
		return nil, err
	}
	tbl := &Table{
		dir: dir, opts: opts, owner: owner, lock: lock,
		id: id, kind: kind, replay: &replayState{},
		parts: parts, quit: make(chan struct{}),
		write: tableWrite{budget: budget},
	}
	tbl.schema.Store(definition)
	tbl.flush.cond = sync.NewCond(&tbl.flush.mu)
	tbl.ingest.profile = opts.profile
	tbl.ingest.cond = sync.NewCond(&tbl.ingest.mu)
	tbl.ingest.blockPoints, tbl.ingest.maxQueued = opts.IngestBlock, 1
	if budget != nil {
		tbl.ingest.blockPoints = min(tbl.ingest.blockPoints, budget.maxBatchRows)
	}
	tbl.now = func() int64 { return time.Now().UnixNano() }
	if opts.FloatPrecision > 0 {
		tbl.write.precMul = math.Pow10(opts.FloatPrecision)
	}
	if err := tbl.recover(); err != nil {
		tbl.closeFiles()
		return nil, err
	}
	return tbl, nil
}

func (tbl *Table) startWorkers() {
	tbl.done.Add(1)
	go tbl.flushLoop()
	tbl.done.Add(1)
	go tbl.ingestLoop()
	if tbl.opts.FlushInterval > 0 {
		tbl.done.Add(1)
		go tbl.ageLoop()
	}
}

// Sync 等待已接收批次发布，再同步所属库的共享 WAL。
// 仍留在内存表里的行可以通过 WAL 恢复。
func (tbl *Table) Sync() error {
	tbl.filesMu.RLock()
	defer tbl.filesMu.RUnlock()
	if err := tbl.err(); err != nil {
		return err
	}
	if err := tbl.waitIngest(); err != nil {
		return err
	}
	err := tbl.owner.journal.sync()
	tbl.fail(err)
	return err
}

// err returns the first fatal error recorded since table startup.
func (tbl *Table) err() error {
	if f := tbl.failed.Load(); f != nil {
		return f.err
	}
	return nil
}

type tableFailure struct{ err error }

// fail 仅记录首次致命错误，并唤醒等待写预算的调用方。
func (tbl *Table) fail(err error) {
	if err != nil && tbl.failed.CompareAndSwap(nil, &tableFailure{err}) {
		tbl.notifyWriteBuffer()
	}
}

func (tbl *Table) addStat(f func(*Stats)) {
	tbl.statsMu.Lock()
	f(&tbl.stats)
	tbl.statsMu.Unlock()
}

// DamagedParts returns how many parts recovery found unreadable and set
// aside; damaged bodies are copied to *.part.bad.
func (tbl *Table) DamagedParts() int { return tbl.stats.DamagedParts }

// Stats returns the commit and merge counters.
func (tbl *Table) Stats() Stats {
	tbl.statsMu.Lock()
	defer tbl.statsMu.Unlock()
	return tbl.stats
}

// PartCount returns the number of live parts.
func (tbl *Table) PartCount() int {
	return len(tbl.view.current.Load().parts)
}
