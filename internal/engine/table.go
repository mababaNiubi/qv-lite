package engine

import (
	"errors"
	"io"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mababaNiubi/qv-lite/internal/columncodec"
	"github.com/mababaNiubi/qv-lite/internal/qvp"
)

// 本文件是单表引擎 Table 的总览入口：数据结构、文件索引、锁顺序契约、建表初始化与后台协程启动。
//
// Table 生命周期：
//   openTable（取表锁 → 恢复 MANIFEST/SERIES/归档 → 建空内存表与回放状态 replay）
//     → 所属 Database 扫描共享 WAL 并回调 decodeRecord
//     → finishStartup（table_wal.go：释放 replay、按 Retention 推过期线、startWorkers 启动 3 个后台协程）
//     → 正常读写（调用方线程 / ingestLoop / flushLoop / ageLoop）
//     → close（table_close.go：排干入队 → 封尾表 → 排干刷盘 → 停协程 → 同步 → 关闭句柄）
//
// Table 的方法按子流程拆在 table_*.go 中（各文件顶部都有职责/生命周期说明）：
//
//	写入路径：
//	  table_write.go               浮点入口 (Write/WriteBatch)、写线程主步骤 (ingestBlock/appendWALAndPublish)
//	  table_write_prepared.go      预解析句柄快路径 (PrepareTag/PrepareTags/WriteRef/WriteBatchRefs)
//	  table_write_scalar.go        通用 Variant 入口分发 (writeValueBatch) 与 Int/Bool 子帧编解码
//	  table_write_payload.go       变长载荷表 (String/Unknown/Structure) 入队、子帧编解码与回放
//	  table_ingest.go              调用方到写线程的有界接入队列 (reserveBatch/acceptBatch/ingestLoop/waitIngest)
//	  table_wal.go                 共享 WAL 记录封装与尾随序列声明 (appendWALBlock/decodeRecord/restoreSeriesNames)
//	  table_mem_budget.go          表级写内存预算 (WriteBufferBytes 预留、结算、归还与压力封表)
//	  table_mem_budget_recovery.go 有界内存表的两阶段恢复回放
//
//	刷盘、合并与过期：
//	  table_flush.go               封表触发与后台刷盘循环 (sealLocked/Flush/flushLoop/ageLoop)
//	  table_flush_rows.go          内存表按分区拆分与有序 run 归并去重
//	  table_commit.go              原子提交流程 (SERIES 同步 → 写 QVP2 → 同步 WAL → MANIFEST → 换快照 → 回收 WAL)
//	  table_merge.go               按分区选择连续数据区进行分层合并
//	  table_expire.go              单调推进过期下界并退休整分区
//
//	查询与视图：
//	  table_query.go               范围查询 Query 与内存表 run 二分
//	  table_latest.go              末值查询 QueryLatest 与内存优先短路
//	  table_snapshot.go            无锁读快照的引用计数与视图切换
//	  table_memtable.go            对 memtable.Table 的轻量封装 (tableBuffer)
//	对外统一门面与查询内核：
//	  api_database.go              库级统一门面（建表/取表/通用按表名读写、条件与聚合查询）
//	  api_tables.go                表级统一门面（5 个对称表句柄、点/样本/预解析类型与 Variant 转换边界）
//	  api_query.go                 条件过滤与聚合查询统一门面（QueryOptions / Filter / AggregateFunc）
//	  query_scan.go                按分区流式归并扫描（支持 ctx 取消与提前中止）
//	  query_filter.go              过滤条件预编译（标量表零装箱快路径 + 结构表点号路径）
//	  query_aggregate.go           全区间聚合 Aggregate 与自然时间桶窗口聚合 QueryWindow
//
//	生命周期：
//	  table_recovery.go            表级启动恢复、损坏 part 隔离 (*.bad) 与暂存文件清理
//	  table_close.go               正常关闭排干 (close) 与测试用模拟崩溃 (abortWorkers)
//
// 锁顺序约定（严禁反序加锁，避免死锁）：
//  1. closeMu     只串行化 close 与 PrepareTag(s)
//  2. filesMu     读锁保护查询和 Sync，写锁仅供 closeFiles 销毁句柄
//  3. mergeMu     串行发布 publishFlush / 合并提交 / Expire（内含 view.mu）；后台合并读写均在锁外执行
//  4. write.mu    串行化写线程 ingestBlock 与封表 sealLocked（内可拿 flush.mu 和 view.mu）
//  5. ingest.mu   只保护接入队列、seq/done 和表内存预算；等待 cond 时会释放，绝不在持有它时拿 write.mu/flush.mu
//  6. flush.mu    只保护封表队列和 running 状态；真正压缩与写盘都在锁外执行
//  7. merge.mu    只保护异步合并待处理分区集、running/closing 与背压条件变量；绝不在持有它时拿 mergeMu/filesMu/write.mu/ingest.mu/flush.mu
//  8. view.mu     只做 snapshot 指针切换和 refs++，耗时极短
//
// 公开门面与点/样本类型见 api_database.go、api_tables.go、api_query.go；
// 共享 WAL 的写入、同步与段回收统一由所属 Database 的 dbJournal 协调。

var (
	ErrTagNotFound       = errors.New("tsdbv2: tag not found")
	ErrTagTooLong        = errors.New("tsdbv2: tag name exceeds the catalog record length")
	ErrPartitionInterval = errors.New("tsdbv2: partition interval conflicts with stored data")
	ErrExpired           = errors.New("tsdbv2: point is older than the retention")
	// 时间戳统一使用 Unix 纪元起的非负纳秒。
	ErrNegativeTime = errors.New("tsdbv2: timestamp before the Unix epoch")
)

// Stats 统计刷盘提交、合并与写入字节数。一次刷盘会在内存表涉及的每个分区各写一个 part。
type Stats struct {
	ResidencyID       uint64        // 实例内开表代号，变更后不可与上一代累积量相减
	Write             WriteProgress // 本次开表期间的写入与合并进度
	Memtables         MemtableStats // 按代去重的在用结构容量
	Seals             SealStats     // 封表入口、行数与结构容量
	Commits           int
	PartsWritten      int
	Merges            int
	PartBytes         int64
	MergeBytes        int64
	ArchiveCopyBytes  int64 // 已写完的搬迁归档，含封套和提交前取消的产物
	ArchiveReclaims   int   // 成功替换的稀疏文件数
	ArchiveCopyErrors int   // 清单提交前的搬迁失败，重开可重试
	// DamagedParts 记录恢复时确认损坏并另存为 *.bad 的数据区数量。
	DamagedParts int
}

// Table 是单张表的存储引擎。
type Table struct {
	identity   *tableIdentity
	use        *residency
	frameStats *frameCache
	dir        string
	opts       Options
	owner      *Database // 所属命名库
	lock       io.Closer // 持有表目录 SERIES 文件的进程独占锁

	id           uint32
	kind         columncodec.Kind
	schema       atomic.Pointer[tableSchema]
	schemaGate   sync.RWMutex // 确保结构表单次写批全程使用同一个不可变模式版本
	nextDeclared uint32       // 下一个尚未随 WAL 块声明过的序列 ID（用于连续声明校验）
	replay       *replayState // 仅启动回放阶段使用，finishStartup 后置 nil 释放

	series *seriesCatalog
	man    *manifest
	parts  *partStore

	ingest ingest
	write  tableWrite
	flush  tableFlush
	merge  tableMerge
	view   tableView

	failed atomic.Pointer[tableFailure]
	now    func() int64

	closeMu sync.Mutex   // 串行化 close 与 PrepareTag(s)
	filesMu sync.RWMutex // 查询和显式 Sync 期间保活底层句柄
	mergeMu sync.Mutex   // 串行化刷盘发布、合并与过期提交

	// CommitHook 在提交各阶段之间注入错误，仅供崩溃边界测试使用。
	CommitHook func(CommitStep) error

	quit chan struct{}
	done sync.WaitGroup

	activeCharge   atomic.Int64
	activeCapacity atomic.Int64
	progress       writeCounters
	statsMu        sync.Mutex
	stats          Stats
}

// replayState 保存启动回放期间的临时工作区，finishStartup 后立即清空。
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
	// 定长槽位内存预算只覆盖 Float/Int/Bool；变长载荷表禁用该预算，改用 MemtableBytes 约束单块文本体积。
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
	tbl.identity = &tableIdentity{owner: owner, id: id}
	tbl.identity.direct.Store(tbl)
	tbl.frameStats = parts.cache
	tbl.schema.Store(definition)
	tbl.flush.cond = sync.NewCond(&tbl.flush.mu)
	tbl.merge.cond = sync.NewCond(&tbl.merge.mu)
	tbl.merge.pending = make(map[uint64]struct{})
	tbl.ingest.cond = sync.NewCond(&tbl.ingest.mu)
	// 接入队列固定最多 1 个已冻结块等待写线程取走（reserveBatch 依赖此前提确保换块 freezeLocked 不溢队列）。
	tbl.ingest.blockPoints, tbl.ingest.maxQueued = opts.ingestBlockRows, 1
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
	tbl.merge.mu.Lock()
	tbl.merge.started = true
	tbl.merge.mu.Unlock()
	tbl.done.Add(1)
	go tbl.mergeLoop()
	tbl.done.Add(1)
	go tbl.flushLoop()
	tbl.done.Add(1)
	go tbl.ingestLoop()
	if tbl.opts.FlushInterval > 0 {
		tbl.done.Add(1)
		go tbl.ageLoop()
	}
}

// Sync 等待此前已接收的批次发布，再同步所属库的共享 WAL。
// 此时仍留在内存表里的行，崩溃后可通过共享 WAL 重放恢复。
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

// err 返回表启动以来记录的首个致命错误（关表末尾也会置入 ErrClosed）。
func (tbl *Table) err() error {
	if f := tbl.failed.Load(); f != nil {
		return f.err
	}
	return nil
}

type tableFailure struct{ err error }

// fail 只记录首个致命错误，并唤醒等待写内存预算的调用方避免永久挂起。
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

// DamagedParts 返回启动恢复时确认损坏并另存为 *.bad 的数据区数量。
func (tbl *Table) DamagedParts() int { return tbl.stats.DamagedParts }

// Stats 返回累计提交、合并与写入字节统计。
func (tbl *Table) Stats() Stats {
	tbl.statsMu.Lock()
	s := tbl.stats
	tbl.statsMu.Unlock()
	tbl.sampleProgress(&s.Write)
	s.Memtables.ActiveBytes = tbl.activeCapacity.Load()
	return s
}

// PartCount 返回当前读视图中生效的 part 数量。
func (tbl *Table) PartCount() int {
	return len(tbl.view.current.Load().parts)
}
