// Package tsdbv2 stores one time-partitioned float table per directory.
package tsdbv2

import (
	"errors"
	"io"
	"math"
	"os"
	"path/filepath"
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
	// DamagedParts counts the parts Open found unreadable and set aside.
	// Their rows are gone; the rest of the database opens as usual.
	DamagedParts int
}

// DB coordinates writes, reads and recovery for one float table.
type DB struct {
	dir   string
	opts  Options
	owner io.Closer

	cat    *catalog
	wal    *wal
	shared *sharedTable
	man    *manifest
	parts  *partStore

	noBufCache bool // benchmark switch: resolve the buffer through the map
	ablate     int  // benchmark switch: stages a benchmark leaves out

	// The worker's scratch: the frames of the blocks being appended and
	// the rows they cover. Only the worker touches them.
	walBuf  []byte
	precMul float64 // 10^FloatPrecision, 0 when values are kept exactly

	// ingest hands batches from the writers to the worker; see ingest.go.
	ingest         ingest
	writeBudget    *writeBufferBudget // immutable pointer, counters guarded by ingest.mu
	budgetRecovery bool               // only during Open, before goroutines start
	// how long the flush pipeline made things wait; for the cost tests.
	ftiming flushTiming
	// Only the flush goroutine uses these buffers. Parts and snapshots
	// never refer to them.
	flushBuf flushScratch
	// sealMu lets the worker append a block, and lets a seal swap the
	// memtable, one at a time.
	sealMu   sync.Mutex
	active   *memtable
	frameB   frameBuilder
	frameSeq uint64
	failed   atomic.Pointer[dbFailure]
	now      func() int64

	snapMu sync.Mutex
	snap   atomic.Pointer[snapshot]

	closeMu sync.Mutex   // only one caller drains workers and closes quit
	filesMu sync.RWMutex // queries and explicit syncs retain their file handles

	mu       sync.Mutex
	cond     *sync.Cond
	mergeMu  sync.Mutex  // serializes published parts and expiry; flush encoding runs outside it
	sealedQ  []*memtable // oldest first
	flushing bool
	flushErr error
	closing  bool

	// CommitHook is called at every step of the commit protocol. It is a
	// test seam: returning an error aborts the flush as a crash would.
	CommitHook func(CommitStep) error

	quit chan struct{}
	done sync.WaitGroup

	// droppedRows counts replayed rows whose series record was lost.
	droppedRows int

	statsMu sync.Mutex
	stats   Stats
}

// Open recovers the directory and starts the background goroutines.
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
		quit: make(chan struct{}), writeBudget: budget,
	}
	db.cond = sync.NewCond(&db.mu)
	db.ingest.cond = sync.NewCond(&db.ingest.mu)
	db.ingest.blockPoints, db.ingest.maxQueued = opts.IngestBlock, 1
	if budget != nil {
		db.ingest.blockPoints = min(db.ingest.blockPoints, budget.maxBatchRows)
	}
	db.ingest.profile = profile
	db.now = func() int64 { return time.Now().UnixNano() }

	if opts.FloatPrecision > 0 {
		db.precMul = math.Pow10(opts.FloatPrecision)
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

// A shared log can be reclaimed by another table's checkpoint. Every managed
// checkpoint must survive loss of power even when periodic WAL sync is off.
func (db *DB) synced() bool { return db.shared != nil || db.opts.Sync == Synced || db.budgetRecovery }

// Sync waits for the worker and synchronizes the series records and live WAL segments.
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
		err = db.wal.syncAfter(db.cat.sync)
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
			if db.wal.dirty.Load() {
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
	return len(db.snap.Load().parts)
}
