package engine

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/disk"
	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/wal"
)

// FloatTable is a table handle owned by its Store. Write, WriteRef,
// WriteBatch, PrepareTag/PrepareTags/WriteBatchRefs, Sync and the query
// queries share the same publication barrier.
type FloatTable interface {
	Write(tag string, ts int64, val float64) error
	WriteRef(ref SeriesRef, ts int64, val float64) error
	WriteBatch([]Point) error
	PrepareTag(string) (SeriesRef, error)
	PrepareTags([]string) ([]SeriesRef, error)
	WriteBatchRefs([]RefPoint) error
	Sync() error
	Flush() error
	Query(tag string, start, end int64) ([]Sample, error)
	QueryLatest(tag string) (Sample, bool, error)
	Expire(t int64) (int, error)
	WriteBufferStats() WriteBufferStats
	Stats() Stats
	PartCount() int
}

// A view exposes only table operations; the shared journal's lifetime belongs
// to the database, including when a caller keeps an old handle past Close.
type floatTableView struct{ FloatTable }

type Database struct {
	mu       sync.Mutex
	dir      string
	opts     Options
	registry *namedRegistry
	journal  *dbJournal
	open     map[uint32]*DB
	closed   bool
}

// openDatabase recovers the database log once and opens table engines only
// for live replay records. Other tables pay only the manifest read on startup.
func openDatabase(dir string, opts Options, reg *namedRegistry) (*Database, error) {
	d := &Database{dir: dir, opts: opts, registry: reg, open: make(map[uint32]*DB)}
	started := make(map[uint32]bool)
	ok := false
	defer func() {
		if ok {
			return
		}
		if d.journal != nil {
			d.journal.stopPressure()
		}
		for id, t := range d.open {
			if started[id] {
				t.abortWorkers()
			} else {
				t.closeFiles()
			}
		}
		if d.journal != nil {
			d.journal.close()
		}
		reg.owner.Close()
	}()

	defs := make(map[uint32]catalogDefinition, len(reg.entries))
	marks := make(map[uint32]uint64, len(reg.entries))
	for _, def := range reg.entries {
		td := catalogChild(dir, "t", def.ID)
		// A published table always has its identity marker and manifest.
		// Validate even a cold table before using its checkpoint to retire WAL.
		watermark, err := catalogTableWatermark(td, def.ID)
		if err != nil {
			return nil, err
		}
		defs[def.ID] = def
		marks[def.ID] = watermark
	}
	walDir := filepath.Join(dir, "wal")
	if err := os.MkdirAll(walDir, 0755); err != nil {
		return nil, err
	}
	size, _, _ := databaseWALLimits(opts)
	// Compile historical layouts only for revisions still needed by the WAL.
	type catalogRevision struct{ table, revision uint32 }
	history := make(map[catalogRevision]*tableSchema)
	bounded := false
	log, err := wal.OpenShared(walDir, size, marks, func(r wal.Record) error {
		def, exists := defs[r.TableID]
		if !exists || r.Schema == 0 || r.Schema > def.Schema {
			return fmt.Errorf("tsdbv2: unknown table or schema at database WAL sequence %d", r.LSN)
		}
		t, err := d.load(def)
		if err != nil {
			return err
		}
		if t.write.budget != nil {
			bounded = true
			return t.decodeRecord(r.LSN, r.Payload, nil, true)
		}
		key := catalogRevision{r.TableID, r.Schema}
		schema := history[key]
		if schema == nil {
			schema = t.shared.schema.Load().atRevision(r.Schema)
			history[key] = schema
		}
		return t.decodeRecord(r.LSN, r.Payload, schema, false)
	})
	if err != nil {
		return nil, err
	}
	if bounded {
		if err := d.replayBounded(log); err != nil {
			log.Close()
			return nil, err
		}
	}
	// The coordinator can request a flush before the first foreground caller.
	// Serialize requests with finishing recovery and starting table workers.
	d.mu.Lock()
	d.journal = newDBJournal(log, opts, d.flushTableByID)
	for id, t := range d.open {
		if err = t.startShared(); err != nil {
			d.mu.Unlock()
			return nil, err
		}
		started[id] = true
	}
	d.mu.Unlock()
	d.journal.checkPressure()
	ok = true
	return d, nil
}

func catalogTableWatermark(dir string, id uint32) (uint64, error) {
	manifestPath := filepath.Join(dir, "MANIFEST")
	m, err := readManifest(manifestPath)
	if err != nil {
		return 0, err
	}
	path := filepath.Join(dir, "SERIES")
	f, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return 0, err
	}
	if uint64(info.Size()) < m.seriesBytes {
		return 0, fmt.Errorf("%s: checkpoint requires %d bytes, found %d: %w", path, m.seriesBytes, info.Size(), errCorrupt)
	}
	var header [sharedSeriesHeader]byte
	if _, err = io.ReadFull(f, header[:]); err == nil {
		_, err = seriesHeaderOffset(header[:], id)
	}
	if err != nil {
		return 0, fmt.Errorf("%s: %w", path, err)
	}
	return m.watermark, nil
}

func (d *Database) load(def catalogDefinition) (*DB, error) {
	if t := d.open[def.ID]; t != nil {
		return t, nil
	}
	opts := d.opts
	opts.FloatPrecision = def.Precision
	opts.PartitionInterval = def.Partition
	tableDef := schemaFor(TableKind(def.Kind), def.Schema, def.Fields)
	t, err := openSharedTable(catalogChild(d.dir, "t", def.ID), opts, def.ID, d, tableDef)
	if err != nil {
		return nil, err
	}
	d.open[def.ID] = t
	return t, nil
}

// CreateFloatTable creates a float table with zero (lossless) or 1–19 decimal
// places. Precision and partition duration are recovered from the catalog.
func (d *Database) CreateFloatTable(name string, precision int) (FloatTable, error) {
	t, err := d.createTable(name, FloatKind, precision, nil)
	if err != nil {
		return nil, err
	}
	return floatTableView{t}, nil
}

// CreateTable creates a managed scalar table. Float tables created here use
// the store's V2 precision setting; CreateFloatTable accepts an explicit one.
func (d *Database) CreateTable(name string, logical TableKind) (ValueTable, error) {
	kind, err := logical.codecKind()
	if err != nil {
		return nil, err
	}
	precision := 0
	if logical == FloatKind {
		precision = d.opts.FloatPrecision
	}
	t, err := d.createTable(name, logical, precision, nil)
	if err != nil {
		return nil, err
	}
	return valueTableView{t, kind}, nil
}

func (d *Database) createTable(name string, logical TableKind, precision int, fields []Field) (*DB, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return nil, ErrClosed
	}
	if precision < 0 || precision > maxManagedPrecision {
		return nil, fmt.Errorf("tsdbv2: invalid V2 float precision %d", precision)
	}
	def, dir, err := d.registry.allocate(d.dir, "t", name)
	if err != nil {
		return nil, err
	}
	def.Kind, def.Schema = string(logical), sharedScalarSchema
	def.Precision, def.Partition = precision, d.opts.PartitionInterval
	def.Fields = fields
	if err := initTableFiles(dir, def.ID); err != nil {
		return nil, err
	}
	t, err := d.load(def)
	if err != nil {
		return nil, err
	}
	// Empty metadata files and marker must exist before the table name can
	// appear in a synced catalog. No client or log writer sees this ID yet.
	if err = t.cat.sync(); err == nil {
		err = t.man.sync()
	}
	if err == nil {
		err = disk.SyncDir(dir)
	}
	if err == nil {
		err = d.registry.publish(def)
	}
	if err == nil {
		err = t.startShared()
	}
	if err != nil {
		delete(d.open, def.ID)
		t.closeFiles()
		return nil, err
	}
	return t, nil
}

// FloatTable obtains a handle to an existing table.
func (d *Database) FloatTable(name string) (FloatTable, error) {
	t, err := d.table(name, FloatKind)
	if err != nil {
		return nil, err
	}
	return floatTableView{t}, nil
}

// Table obtains a handle which returns values with the declared table type.
func (d *Database) Table(name string) (ValueTable, error) {
	t, err := d.table(name, "")
	if err != nil {
		return nil, err
	}
	return valueTableView{t, t.shared.kind}, nil
}

func (d *Database) table(name string, want TableKind) (*DB, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return nil, ErrClosed
	}
	def, ok := d.registry.entries[name]
	if !ok {
		return nil, ErrCatalogNotFound
	}
	if want != "" && string(want) != def.Kind {
		return nil, fmt.Errorf("%w: table %q is %s", ErrTableKind, name, def.Kind)
	}
	if t := d.open[def.ID]; t != nil {
		return t, nil
	}
	t, err := d.load(def)
	if err != nil {
		return nil, err
	}
	if err = t.startShared(); err != nil {
		delete(d.open, def.ID)
		t.closeFiles()
		return nil, err
	}
	return t, nil
}

func (d *Database) flushTableByID(id uint32) error {
	d.mu.Lock()
	t := d.open[id]
	closed := d.closed
	d.mu.Unlock()
	if closed {
		// Shutdown owns the flush once it has stopped this pressure callback.
		return nil
	}
	if t == nil {
		return fmt.Errorf("tsdbv2: missing dirty table %d", id)
	}
	return t.Flush()
}

func (d *Database) close() error {
	d.mu.Lock()
	d.closed = true
	tables := d.open
	d.mu.Unlock()
	d.journal.stopPressure()
	var err error
	for _, t := range tables {
		err = errors.Join(err, t.close())
	}
	return errors.Join(err, d.journal.close(), d.registry.owner.Close())
}
