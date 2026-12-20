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

// 本文件管理命名数据库 Database：持有 TABLES 登记表、共享日志协调器 dbJournal 与已打开的表。
//
// 生命周期与关键设计：
//   - openDatabase 启动恢复只需扫描一次共享 WAL：
//     - 冷表（没有未落盘日志）只校验 MANIFEST 与 SERIES 文件头，不加载 part 索引也不起后台协程；
//     - 只有共享 WAL 中仍有未落盘记录的表才会按需 d.load(def) 打开引擎；
//     - 若其中有启用 WriteBufferBytes 的定长表，首轮仅 validateOnly 校验，随后交由 replayBounded 二次有界回放。
//   - 对外返回的 floatTableView / valueTableView 仅暴露表操作，不暴露 close 权；
//     表的关闭与共享 WAL 的排干统一由 Database.close() 控制。
//
// 阅读顺序：公开接口与视图 → openDatabase 恢复流程 → 表加载与建表/取表 → 压力刷盘回调与 close。

// FloatTable 是命名库内浮点表的对外操作句柄（语义由底层 Table 实现）。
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

// floatTableView 仅暴露 FloatTable 接口方法，防止调用方绕过 Database 直接关闭共享日志依赖的表。
type floatTableView struct{ FloatTable }

// Database 代表一个命名数据库。
type Database struct {
	mu       sync.Mutex
	dir      string
	opts     Options
	registry *namedRegistry
	journal  *dbJournal
	open     map[uint32]*Table
	closed   bool
}

// -----------------------------------------------------------------------------
// 打开数据库与共享 WAL 恢复
// -----------------------------------------------------------------------------

func openDatabase(dir string, opts Options, reg *namedRegistry) (*Database, error) {
	d := &Database{dir: dir, opts: opts, registry: reg, open: make(map[uint32]*Table)}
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
		// 即使表没有未落盘日志（冷表），也先校验 MANIFEST 与 SERIES 完整性，
		// 再允许用它的水位作为共享 WAL 旧段回收依据。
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
	// 只为共享 WAL 仍引用到的历史模式修订号按需编译 structureLayout，并缓存复用。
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
			schema = t.schema.Load().atRevision(r.Schema)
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
	// dbJournal 启动后可能在首个前台请求到来前就触发压力刷盘；
	// 在 d.mu 锁下统一完成 finishStartup 和表后台协程启动，避免回调看到半启动状态。
	d.mu.Lock()
	d.journal = newDBJournal(log, opts, d.flushTableByID)
	for id, t := range d.open {
		if err = t.finishStartup(); err != nil {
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
	var header [seriesFileHeaderSize]byte
	if _, err = io.ReadFull(f, header[:]); err == nil {
		_, err = seriesHeaderOffset(header[:], id)
	}
	if err != nil {
		return 0, fmt.Errorf("%s: %w", path, err)
	}
	return m.watermark, nil
}

func (d *Database) load(def catalogDefinition) (*Table, error) {
	if t := d.open[def.ID]; t != nil {
		return t, nil
	}
	opts := d.opts
	opts.FloatPrecision = def.Precision
	opts.PartitionInterval = def.Partition
	tableDef := schemaFor(TableKind(def.Kind), def.Schema, def.Fields)
	t, err := openTable(catalogChild(d.dir, "t", def.ID), opts, def.ID, d, tableDef)
	if err != nil {
		return nil, err
	}
	d.open[def.ID] = t
	return t, nil
}

// -----------------------------------------------------------------------------
// 建表与取表
// -----------------------------------------------------------------------------

// CreateFloatTable 创建浮点表；precision 为 0 表示无损，1–19 表示十进制小数位。
// 精度与分区时长会持久化到 TABLES 并在重开时恢复。
func (d *Database) CreateFloatTable(name string, precision int) (FloatTable, error) {
	t, err := d.createTable(name, FloatKind, precision, nil)
	if err != nil {
		return nil, err
	}
	return floatTableView{t}, nil
}

// CreateTable 创建任意标量/动态表；浮点表会沿用 Store 的 Options.FloatPrecision（需显式指定请用 CreateFloatTable）。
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

func (d *Database) createTable(name string, logical TableKind, precision int, fields []Field) (*Table, error) {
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
	def.Kind, def.Schema = string(logical), initialSchemaRevision
	def.Precision, def.Partition = precision, d.opts.PartitionInterval
	def.Fields = fields
	if err := initTableFiles(dir, def.ID); err != nil {
		return nil, err
	}
	t, err := d.load(def)
	if err != nil {
		return nil, err
	}
	// 先确保空的 SERIES / MANIFEST 与表目录落盘，再把表名写入 TABLES；
	// 此时外界和共享 WAL 都还看不到这个表 ID。
	if err = t.series.sync(); err == nil {
		err = t.man.sync()
	}
	if err == nil {
		err = disk.SyncDir(dir)
	}
	if err == nil {
		err = d.registry.publish(def)
	}
	if err == nil {
		err = t.finishStartup()
	}
	if err != nil {
		delete(d.open, def.ID)
		t.closeFiles()
		return nil, err
	}
	return t, nil
}

// FloatTable 打开已存在的浮点表句柄。
func (d *Database) FloatTable(name string) (FloatTable, error) {
	t, err := d.table(name, FloatKind)
	if err != nil {
		return nil, err
	}
	return floatTableView{t}, nil
}

// Table 打开已存在的表句柄（返回值类型跟随建表时的声明类型）。
func (d *Database) Table(name string) (ValueTable, error) {
	t, err := d.table(name, "")
	if err != nil {
		return nil, err
	}
	return valueTableView{t, t.kind}, nil
}

func (d *Database) table(name string, want TableKind) (*Table, error) {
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
	if err = t.finishStartup(); err != nil {
		delete(d.open, def.ID)
		t.closeFiles()
		return nil, err
	}
	return t, nil
}

// -----------------------------------------------------------------------------
// 压力刷盘回调与关库
// -----------------------------------------------------------------------------

func (d *Database) flushTableByID(id uint32) error {
	d.mu.Lock()
	t := d.open[id]
	closed := d.closed
	d.mu.Unlock()
	if closed {
		// 关库停止压力回调后，由 close 统一负责排干和刷出各表。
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
	// 先停掉压力刷盘与周期同步协程，再依次关闭各表，最后关共享日志和 TABLES 锁。
	d.journal.stopPressure()
	var err error
	for _, t := range tables {
		err = errors.Join(err, t.close())
	}
	return errors.Join(err, d.journal.close(), d.registry.owner.Close())
}
