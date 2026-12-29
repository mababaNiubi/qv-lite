package engine

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"

	"github.com/mababaNiubi/qv-lite/internal/disk"
	"github.com/mababaNiubi/qv-lite/internal/wal"
)

// 本文件管理命名数据库 Database 的内部生命周期：持有 TABLES 登记表、共享日志协调器 dbJournal 与已打开的表。
// 对外公开方法（建表、取表、通用读写与查询）统一收口在 api_database.go。
//
// 生命周期与关键设计：
//   - openDatabase 启动恢复只需扫描一次共享 WAL：
//     - 冷表（没有未落盘日志）只校验 MANIFEST 与 SERIES 文件头，不加载 part 索引也不起后台协程；
//     - 只有共享 WAL 中仍有未落盘记录的表才会按需 d.load(def) 打开引擎；
//     - 若其中有启用 WriteBufferBytes 的定长表，首轮仅 validateOnly 校验，随后交由 replayBounded 二次有界回放。
//   - 表的关闭与共享 WAL 的排干统一由 Database.close() 控制。

// Database 代表一个命名数据库。
type Database struct {
	retireErrors map[uint32]error
	pressureJobs sync.WaitGroup
	mu           sync.Mutex
	dir          string
	opts         Options
	registry     *namedRegistry
	journal      *dbJournal
	open         map[uint32]*Table
	byName       sync.Map // 热点表名 -> *Table 缓存，减少通用 db.Write 抢 d.mu
	closed       bool
	closedFlag   atomic.Bool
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
	var limits map[uint32]int64
	if opts.WriteBufferBytes > 0 {
		limits = make(map[uint32]int64)
		for id, def := range defs {
			switch TableKind(def.Kind) {
			case FloatKind, IntKind, BoolKind:
				b, err := newWriteBufferBudget(opts.WriteBufferBytes)
				if err != nil {
					return nil, err
				}
				limits[id] = b.replayLimit()
			}
		}
	}
	log, err := wal.OpenSharedLimited(walDir, size, marks, limits, func(r wal.Record) error {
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
			return t.decodeBudgetRecord(r, true)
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
	for _, t := range d.open {
		t.register()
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
	t.identity.name = def.Name
	d.open[def.ID] = t
	return t, nil
}

// -----------------------------------------------------------------------------
// 内部建表与表查找（公开方法见 api_database.go）
// -----------------------------------------------------------------------------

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
	t.register()
	return t, nil
}

func (d *Database) table(name string, want TableKind) (*Table, error) {
	return d.lookup(name, want, false)
}
func (d *Database) lookup(name string, want TableKind, pin bool) (*Table, error) {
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
	for {
		if d.closed {
			return nil, ErrClosed
		}
		if err := d.retireErrors[def.ID]; err != nil {
			return nil, err
		}
		t := d.open[def.ID]
		if t == nil {
			break
		}
		if t.use != nil && t.use.done != nil {
			ch := t.use.done
			d.mu.Unlock()
			<-ch
			d.mu.Lock()
			def = d.registry.entries[name]
			continue
		}
		if pin {
			t.pin()
			d.byName.Store(name, t)
		}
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
	t.register()
	if pin {
		t.pin()
		d.byName.Store(name, t)
	}
	return t, nil
}

// -----------------------------------------------------------------------------
// 压力刷盘回调与关库
// -----------------------------------------------------------------------------

func (d *Database) flushTableByID(id uint32) error {
	d.mu.Lock()
	t := d.open[id]
	if err := d.retireErrors[id]; err != nil {
		d.mu.Unlock()
		return err
	}
	if d.closed {
		d.mu.Unlock()
		return nil
	}
	if t == nil {
		// 回调选择后可能恰好完成回收。在库锁内复核，避免误认重开后的新写入。
		_, blocker := d.journal.wal.Pressure()
		d.mu.Unlock()
		if blocker != id {
			return nil
		}
		return fmt.Errorf("tsdbv2: missing dirty table %d", id)
	}
	if !t.pin() {
		ch := t.use.done
		d.mu.Unlock()
		<-ch
		if f := d.journal.failure.Load(); f != nil {
			return f.err
		}
		return nil
	}
	d.mu.Unlock()
	defer t.unpinQuiet()
	return t.flushThrough(sealWAL)
}

func (d *Database) close() error {
	d.closedFlag.Store(true)
	d.mu.Lock()
	d.closed = true
	d.byName.Clear()
	d.mu.Unlock()
	// 先停掉压力刷盘与周期同步协程，再依次关闭各表，最后关共享日志和 TABLES 锁。
	d.journal.stopPressure()
	d.pressureJobs.Wait()
	err := d.closeTables()
	return errors.Join(err, d.journal.close(), d.registry.owner.Close())
}
