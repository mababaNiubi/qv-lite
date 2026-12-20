package engine

import (
	"crypto/rand"
	"errors"
	"os"
	"path/filepath"
	"sync"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/disk"
)

// Store 管理多库根目录及 CATALOG 文件（同时充当实例独占锁）。
// Close 会排干所有已打开的数据库并释放实例锁。
type Store struct {
	mu       sync.Mutex
	dir      string
	opts     Options
	registry *namedRegistry
	open     map[uint32]*databaseSlot
	closed   bool
}

// databaseSlot 保证并发打开同一个库时共享一次恢复结果，同时不阻塞其他库的打开。
type databaseSlot struct {
	mu     sync.Mutex
	db     *Database
	closed bool
}

// OpenStore 打开多库多表根目录；若目录为空则初始化新的 CATALOG。
func OpenStore(dir string, opts Options) (*Store, error) {
	if opts.WriteBufferBytes != 0 && opts.WriteBufferBytes < 64<<10 {
		return nil, ErrWriteBufferOptions
	}
	if opts.FloatPrecision < 0 || opts.FloatPrecision > maxManagedPrecision {
		return nil, errors.New("tsdbv2: managed float precision must be between 0 and 19")
	}
	if opts.WALBudgetBytes < 0 {
		return nil, errors.New("tsdbv2: negative database WAL budget")
	}
	opts.setDefaults()
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, err
	}
	reg, err := openNamedRegistry(dir, "CATALOG", false, nil)
	if os.IsNotExist(err) {
		children, readErr := os.ReadDir(dir)
		if readErr != nil {
			return nil, readErr
		}
		if len(children) == 0 {
			reg, err = openNamedRegistry(dir, "CATALOG", true, nil)
			if os.IsExist(err) {
				reg, err = openNamedRegistry(dir, "CATALOG", false, nil)
			}
		} else {
			// A racing first Open may have installed the catalog between our
			// initial lookup and ReadDir. An unrelated nonempty root still fails.
			reg, err = openNamedRegistry(dir, "CATALOG", false, nil)
		}
	}
	if err != nil {
		return nil, err
	}
	return &Store{dir: dir, opts: opts, registry: reg, open: make(map[uint32]*databaseSlot)}, nil
}

// CreateDatabase durably publishes a new empty, named database.
func (s *Store) CreateDatabase(name string) (*Database, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrClosed
	}
	d, dir, err := s.registry.allocate(s.dir, "db", name)
	if err != nil {
		return nil, err
	}
	// An unrelated database restored into this numeric directory may have
	// the same table IDs. Bind both catalogs before recovery touches any data.
	d.Identity = make([]byte, 16)
	if _, err = rand.Read(d.Identity); err != nil {
		return nil, err
	}
	reg, err := openNamedRegistry(dir, "TABLES", true, &d)
	if err != nil {
		return nil, err
	}
	db, err := openDatabase(dir, s.opts, reg)
	if err != nil {
		return nil, err
	}
	if err = disk.SyncDir(dir); err == nil {
		err = s.registry.publish(d)
	}
	if err != nil {
		db.close()
		return nil, err
	}
	s.open[d.ID] = &databaseSlot{db: db}
	return db, nil
}

// Database opens an existing database. Other databases remain unopened.
func (s *Store) Database(name string) (*Database, error) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil, ErrClosed
	}
	d, ok := s.registry.entries[name]
	if !ok {
		s.mu.Unlock()
		return nil, ErrCatalogNotFound
	}
	slot := s.open[d.ID]
	if slot == nil {
		slot = &databaseSlot{}
		s.open[d.ID] = slot
	}
	s.mu.Unlock()
	slot.mu.Lock()
	defer slot.mu.Unlock()
	if slot.closed {
		return nil, ErrClosed
	}
	if slot.db != nil {
		return slot.db, nil
	}
	dir := catalogChild(s.dir, "db", d.ID)
	reg, err := openNamedRegistry(dir, "TABLES", false, &d)
	if err != nil {
		return nil, err
	}
	// A published database always owns this directory. Missing storage is
	// evidence of an incomplete copy and must never create a fresh journal.
	info, err := os.Stat(filepath.Join(dir, "wal"))
	if err == nil && !info.IsDir() {
		err = errCorrupt
	}
	if err != nil {
		reg.owner.Close()
		return nil, err
	}
	db, err := openDatabase(dir, s.opts, reg)
	if err != nil {
		return nil, err
	}
	slot.db = db
	return db, nil
}

// Close drains writes before releasing the shared logs and store lock.
func (s *Store) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return ErrClosed
	}
	s.closed = true
	dbs := s.open
	s.mu.Unlock()
	var err error
	for _, slot := range dbs {
		slot.mu.Lock()
		slot.closed = true
		db := slot.db
		slot.mu.Unlock()
		if db != nil {
			err = errors.Join(err, db.close())
		}
	}
	return errors.Join(err, s.registry.owner.Close())
}
