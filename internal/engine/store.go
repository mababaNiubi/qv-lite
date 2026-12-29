package engine

import (
	"crypto/rand"
	"errors"
	"os"
	"path/filepath"
	"sync"

	"github.com/mababaNiubi/qv-lite/internal/disk"
)

// 本文件是整个 V2 存储实例的顶层入口（Store）。
//
// 对象职责与生命周期：
//   - Store：管理多库根目录与 CATALOG 登记表（该文件兼作整个实例的独占进程锁）。
//     OpenStore 初始化或读取 CATALOG → 按需 CreateDatabase / Database 懒打开 → Close 排干所有已打开库并放锁。
//   - databaseSlot：为单个数据库提供独立初始化锁，使多个协程并发打开同一库时只执行一次恢复，
//     同时不阻塞其他库的打开。
//
// 关键不变量：
//   - 每个新建数据库生成 16B 随机 Identity，同时写入父 CATALOG 记录和子 TABLES 文件头；
//     防止把无关库恢复进相同数字目录（如 db-1）时因表 ID 相同而串库。
//   - 已发布数据库的目录必含 wal/ 子目录；缺失说明拷贝不完整，必须拒开，绝不新建空日志掩盖数据丢失。

type Store struct {
	mu       sync.Mutex
	dir      string
	opts     Options
	registry *namedRegistry
	open     map[uint32]*databaseSlot
	closed   bool
}

type databaseSlot struct {
	err    error
	mu     sync.Mutex
	db     *Database
	closed bool
}

// DefaultDatabaseName 是单库直开入口 Open 默认打开或创建的库名。
const DefaultDatabaseName = "default"

// DB 是单库直开入口返回的轻量封装，直接内嵌 *Database 并托管底层单库 Store 的关闭。
type DB struct {
	*Database
	store *Store
}

// Open 打开或初始化一个单库嵌入式实例（内部自动管理 DefaultDatabaseName 库）。
// 需要一实例多库时，请改用 OpenStore。
func Open(dir string, opts Options) (*DB, error) {
	s, err := OpenStore(dir, opts)
	if err != nil {
		return nil, err
	}
	d, err := s.Database(DefaultDatabaseName)
	if errors.Is(err, ErrCatalogNotFound) {
		d, err = s.CreateDatabase(DefaultDatabaseName)
	}
	if err != nil {
		_ = s.Close()
		return nil, err
	}
	return &DB{Database: d, store: s}, nil
}

// Close 排干并关闭底层默认库及其共享日志，最后释放实例独占锁。
func (db *DB) Close() error {
	if db == nil || db.store == nil {
		return ErrClosed
	}
	return db.store.Close()
}

// OpenStore 打开多库多表根目录；若目录为空则初始化新的 CATALOG 文件。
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
	if opts.StoreMemtableBytes < 0 || opts.TableIdleTimeout < 0 || opts.MaxResidentTables < 0 || opts.StoreFrameCacheBytes < 0 {
		return nil, errors.New("tsdbv2: negative store resource limit")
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
			// 初次探测到 ReadDir 之间，另一并发 Open 可能刚建好了 CATALOG；若仍是不相关非空目录则继续报错。
			reg, err = openNamedRegistry(dir, "CATALOG", false, nil)
		}
	}
	if err != nil {
		return nil, err
	}
	opts.resources = newResources(opts)
	return &Store{dir: dir, opts: opts, registry: reg, open: make(map[uint32]*databaseSlot)}, nil
}

// CreateDatabase 持久化发布一个新的空命名数据库（子目录、TABLES 与共享 WAL 目录就绪后才写入 CATALOG）。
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
	// 生成随机 Identity 绑定父 CATALOG 与子 TABLES，防止目录替换后表 ID 撞号误认。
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
	s.opts.resources.dbs.Add(1)
	return db, nil
}

// Database 按名称懒打开已存在的数据库（其他数据库保持未打开状态）。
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
	if slot.err != nil {
		return nil, slot.err
	}
	if slot.db != nil {
		return slot.db, nil
	}
	dir := catalogChild(s.dir, "db", d.ID)
	reg, err := openNamedRegistry(dir, "TABLES", false, &d)
	if err != nil {
		return nil, err
	}
	// 已发布数据库必须有 wal/ 目录；缺失说明目录拷贝残缺，绝不新建空 WAL。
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
	s.opts.resources.dbs.Add(1)
	return db, nil
}

// Close 先排干所有已打开数据库的写入与共享日志，最后释放 Store 实例锁。
func (s *Store) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return ErrClosed
	}
	s.closed = true
	dbs := s.open
	s.mu.Unlock()
	g := s.opts.resources
	if g.stop != nil {
		close(g.stop)
		<-g.stopped
	}
	var err error
	for _, slot := range dbs {
		slot.mu.Lock()
		slot.closed = true
		db := slot.db
		slot.db = nil
		err = errors.Join(err, slot.err)
		slot.mu.Unlock()
		if db != nil {
			err = errors.Join(err, db.close())
			g.dbs.Add(-1)
		}
	}
	return errors.Join(err, s.registry.owner.Close())
}
