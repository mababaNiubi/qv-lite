package engine

import (
	"errors"
	"path/filepath"
	"sync"
)

// 测试统一从真实实例创建或重开一张表，关闭及模拟崩溃时连同库级日志一起释放。
var testStores sync.Map

func testTableDir(root string) string { return filepath.Join(root, "db-1", "t-1") }
func testWALDir(root string) string   { return filepath.Join(root, "db-1", "wal") }
func openTestTable(dir string, opts Options) (*DB, error) {
	s, err := OpenStore(dir, opts)
	if err != nil {
		return nil, err
	}
	d, err := s.Database("test")
	if errors.Is(err, ErrCatalogNotFound) {
		d, err = s.CreateDatabase("test")
	}
	if err != nil {
		s.Close()
		return nil, err
	}
	t, err := d.table("points", FloatKind)
	if errors.Is(err, ErrCatalogNotFound) {
		t, err = d.createTable("points", FloatKind, opts.FloatPrecision, nil)
	}
	if err != nil {
		s.Close()
		return nil, err
	}
	testStores.Store(t, s)
	return t, nil
}
func (db *DB) Close() error {
	s, ok := testStores.LoadAndDelete(db)
	if !ok {
		return ErrClosed
	}
	return s.(*Store).Close()
}
func (db *DB) abandon() {
	s, ok := testStores.LoadAndDelete(db)
	if !ok {
		return
	}
	d := db.shared.owner
	d.journal.stopPressure()
	db.abortWorkers()
	d.journal.close()
	d.registry.owner.Close()
	s.(*Store).registry.owner.Close()
}
func activeWALPath(db *DB) string {
	paths, _ := filepath.Glob(filepath.Join(db.shared.owner.dir, "wal", "*.wal"))
	return paths[len(paths)-1]
}

// 单元测试直接检查发布前的状态，不启动后台线程。
func newTestEngine(dir string, id uint32, kind TableKind) (*DB, error) {
	if err := initTableFiles(dir, id); err != nil {
		return nil, err
	}
	return openSharedTable(dir, Options{}, id, &Database{}, schemaFor(kind, 1, nil))
}
