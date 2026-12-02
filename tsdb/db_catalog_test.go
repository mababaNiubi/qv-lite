package tsdb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/mababaNiubi/variant"
)

// A table that fails to open must not be registered: previously the catalog
// entry was appended before construction, leaving TableNames listing a table
// that does not exist and making the name impossible to retry.
func TestCreateTableFailureLeavesNoCatalogEntry(t *testing.T) {
	db, err := Open(Config{Path: t.TempDir()}, context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	// Make meta.json a directory so NewMeta fails after CreateTable has passed
	// its validation.
	name := "broken"
	if err := os.MkdirAll(filepath.Join(db.Path, name, metaFile), 0o755); err != nil {
		t.Fatal(err)
	}
	info := TableInfo{ColumnAttribute: ColumnAttribute{Name: name, Type: ColumnTypeInt}}
	if err := db.CreateTable(info); err == nil {
		t.Fatal("CreateTable succeeded despite an unreadable meta path")
	}
	if names := db.TableNames(); len(names) != 0 {
		t.Fatalf("TableNames() = %v after a failed create, want none", names)
	}
	if n := len(db.TableInfos()); n != 0 {
		t.Fatalf("TableInfos() has %d entries after a failed create, want 0", n)
	}
	// The retry must report the real I/O error, not "table already exists".
	if err := db.CreateTable(info); errors.Is(err, ErrorTableExists) {
		t.Fatalf("retry after a failed create reports ErrorTableExists; the failed name is still registered")
	}
}

// CreateTable is documented as safe for concurrent use: every call must be
// registered exactly once in memory and in table.json.
func TestCreateTableConcurrent(t *testing.T) {
	db, err := Open(Config{Path: t.TempDir()}, context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	const n = 8
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			errs[i] = db.CreateTable(TableInfo{ColumnAttribute: ColumnAttribute{
				Name: fmt.Sprintf("t%d", i),
				Type: ColumnTypeInt,
			}})
		}(i)
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("CreateTable(t%d): %v", i, err)
		}
	}

	if names := db.TableNames(); len(names) != n {
		t.Fatalf("TableNames() has %d entries, want %d: %v", len(names), n, names)
	}
	seen := make(map[string]bool, n)
	for _, info := range db.TableInfos() {
		if seen[info.Name] {
			t.Fatalf("table %q is registered twice", info.Name)
		}
		seen[info.Name] = true
	}
	if len(seen) != n {
		t.Fatalf("TableInfos() has %d distinct tables, want %d", len(seen), n)
	}

	data, err := os.ReadFile(filepath.Join(db.Path, tableInfoFile))
	if err != nil {
		t.Fatal(err)
	}
	var persisted []TableInfo
	if err := json.Unmarshal(data, &persisted); err != nil {
		t.Fatalf("table.json after concurrent creates is invalid: %v\n%s", err, data)
	}
	if len(persisted) != n {
		t.Fatalf("table.json has %d entries, want %d; concurrent creates lost updates", len(persisted), n)
	}
}

// The default table is created lazily, so concurrent first writes race to
// create it. Losing that race must not fail the write.
func TestDefaultTableConcurrentCreation(t *testing.T) {
	db, err := Open(Config{Path: t.TempDir()}, context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	const n = 8
	base := time.Now().UnixNano()
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, errs[i] = db.Write("", "tag", base+int64(i), variant.NewInt64(int64(i)))
		}(i)
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("Write %d to the implicit default table: %v", i, err)
		}
	}

	points, err := db.QueryAll("", "tag", base-1, base+int64(n)+1, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(points) != n {
		t.Fatalf("default table has %d points, want %d", len(points), n)
	}
}
