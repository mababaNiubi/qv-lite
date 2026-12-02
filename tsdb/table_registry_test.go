package tsdb

import (
	"sync"
	"testing"
	"time"
)

// newRegistryFixture builds a registry over a fresh tag dictionary in dir.
// The flush lock is a plain mutex: no table is involved.
func newRegistryFixture(t *testing.T, dir string) *tagRegistry {
	t.Helper()
	schema := &TableInfo{ColumnAttribute: ColumnAttribute{Name: "t", Type: ColumnTypeInt}}
	r := newTagRegistry(schema, &sync.Mutex{}, 1<<20, int64(time.Hour))
	if err := r.build(dir, 128); err != nil {
		t.Fatal(err)
	}
	// Meta.Close is idempotent, so a test may also close the registry itself
	// before reopening the same directory.
	t.Cleanup(func() { _ = r.Close() })
	return r
}

func TestTagRegistryResolveCreatesEachTagOnce(t *testing.T) {
	r := newRegistryFixture(t, t.TempDir())

	a, err := r.resolve("a", 1)
	if err != nil {
		t.Fatal(err)
	}
	// A known tag is found by name whatever hash the caller supplies.
	if again, err := r.resolve("a", 2); err != nil || again != a {
		t.Fatalf("second resolve of a = (%d, %v), want (%d, nil)", again, err, a)
	}
	b, err := r.resolve("b", 3)
	if err != nil {
		t.Fatal(err)
	}
	if a != 1 || b != 2 {
		t.Fatalf("codes = (%d, %d), want (1, 2) in first-seen order", a, b)
	}
	if got := len(r.columns); got != 2 || r.MaxPointDict != 2 {
		t.Fatalf("columns = %d, MaxPointDict = %d, want 2 and 2", got, r.MaxPointDict)
	}

	// Each code owns one column that carries the registry's shared schema and
	// limits.
	columnA, columnB := r.column(a), r.column(b)
	if columnA == nil || columnA == columnB {
		t.Fatal("the two codes do not own distinct columns")
	}
	if columnA.index != a || columnB.index != b {
		t.Fatalf("column indexes = (%d, %d), want (%d, %d)", columnA.index, columnB.index, a, b)
	}
	if columnA.tableInfo != r.schema {
		t.Fatal("column does not share the registry's schema")
	}
	if columnA.maxSegmentSize != 1<<20 || columnA.maxSegmentTimeInterval != int64(time.Hour) {
		t.Fatalf("column limits = (%d, %d), want (%d, %d)",
			columnA.maxSegmentSize, columnA.maxSegmentTimeInterval, 1<<20, int64(time.Hour))
	}
}

func TestTagRegistryLoadReportsUnknownTags(t *testing.T) {
	r := newRegistryFixture(t, t.TempDir())
	if code, ok := r.load("missing"); ok || code != 0 {
		t.Fatalf("load(missing) = (%d, %v), want (0, false)", code, ok)
	}

	code, err := r.resolve("known", 1)
	if err != nil {
		t.Fatal(err)
	}
	if got, ok := r.load("known"); !ok || got != code {
		t.Fatalf("load(known) = (%d, %v), want (%d, true)", got, ok, code)
	}
}

func TestTagRegistryReopenRebuildsEveryColumn(t *testing.T) {
	dir := t.TempDir()
	first := newRegistryFixture(t, dir)
	tags := []string{"a", "b", "c"}
	for i, tag := range tags {
		if code, err := first.resolve(tag, uint64(i)); err != nil || code != tagCode(i+1) {
			t.Fatalf("resolve(%q) = (%d, %v), want (%d, nil)", tag, code, err, i+1)
		}
	}
	// Close flushes the dictionary's buffered entries to disk.
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}

	second := newRegistryFixture(t, dir)
	if got := len(second.columns); got != len(tags) {
		t.Fatalf("columns after reopen = %d, want %d", got, len(tags))
	}
	for i, tag := range tags {
		code, ok := second.load(tag)
		if !ok || code != tagCode(i+1) {
			t.Fatalf("load(%q) after reopen = (%d, %v), want (%d, true)", tag, code, ok, i+1)
		}
		if col := second.column(code); col == nil || col.index != code {
			t.Fatalf("column for %q after reopen = %v, want one with index %d", tag, col, code)
		}
	}
	// Codes continue where the reopened dictionary left off.
	if code, err := second.resolve("d", 0); err != nil || code != 4 {
		t.Fatalf("resolve(d) after reopen = (%d, %v), want (4, nil)", code, err)
	}
}
