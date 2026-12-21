package engine

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/columncodec"
)

// TestWriteRefMatchesBatch writes the same points through the single-point
// handle path and through the string batch path, then compares the rows and
// the committed part bytes.
func TestWriteRefMatchesBatch(t *testing.T) {
	opts := Options{FlushInterval: -1, FloatPrecision: 2}
	baseDir, refDir := t.TempDir(), t.TempDir()
	base, err := openTestTable(baseDir, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = base.Close() })
	ref, err := openTestTable(refDir, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ref.Close() })

	tags := []string{tagN(0), tagN(1), tagN(2)}
	refs, err := ref.PrepareTags(tags)
	if err != nil {
		t.Fatal(err)
	}
	const rows = 2000
	batch := make([]Point, 0, 128)
	for k := 0; k < rows; k++ {
		for i, tag := range tags {
			// The same out-of-order and duplicate timestamps as the batch test.
			ts := testBase + int64((k*37)%rows)*int64(time.Second)
			v := float64(k%1000) / 100
			batch = append(batch, Point{Tag: tag, Timestamp: ts, Value: v})
			if err := ref.WriteRef(refs[i], ts, v); err != nil {
				t.Fatal(err)
			}
			if len(batch) == cap(batch) {
				if err := base.WriteBatch(batch); err != nil {
					t.Fatal(err)
				}
				batch = batch[:0]
			}
		}
	}
	if err := base.WriteBatch(batch); err != nil {
		t.Fatal(err)
	}

	check := func(stage string) {
		t.Helper()
		for _, tag := range tags {
			want, err := base.Query(tag, 0, 1<<62)
			if err != nil {
				t.Fatalf("%s: base %s: %v", stage, tag, err)
			}
			got, err := ref.Query(tag, 0, 1<<62)
			if err != nil {
				t.Fatalf("%s: ref %s: %v", stage, tag, err)
			}
			if !slices.Equal(got, want) {
				t.Fatalf("%s: %s has %d rows, want %d; first difference at %d", stage, tag, len(got), len(want), firstDiff(got, want))
			}
		}
	}
	check("memtable")
	if err := base.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := ref.Flush(); err != nil {
		t.Fatal(err)
	}
	check("part")
	if err := base.Close(); err != nil {
		t.Fatal(err)
	}
	if err := ref.Close(); err != nil {
		t.Fatal(err)
	}

	_, baseParts, _, _ := layout(baseDir)
	_, refParts, _, _ := layout(refDir)
	if !slices.Equal(baseParts, refParts) {
		t.Fatalf("part files differ: base %v, ref %v", baseParts, refParts)
	}
	for _, rel := range baseParts {
		a, err := os.ReadFile(filepath.Join(baseDir, rel))
		if err != nil {
			t.Fatal(err)
		}
		b, err := os.ReadFile(filepath.Join(refDir, rel))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(a, b) {
			t.Fatalf("%s differs between write paths", rel)
		}
	}
}

func TestWriteRefLifecycle(t *testing.T) {
	opts := Options{FlushInterval: -1, FloatPrecision: 2}
	dir := t.TempDir()
	db, err := openTestTable(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	other, err := openTestTable(t.TempDir(), opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = other.Close() })
	t.Cleanup(func() { _ = db.Close() })

	refs, err := db.PrepareTags([]string{tagN(0)})
	if err != nil {
		t.Fatal(err)
	}
	foreign, err := other.PrepareTags([]string{tagN(0)})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.WriteRef(SeriesRef{}, testBase, 1); !errors.Is(err, ErrInvalidSeriesRef) {
		t.Errorf("zero ref: %v, want ErrInvalidSeriesRef", err)
	}
	if err := db.WriteRef(foreign[0], testBase, 1); !errors.Is(err, ErrInvalidSeriesRef) {
		t.Errorf("foreign ref: %v, want ErrInvalidSeriesRef", err)
	}
	if err := db.WriteRef(refs[0], testBase, 1.5); err != nil {
		t.Fatal(err)
	}
	if got, err := db.Query(tagN(0), 0, 1<<62); err != nil || !slices.Equal(got, []Sample{{testBase, 1.5}}) {
		t.Fatalf("rows after write: %v, %v", got, err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db.WriteRef(refs[0], testBase+1, 2); !errors.Is(err, ErrClosed) {
		t.Errorf("write after close: %v, want ErrClosed", err)
	}

	reopened, err := openTestTable(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	if err := reopened.WriteRef(refs[0], testBase+2, 3); !errors.Is(err, ErrInvalidSeriesRef) {
		t.Errorf("ref after reopen: %v, want ErrInvalidSeriesRef", err)
	}
	fresh, err := reopened.PrepareTags([]string{tagN(0)})
	if err != nil {
		t.Fatal(err)
	}
	if err := reopened.WriteRef(fresh[0], testBase+2, 3); err != nil {
		t.Fatal(err)
	}
	if got, err := reopened.Query(tagN(0), 0, 1<<62); err != nil || !slices.Equal(got, []Sample{{testBase, 1.5}, {testBase + 2, 3}}) {
		t.Fatalf("reopened rows: %v, %v", got, err)
	}
}

func TestWriteRefRetentionAndNegativeTime(t *testing.T) {
	db, err := openTestTable(t.TempDir(), Options{FlushInterval: -1, Retention: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	now := time.Now().Add(time.Hour).UnixNano()
	db.now = func() int64 { return now }
	refs, err := db.PrepareTags([]string{tagN(0)})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.WriteRef(refs[0], now-2*int64(time.Hour), 1); !errors.Is(err, ErrExpired) {
		t.Errorf("old row: %v, want ErrExpired", err)
	}
	if err := db.WriteRef(refs[0], -1, 2); !errors.Is(err, ErrExpired) {
		t.Errorf("negative row with retention: %v, want ErrExpired", err)
	}
	if err := db.WriteRef(refs[0], now, 3); err != nil {
		t.Fatal(err)
	}
	if got, err := db.Query(tagN(0), 0, 1<<62); err != nil || !slices.Equal(got, []Sample{{now, 3}}) {
		t.Fatalf("rows after rejected writes: %v, %v", got, err)
	}
}

func TestWriteRefManagedTables(t *testing.T) {
	dir := t.TempDir()
	s, err := OpenStore(dir, Options{FlushInterval: -1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	database, err := s.CreateDatabase("plant")
	if err != nil {
		t.Fatal(err)
	}
	floatTable, err := database.CreateFloatTable("temperature", 2)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := database.CreateTable("counter", IntKind); err != nil {
		t.Fatal(err)
	}
	var intTable *Table
	for _, candidate := range database.open {
		if candidate.kind == columncodec.Int64 {
			intTable = candidate
		}
	}
	if intTable == nil {
		t.Fatal("int table was not opened")
	}
	intRefs, err := intTable.PrepareTags([]string{"pump"})
	if err != nil {
		t.Fatalf("prepare on int table: %v", err)
	}
	if err := intTable.WriteRef(intRefs[0], 1, 20.5); !errors.Is(err, ErrPreparedNotFloat) {
		t.Errorf("float WriteRef on int table: %v, want ErrPreparedNotFloat", err)
	}
	refs, err := floatTable.PrepareTags([]string{"pump"})
	if err != nil {
		t.Fatal(err)
	}
	if err := floatTable.WriteRef(refs[0], 1, 20.5); err != nil {
		t.Fatal(err)
	}
	if got, err := floatTable.Query("pump", 0, 2); err != nil || !slices.Equal(got, []Sample{{1, 20.5}}) {
		t.Fatalf("managed float rows: %v, %v", got, err)
	}
}

func TestWriteRefConcurrent(t *testing.T) {
	db, err := openTestTable(t.TempDir(), Options{FlushInterval: -1, FloatPrecision: 2})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	const tags = 8
	names := make([]string, tags)
	for i := range names {
		names[i] = tagN(i)
	}
	refs, err := db.PrepareTags(names)
	if err != nil {
		t.Fatal(err)
	}
	const writers, perWriter = 4, 500
	var wg sync.WaitGroup
	errs := make([]error, writers)
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for k := 0; k < perWriter; k++ {
				i := k % tags
				ts := testBase + int64(w)*int64(perWriter) + int64(k)
				if err := db.WriteRef(refs[i], ts, float64(w*1000+k)); err != nil {
					errs[w] = err
					return
				}
			}
		}()
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	total := 0
	for _, name := range names {
		got, err := db.Query(name, 0, 1<<62)
		if err != nil {
			t.Fatal(err)
		}
		total += len(got)
	}
	if want := writers * perWriter; total != want {
		t.Fatalf("rows %d, want %d", total, want)
	}
}
