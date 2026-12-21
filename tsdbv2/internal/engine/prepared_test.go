package engine

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/columncodec"
)

func TestPreparedWriteMatchesBatch(t *testing.T) {
	opts := Options{FlushInterval: -1, FloatPrecision: 2}
	baseDir, prepDir := t.TempDir(), t.TempDir()
	base, err := openTestTable(baseDir, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = base.Close() })
	prep, err := openTestTable(prepDir, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = prep.Close() })

	tags := []string{tagN(0), tagN(1), tagN(2)}
	refs, err := prep.PrepareTags(tags)
	if err != nil {
		t.Fatal(err)
	}
	const rows = 2000
	points := make([]Point, 0, 128)
	refPoints := make([]RefPoint, 0, 128)
	flush := func() {
		t.Helper()
		if err := base.WriteBatch(points); err != nil {
			t.Fatal(err)
		}
		if err := prep.WriteBatchRefs(refPoints); err != nil {
			t.Fatal(err)
		}
		points, refPoints = points[:0], refPoints[:0]
	}
	for k := 0; k < rows; k++ {
		for i, tag := range tags {
			// Out-of-order timestamps and duplicate timestamps exercise the
			// same replacement path as WriteBatch.
			ts := testBase + int64((k*37)%rows)*int64(time.Second)
			v := float64(k%1000) / 100
			points = append(points, Point{Tag: tag, Timestamp: ts, Value: v})
			refPoints = append(refPoints, RefPoint{Ref: refs[i], Timestamp: ts, Value: v})
			if len(points) == cap(points) {
				flush()
			}
		}
	}
	flush()

	check := func(stage string) {
		t.Helper()
		for _, tag := range tags {
			want, err := base.Query(tag, 0, 1<<62)
			if err != nil {
				t.Fatalf("%s: base %s: %v", stage, tag, err)
			}
			got, err := prep.Query(tag, 0, 1<<62)
			if err != nil {
				t.Fatalf("%s: prepared %s: %v", stage, tag, err)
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
	if err := prep.Flush(); err != nil {
		t.Fatal(err)
	}
	check("part")
	if err := base.Close(); err != nil {
		t.Fatal(err)
	}
	if err := prep.Close(); err != nil {
		t.Fatal(err)
	}

	// The two write paths must produce the same committed part bytes.
	_, baseParts, _, _ := layout(baseDir)
	_, prepParts, _, _ := layout(prepDir)
	if !slices.Equal(baseParts, prepParts) {
		t.Fatalf("part files differ: base %v, prepared %v", baseParts, prepParts)
	}
	for _, rel := range baseParts {
		a, err := os.ReadFile(filepath.Join(baseDir, rel))
		if err != nil {
			t.Fatal(err)
		}
		b, err := os.ReadFile(filepath.Join(prepDir, rel))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(a, b) {
			t.Fatalf("%s differs between write paths", rel)
		}
	}
}

func firstDiff(got, want []Sample) int {
	for i := range min(len(got), len(want)) {
		if got[i] != want[i] {
			return i
		}
	}
	return min(len(got), len(want))
}

func TestPreparedRefsAcrossSealAndFlush(t *testing.T) {
	opts := Options{FlushInterval: -1, FloatPrecision: 2, MemtableBytes: 16 * 1024}
	dir := t.TempDir()
	db, err := openTestTable(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	tags := make([]string, 20)
	for i := range tags {
		tags[i] = tagN(i)
	}
	refs, err := db.PrepareTags(tags)
	if err != nil {
		t.Fatal(err)
	}
	write := func(from, to int) {
		t.Helper()
		batch := make([]RefPoint, 0, 256)
		for k := from; k < to; k++ {
			for i := range tags {
				batch = append(batch, RefPoint{
					Ref:       refs[i],
					Timestamp: testBase + int64(k)*int64(time.Second),
					Value:     float64(i*10000+k) / 100,
				})
				if len(batch) == cap(batch) {
					if err := db.WriteBatchRefs(batch); err != nil {
						t.Fatal(err)
					}
					batch = batch[:0]
				}
			}
		}
		if err := db.WriteBatchRefs(batch); err != nil {
			t.Fatal(err)
		}
	}
	write(0, 300)
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	write(300, 600)

	for i, tag := range tags {
		got, err := db.Query(tag, 0, 1<<62)
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != 600 {
			t.Fatalf("%s: %d rows, want 600", tag, len(got))
		}
		for k, row := range got {
			want := Sample{testBase + int64(k)*int64(time.Second), float64(i*10000+k) / 100}
			if row != want {
				t.Fatalf("%s row %d = %+v, want %+v", tag, k, row, want)
			}
		}
	}
}

func TestPreparedRefLifecycle(t *testing.T) {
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

	refs, err := db.PrepareTags([]string{tagN(0), tagN(0)})
	if err != nil {
		t.Fatal(err)
	}
	if refs[0] != refs[1] {
		t.Fatal("duplicate tags resolved to different series")
	}
	point := RefPoint{Ref: refs[0], Timestamp: testBase, Value: 1.5}
	if err := other.WriteBatchRefs([]RefPoint{point}); !errors.Is(err, ErrInvalidSeriesRef) {
		t.Errorf("foreign ref: %v, want ErrInvalidSeriesRef", err)
	}
	if err := db.WriteBatchRefs([]RefPoint{{Timestamp: testBase, Value: 1}}); !errors.Is(err, ErrInvalidSeriesRef) {
		t.Errorf("zero ref: %v, want ErrInvalidSeriesRef", err)
	}
	if err := db.WriteBatchRefs([]RefPoint{point}); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db.WriteBatchRefs([]RefPoint{point}); !errors.Is(err, ErrClosed) {
		t.Errorf("write after close: %v, want ErrClosed", err)
	}
	if _, err := db.PrepareTags([]string{tagN(1)}); !errors.Is(err, ErrClosed) {
		t.Errorf("prepare after close: %v, want ErrClosed", err)
	}

	reopened, err := openTestTable(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	if err := reopened.WriteBatchRefs([]RefPoint{point}); !errors.Is(err, ErrInvalidSeriesRef) {
		t.Errorf("ref after reopen: %v, want ErrInvalidSeriesRef", err)
	}
	newRefs, err := reopened.PrepareTags([]string{tagN(0)})
	if err != nil {
		t.Fatal(err)
	}
	if err := reopened.WriteBatchRefs([]RefPoint{{Ref: newRefs[0], Timestamp: testBase + 1, Value: 2.5}}); err != nil {
		t.Fatal(err)
	}
	got, err := reopened.Query(tagN(0), 0, 1<<62)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, []Sample{{testBase, 1.5}, {testBase + 1, 2.5}}) {
		t.Fatalf("reopened rows: %v", got)
	}
}

func TestPreparedRetentionRejectsOldWrites(t *testing.T) {
	const tag = "plant/sensor/00000000"
	db, err := openTestTable(t.TempDir(), Options{FlushInterval: -1, FloatPrecision: 2, Retention: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	now := time.Now().Add(time.Hour).UnixNano()
	db.now = func() int64 { return now }
	refs, err := db.PrepareTags([]string{tag})
	if err != nil {
		t.Fatal(err)
	}
	write := func(ts int64, v float64) error {
		return db.WriteBatchRefs([]RefPoint{{Ref: refs[0], Timestamp: ts, Value: v}})
	}
	if err := write(now-2*int64(time.Hour), 1); !errors.Is(err, ErrExpired) {
		t.Errorf("old row: %v, want ErrExpired", err)
	}
	if err := write(-1, 2); !errors.Is(err, ErrExpired) {
		t.Errorf("negative row with retention: %v, want ErrExpired", err)
	}
	if err := write(now, 3); err != nil {
		t.Fatal(err)
	}
	got, err := db.Query(tag, 0, 1<<62)
	if err != nil || !slices.Equal(got, []Sample{{now, 3}}) {
		t.Fatalf("rows after rejected writes: %v, %v", got, err)
	}
}

func TestPreparedManagedFloatTable(t *testing.T) {
	dir := t.TempDir()
	opts := Options{FlushInterval: -1}
	s, err := OpenStore(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if s != nil {
			_ = s.Close()
		}
	})
	database, err := s.CreateDatabase("plant")
	if err != nil {
		t.Fatal(err)
	}
	table, err := database.CreateFloatTable("temperature", 2)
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
	if err := intTable.WriteBatchRefs([]RefPoint{{Ref: intRefs[0], Timestamp: 1, Value: 20.5}}); !errors.Is(err, ErrPreparedNotFloat) {
		t.Errorf("float WriteBatchRefs on int table: %v, want ErrPreparedNotFloat", err)
	}
	refs, err := table.PrepareTags([]string{"pump"})
	if err != nil {
		t.Fatal(err)
	}
	if err := table.WriteBatchRefs([]RefPoint{{Ref: refs[0], Timestamp: 1, Value: 20.5}}); err != nil {
		t.Fatal(err)
	}
	if got, err := table.Query("pump", 0, 2); err != nil || !slices.Equal(got, []Sample{{1, 20.5}}) {
		t.Fatalf("managed float rows: %v, %v", got, err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = nil
	if err := table.WriteBatchRefs([]RefPoint{{Ref: refs[0], Timestamp: 2, Value: 21}}); !errors.Is(err, ErrClosed) {
		t.Errorf("managed ref after store close: %v, want ErrClosed", err)
	}

	s, err = OpenStore(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	database, err = s.Database("plant")
	if err != nil {
		t.Fatal(err)
	}
	table, err = database.FloatTable("temperature")
	if err != nil {
		t.Fatal(err)
	}
	if err := table.WriteBatchRefs([]RefPoint{{Ref: refs[0], Timestamp: 2, Value: 21}}); !errors.Is(err, ErrInvalidSeriesRef) {
		t.Errorf("managed ref after reopen: %v, want ErrInvalidSeriesRef", err)
	}
	refs, err = table.PrepareTags([]string{"pump"})
	if err != nil {
		t.Fatal(err)
	}
	if err := table.WriteBatchRefs([]RefPoint{{Ref: refs[0], Timestamp: 2, Value: 21}}); err != nil {
		t.Fatal(err)
	}
	if got, err := table.Query("pump", 0, 3); err != nil || !slices.Equal(got, []Sample{{1, 20.5}, {2, 21}}) {
		t.Fatalf("reopened managed rows: %v, %v", got, err)
	}
}

func TestPreparedManagedTagGaps(t *testing.T) {
	dir := t.TempDir()
	opts := Options{FlushInterval: -1}
	s, err := OpenStore(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	database, err := s.CreateDatabase("plant")
	if err != nil {
		t.Fatal(err)
	}
	table, err := database.CreateFloatTable("temperature", 2)
	if err != nil {
		t.Fatal(err)
	}
	const tags = 100
	names := make([]string, tags)
	for i := range names {
		names[i] = tagN(i)
	}
	refs, err := table.PrepareTags(names)
	if err != nil {
		t.Fatal(err)
	}
	// The first published block references ids 50, 3, 99 and a later
	// incremental id. The prepared ids in between have no points yet and
	// must still be declared in order.
	extra, err := table.PrepareTag(tagN(100))
	if err != nil {
		t.Fatal(err)
	}
	var points []RefPoint
	for _, i := range []int{50, 3, 99} {
		points = append(points, RefPoint{Ref: refs[i], Timestamp: testBase + int64(i), Value: float64(i)})
	}
	points = append(points, RefPoint{Ref: extra, Timestamp: testBase + 100, Value: 100})
	if err := table.WriteBatchRefs(points); err != nil {
		t.Fatal(err)
	}
	check := func(table FloatTable, stage string) {
		t.Helper()
		for _, i := range []int{50, 3, 99, 100} {
			tag := tagN(i)
			got, err := table.Query(tag, 0, 1<<62)
			if err != nil {
				t.Fatalf("%s: %s: %v", stage, tag, err)
			}
			want := []Sample{{testBase + int64(i), float64(i)}}
			if !slices.Equal(got, want) {
				t.Fatalf("%s: %s = %v, want %v", stage, tag, got, want)
			}
		}
	}
	check(table, "memtable")
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = OpenStore(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	database, err = s.Database("plant")
	if err != nil {
		t.Fatal(err)
	}
	table, err = database.FloatTable("temperature")
	if err != nil {
		t.Fatal(err)
	}
	check(table, "reopened")
}

func TestPreparedManagedTagGapsRecoverFromWAL(t *testing.T) {
	dir := t.TempDir()
	opts := Options{FlushInterval: -1}
	s, err := OpenStore(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	database, err := s.CreateDatabase("plant")
	if err != nil {
		t.Fatal(err)
	}
	table, err := database.CreateFloatTable("temperature", 2)
	if err != nil {
		t.Fatal(err)
	}
	const tags = 1000
	names := make([]string, tags)
	for i := range names {
		names[i] = tagN(i)
	}
	refs, err := table.PrepareTags(names)
	if err != nil {
		t.Fatal(err)
	}
	// Reference only the last prepared id. The shared WAL must declare every
	// name in between so recovery can rebuild the catalog in id order.
	if err := table.WriteBatchRefs([]RefPoint{{Ref: refs[tags-1], Timestamp: testBase, Value: 1.5}}); err != nil {
		t.Fatal(err)
	}
	if err := table.Sync(); err != nil {
		t.Fatal(err)
	}
	if got, err := table.Query(names[tags-1], 0, 1<<62); err != nil || !slices.Equal(got, []Sample{{testBase, 1.5}}) {
		t.Fatalf("before crash: %v, %v", got, err)
	}

	// Drop the table without a checkpoint, leaving the accepted batch only in
	// the shared WAL. Capture the engine before Store.Close tears it down.
	view, ok := table.(floatTableView)
	if !ok {
		t.Fatalf("table handle type %T", table)
	}
	engine, ok := view.FloatTable.(*Table)
	if !ok {
		t.Fatalf("table engine type %T", view.FloatTable)
	}
	engine.abandon()
	_ = s.Close()

	s, err = OpenStore(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	database, err = s.Database("plant")
	if err != nil {
		t.Fatal(err)
	}
	table, err = database.FloatTable("temperature")
	if err != nil {
		t.Fatal(err)
	}
	if got, err := table.Query(names[tags-1], 0, 1<<62); err != nil || !slices.Equal(got, []Sample{{testBase, 1.5}}) {
		t.Fatalf("after WAL recovery: %v, %v", got, err)
	}
}

func TestPreparedIncrementalTags(t *testing.T) {
	opts := Options{FlushInterval: -1, FloatPrecision: 2}
	db, err := openTestTable(t.TempDir(), opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	first, err := db.PrepareTags([]string{tagN(0), tagN(1)})
	if err != nil {
		t.Fatal(err)
	}
	second, err := db.PrepareTag(tagN(2))
	if err != nil {
		t.Fatal(err)
	}
	again, err := db.PrepareTag(tagN(0))
	if err != nil {
		t.Fatal(err)
	}
	if again != first[0] {
		t.Fatal("preparing an existing tag returned a different ref")
	}
	more, err := db.PrepareTags([]string{tagN(1), tagN(3)})
	if err != nil {
		t.Fatal(err)
	}
	if more[0] != first[1] {
		t.Fatal("PrepareTags changed an existing tag's ref")
	}
	refs := []SeriesRef{first[0], first[1], second, more[1]}
	for i, ref := range refs {
		if err := db.WriteBatchRefs([]RefPoint{{Ref: ref, Timestamp: testBase + int64(i), Value: float64(i)}}); err != nil {
			t.Fatal(err)
		}
	}
	for i, tag := range []string{tagN(0), tagN(1), tagN(2), tagN(3)} {
		got, err := db.Query(tag, 0, 1<<62)
		if err != nil || !slices.Equal(got, []Sample{{testBase + int64(i), float64(i)}}) {
			t.Fatalf("%s: %v, %v", tag, got, err)
		}
	}
	if _, err := db.PrepareTag(tagN(4)); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := db.PrepareTag(tagN(5)); !errors.Is(err, ErrClosed) {
		t.Errorf("prepare after close: %v, want ErrClosed", err)
	}
}
