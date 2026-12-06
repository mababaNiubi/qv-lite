package tsdbv2

import (
	"math"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

func archiveFiles(t *testing.T, dir string) []string {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(dir, "data", "*.qvp"))
	if err != nil {
		t.Fatal(err)
	}
	return files
}

func TestArchiveAppendRetireAndReopen(t *testing.T) {
	dir := t.TempDir()
	o := Options{FlushInterval: -1, PartitionInterval: time.Hour, MaxParts: 2, Sync: Synced}
	open := func() *DB {
		t.Helper()
		db, err := Open(dir, o)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		return db
	}
	db := open()
	write := func(ts int64, v float64) {
		t.Helper()
		if err := db.Write("gauge", ts, v); err != nil {
			t.Fatal(err)
		}
		if err := db.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	check := func(want ...Sample) {
		t.Helper()
		got, err := db.Query("gauge", 0, math.MaxInt64)
		if err != nil || !slices.Equal(got, want) {
			t.Fatalf("rows %v error %v, want %v", got, err, want)
		}
		last, ok, err := db.QueryLatest("gauge")
		if err != nil || !ok || last != want[len(want)-1] {
			t.Fatalf("latest %v, %t, %v", last, ok, err)
		}
	}
	write(1, 10)
	write(2, 20)
	files := archiveFiles(t, dir)
	if len(files) != 1 || db.PartCount() != 2 {
		t.Fatalf("two flushes in one partition: %v files, %d extents", files, db.PartCount())
	}
	old := db.acquire()
	write(2, 21)
	if _, err := os.Stat(files[0]); err != nil {
		t.Fatal("old reader lost its file", err)
	}
	rows, err := old.parts[0].read(db.cat.resolve("gauge").id, 2, 2, nil, new(readBuf))
	if err != nil || !slices.Equal(rows, []Sample{{2, 20}}) {
		t.Fatalf("pinned reader: %v, %v", rows, err)
	}
	db.release(old)
	if _, err := os.Stat(files[0]); !os.IsNotExist(err) {
		t.Fatalf("retired generation still present: %v", err)
	}
	check(Sample{1, 10}, Sample{2, 21})
	next := int64(time.Hour)
	write(next, 30)
	write(1, 11)
	check(Sample{1, 11}, Sample{2, 21}, Sample{next, 30})
	if len(archiveFiles(t, dir)) != 2 {
		t.Fatal("historical overwrite created another file")
	}
	if _, err := db.Expire(next); err != nil {
		t.Fatal(err)
	}
	if len(archiveFiles(t, dir)) != 1 {
		t.Fatal("expired partition was not reclaimed")
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = open()
	check(Sample{next, 30})
}

func TestArchiveHandleEviction(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir, Options{PartitionInterval: time.Second, FlushInterval: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var pts []Point
	for i := range 70 {
		pts = append(pts, Point{"gauge", int64(i) * int64(time.Second), float64(i)})
	}
	if err := db.WriteBatch(pts); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	handles := &db.parts.archives.handles
	open := func(slots []archiveHandle) int {
		n := 0
		for i := range slots {
			if slots[i].f != nil {
				n++
			}
		}
		return n
	}
	if r, w := open(handles.readers[:]), open(handles.writers[:]); r != 0 || w != 8 {
		t.Fatalf("flush opened %d reader and %d writer handles, want 0 and 8", r, w)
	}
	for i := len(pts) - 1; i >= 0; i-- {
		p := pts[i]
		got, err := db.Query("gauge", p.Timestamp, p.Timestamp)
		if err != nil || len(got) != 1 || got[0] != (Sample{p.Timestamp, p.Value}) {
			t.Fatalf("evicted handle for partition %d: %v, %v", i, got, err)
		}
	}
	if r := open(handles.readers[:]); r != len(handles.readers) {
		t.Fatalf("queries used %d read handles, want %d", r, len(handles.readers))
	}
	if _, err := db.Expire(70 * int64(time.Second)); err != nil {
		t.Fatal(err)
	}
	if len(archiveFiles(t, dir)) != 0 || open(handles.readers[:])+open(handles.writers[:]) != 0 {
		t.Fatal("retired partition kept an archive or handle open")
	}
}
