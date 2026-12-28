package engine

import (
	"fmt"
	"io"
	"os"
	"sync"
	"testing"
	"time"
)

type pausedMergeReader struct {
	io.ReaderAt
	entered, resume chan struct{}
	once            sync.Once
}

func (r *pausedMergeReader) ReadAt(p []byte, off int64) (int, error) {
	r.once.Do(func() { close(r.entered); <-r.resume })
	return r.ReaderAt.ReadAt(p, off)
}

func TestMergeOwnsOnlySelectedParts(t *testing.T) {
	dir := t.TempDir()
	opts := Options{FlushInterval: -1, MaxParts: 32, PartitionInterval: time.Hour, WriteBufferBytes: 1 << 20}
	db, err := openTestTable(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer db.abandon()
	flush := func(ts int64) {
		if err := db.Write("k", ts, 1); err != nil {
			t.Fatal(err)
		}
		if err := db.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	for i := 1; i <= 7; i++ {
		flush(int64(i))
	}
	waitAsyncMerges(t, db, 5*time.Second)
	input := db.view.current.Load().parts[0]
	block := &pausedMergeReader{ReaderAt: input.f, entered: make(chan struct{}), resume: make(chan struct{})}
	input.f = block
	resume := sync.OnceFunc(func() { close(block.resume) })
	defer resume()
	flush(8)
	select {
	case <-block.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("merge did not start")
	}
	old := db.view.current.Load()
	flush(int64(time.Hour) + 1)
	if m := db.Stats().Memtables; m.Retained != 0 || m.Sealed != 0 {
		t.Errorf("background merge retained memory: %+v", m)
	}
	if n := old.refs.Load(); n != 0 {
		t.Errorf("merge retained %d snapshot references", n)
	}
	if n, err := db.Expire(int64(time.Hour)); err != nil || n != 8 {
		t.Fatalf("expire %d: %v", n, err)
	}
	if input.refs.Load() != 1 {
		t.Fatal("expired input not pinned")
	}
	if _, err := os.Stat(input.path); err != nil {
		t.Fatal(err)
	}
	resume()
	waitAsyncMerges(t, db, 5*time.Second)
	if input.refs.Load() != 0 {
		t.Fatal("leaked input reference")
	}
	if _, ok := db.parts.archives.Lookup(partRef{ID: input.id, Partition: input.pid}); ok {
		t.Fatal("expired extent still registered")
	}
	if _, err := os.Stat(input.path); !os.IsNotExist(err) {
		t.Fatalf("expired archive not removed: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := openTestTable(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	rows, err := reopened.Query("k", 0, 1<<62)
	if err != nil || len(rows) != 1 || rows[0].Tms != int64(time.Hour)+1 {
		t.Fatalf("recovered %v %v", rows, err)
	}
}

func TestMemtableStatsViewLifetime(t *testing.T) {
	for _, budget := range []int64{0, 1 << 20} {
		t.Run(fmt.Sprint(budget), func(t *testing.T) {
			db, err := openTestTable(t.TempDir(), Options{FlushInterval: -1, WriteBufferBytes: budget})
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			if err = db.Write("k", 5, 3); err != nil {
				t.Fatal(err)
			}
			if err = db.Sync(); err != nil {
				t.Fatal(err)
			}
			active := db.Stats().Memtables.ActiveBytes
			if active <= 0 {
				t.Fatal("missing active capacity")
			}
			a := db.acquire()
			releaseA := sync.OnceFunc(func() { db.release(a) })
			defer releaseA()
			if _, err = db.Expire(1); err != nil {
				t.Fatal(err)
			}
			b := db.acquire()
			releaseB := sync.OnceFunc(func() { db.release(b) })
			defer releaseB()
			if a == b || a.active != b.active {
				t.Fatal("expected two views sharing one generation")
			}
			var pending MemtableStats
			db.CommitHook = func(step CommitStep) error {
				if step == StepSealed {
					pending = db.Stats().Memtables
				}
				return nil
			}
			if err = db.Flush(); err != nil {
				t.Fatal(err)
			}
			if pending.ActiveBytes != 0 || pending.Sealed != 1 || pending.SealedBytes != active || pending.Retained != 0 {
				t.Fatalf("pending %+v", pending)
			}
			for i := 0; i < 2; i++ {
				s := db.Stats().Memtables
				if s.Retained != 1 || s.RetainedBytes != active || s.Sealed != 0 || s.SealedBytes != 0 || s.PeakNonActiveBytes != active {
					t.Fatalf("retained %+v", s)
				}
				releaseA()
			}
			releaseB()
			if s := db.Stats().Memtables; s.RetainedBytes != 0 || s.Retained != 0 || s.PeakRetainedBytes != active || s.PeakSealedBytes != active {
				t.Fatalf("released %+v", s)
			}
		})
	}
}
