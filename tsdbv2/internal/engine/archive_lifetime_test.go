package engine

import (
	"bytes"
	"errors"
	"os"
	"sync"
	"testing"
	"time"
)

func TestArchiveFence(t *testing.T) {
	dir := t.TempDir()
	opts := Options{FlushInterval: -1, MaxParts: 32, Sync: Synced}
	open := func() *Table {
		db, err := openTestTable(dir, opts)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		return db
	}
	db := open()
	flush := func(i int) {
		t.Helper()
		if err := db.Write("s", int64(i), float64(i)); err != nil {
			t.Fatal(err)
		}
		if err := db.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	for i := 1; i <= 7; i++ {
		flush(i)
	}
	waitAsyncMerges(t, db, 5*time.Second)
	old := db.acquire()
	release := sync.OnceFunc(func() { db.release(old) })
	defer release()
	p := old.parts[0]
	block := &pausedMergeReader{ReaderAt: p.f, entered: make(chan struct{}), resume: make(chan struct{})}
	p.f = block
	resume := sync.OnceFunc(func() { close(block.resume) })
	defer resume()
	flush(8)
	select {
	case <-block.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("merge timeout")
	}
	flush(9)
	if db.view.current.Load().parts[0].path == p.path {
		t.Error("append crossed merge fence")
	}
	resume()
	waitAsyncMerges(t, db, 5*time.Second)
	rows, err := p.read(db.series.resolve("s").ID, 1, 9, nil, new(readBuf))
	if err != nil || len(rows) != 1 || rows[0] != (Sample{7, 7}) {
		t.Fatalf("pinned %v %v", rows, err)
	}
	release()
	if _, err := os.Stat(p.path); !os.IsNotExist(err) {
		t.Error("dead prefix retained")
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = open()
	flush(10)
	waitAsyncMerges(t, db, 5*time.Second)
	parts := db.view.current.Load().parts
	if parts[0].path == parts[2].path {
		t.Error("reopened merged archive accepted L0")
	}
	got, err := db.Query("s", 0, 10)
	if err != nil || len(got) != 10 {
		t.Fatalf("rows %v %v", got, err)
	}
}

// Reproduce a historical mixed generation with a committed dead prefix.
// All points have the same timestamp, so dropping older copies is lossless.
func sparseFixture(t *testing.T, dead int) (string, *Table, *part) {
	t.Helper()
	dir := t.TempDir()
	db, err := openTestTable(dir, Options{FlushInterval: -1, MaxParts: 32, Sync: Synced})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.abandon)
	for i := 1; i <= 5; i++ {
		if err := db.Write("s", 1, float64(i)); err != nil {
			t.Fatal(err)
		}
		if err := db.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	waitAsyncMerges(t, db, 5*time.Second)
	parts := db.view.current.Load().parts
	db.parts.archives.Seal(0, parts[0].path)
	rec := &manRecord{watermark: db.man.currentWatermark()}
	for _, p := range parts[5-dead:] {
		rec.removes = append(rec.removes, partRef{ID: p.id, Partition: p.pid})
		p.refs.Add(1)
	}
	db.mergeMu.Lock()
	err = db.publishCheckpointLocked(rec, 0, func(s *snapshot) {
		for _, p := range s.parts[5-dead:] {
			p.unlinked.Store(true)
		}
		s.parts = s.parts[: 5-dead : 5-dead]
	})
	db.mergeMu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range parts[5-dead:] {
		db.parts.archives.Obsolete(partRef{ID: p.id, Partition: p.pid})
		p.release()
	}
	return dir, db, parts[0]
}

func TestArchiveSparseReclaim(t *testing.T) {
	dir, db, p := sparseFixture(t, 3)
	snap := db.acquire()
	release := sync.OnceFunc(func() { db.release(snap) })
	defer release()
	st, err := os.Stat(p.path)
	if err != nil {
		t.Fatal(err)
	}
	if more, err := db.reclaimArchive(0); err != nil || !more {
		t.Fatal(more, err)
	}
	stats := db.Stats()
	if stats.ArchiveReclaims != 1 || stats.ArchiveCopyBytes <= 0 || stats.ArchiveCopyBytes*2 > st.Size() {
		t.Fatal(stats)
	}
	got, err := p.read(db.series.resolve("s").ID, 1, 1, nil, new(readBuf))
	if err != nil || len(got) != 1 || got[0].V != 5 {
		t.Fatal(got, err)
	}
	release()
	if _, err := os.Stat(p.path); !os.IsNotExist(err) {
		t.Fatal("pinned generation not reclaimed", err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	verifySparse(t, dir)
}

func verifySparse(t *testing.T, dir string) {
	t.Helper()
	db, err := openTestTable(dir, Options{FlushInterval: -1, MaxParts: 32})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	waitAsyncMerges(t, db, 5*time.Second)
	got, err := db.Query("s", 1, 1)
	if err != nil || len(got) != 1 || got[0].V != 5 {
		t.Fatal(got, err)
	}
	if db.PartCount() != 2 || len(archiveFiles(t, dir)) != 2 {
		t.Fatal(db.PartCount(), archiveFiles(t, dir))
	}
	for _, p := range db.view.current.Load().parts {
		st, err := os.Stat(p.path)
		if err != nil || st.Size() != p.size+archiveHeaderSize {
			t.Fatal("residual extent", err)
		}
	}
}

func TestArchiveSparseManifestFailure(t *testing.T) {
	for _, complete := range []bool{false, true} {
		dir, db, _ := sparseFixture(t, 3)
		injected := errors.New("ambiguous sync")
		db.man.mu.Lock()
		db.man.f = &mergeFaultFile{manifestFile: db.man.f, complete: complete, failure: injected}
		db.man.mu.Unlock()
		if _, err := db.reclaimArchive(0); !errors.Is(err, injected) {
			t.Fatal(err)
		}
		db.abandon()
		verifySparse(t, dir)
		verifySparse(t, dir)
	}
}

func TestArchiveSparseBudget(t *testing.T) {
	_, db, _ := sparseFixture(t, 1)
	if more, err := db.reclaimArchive(0); more || err != nil || db.Stats().ArchiveCopyBytes != 0 {
		t.Fatal(more, err)
	}
}

func TestArchiveSparseExpire(t *testing.T) {
	dir, db, p := sparseFixture(t, 3)
	block := &pausedMergeReader{ReaderAt: p.f, entered: make(chan struct{}), resume: make(chan struct{})}
	p.f = block
	resume := sync.OnceFunc(func() { close(block.resume) })
	defer resume()
	done := make(chan error, 1)
	go func() { _, err := db.reclaimArchive(0); done <- err }()
	select {
	case <-block.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("copy timeout")
	}
	if n, err := db.Expire(int64(db.opts.PartitionInterval)); err != nil || n != 2 {
		t.Fatal(n, err)
	}
	resume()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if db.PartCount() != 0 || len(archiveFiles(t, dir)) != 0 {
		t.Fatal("stale relocation published")
	}
}

func TestArchiveSparseCopyFailure(t *testing.T) {
	dir, db, _ := sparseFixture(t, 3)
	// Fail on the second span after a complete replacement was synced.
	p := db.view.current.Load().parts[1]
	original := p.f
	p.f = bytes.NewReader(nil)
	more, err := db.reclaimArchive(0)
	p.f = original
	st := db.Stats()
	if !more || err != nil || st.ArchiveCopyErrors != 1 || st.ArchiveCopyBytes == 0 || st.ArchiveReclaims != 0 || len(archiveFiles(t, dir)) != 1 {
		t.Fatal(more, err, st)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	verifySparse(t, dir)
}

func TestArchiveSparseConcurrentOverwrite(t *testing.T) {
	dir, db, p := sparseFixture(t, 3)
	block := &pausedMergeReader{ReaderAt: p.f, entered: make(chan struct{}), resume: make(chan struct{})}
	p.f = block
	resume := sync.OnceFunc(func() { close(block.resume) })
	defer resume()
	done := make(chan error, 1)
	go func() { _, err := db.reclaimArchive(0); done <- err }()
	select {
	case <-block.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("copy timeout")
	}
	if err := db.Write("s", 1, 19); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	waitAsyncMerges(t, db, 5*time.Second)
	check := func(db *Table) {
		got, err := db.Query("s", 1, 1)
		if err != nil || len(got) != 1 || got[0].V != 19 {
			t.Fatal(got, err)
		}
	}
	resume()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	check(db)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	r, err := openTestTable(dir, Options{FlushInterval: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	check(r)
}
