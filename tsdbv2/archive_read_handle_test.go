package tsdbv2

import (
	"os"
	"testing"
	"time"
)

func TestArchiveReadReusesOnlyIdleWriter(t *testing.T) {
	t.Run("first_read_before_append", func(t *testing.T) { testArchiveReadHandle(t, true) })
	t.Run("first_read_during_append", func(t *testing.T) { testArchiveReadHandle(t, false) })
}

func testArchiveReadHandle(t *testing.T, readFirst bool) {
	db, err := Open(t.TempDir(), Options{FlushInterval: -1, FrameCacheBytes: -1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := db.Write("sensor", 1, 17); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	part := db.snap.Load().parts[0]
	span, ok := db.parts.archives.lookup(partRef{id: part.id, pid: part.pid})
	if !ok {
		t.Fatal("missing flushed extent")
	}
	f := span.file
	firstHandle := f.writer.f
	read := func() error {
		rows, err := db.Query("sensor", 1, 1)
		if err == nil && (len(rows) != 1 || rows[0] != (Sample{1, 17})) {
			t.Errorf("unexpected committed rows %v", rows)
		}
		return err
	}
	if readFirst {
		if err := read(); err != nil {
			t.Fatal(err)
		}
		if firstHandle == nil || f.reader.f != firstHandle || f.writer.f != nil {
			t.Error("the first reader did not retain the idle handle for the next append")
		}
	}

	// Pin the writer the same way an append and its fsync do. A reader
	// must still be able to read the committed prefix through its own handle.
	entered, resume, writerDone := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	go func() {
		writerDone <- f.writer.use(f.path, os.O_RDWR, nil, func(*os.File) error {
			close(entered)
			<-resume
			return nil
		})
	}()
	select {
	case <-entered:
	case err := <-writerDone:
		t.Fatalf("writer did not reach the append: %v", err)
	}
	readerDone := make(chan error, 1)
	go func() { readerDone <- read() }()
	select {
	case err := <-readerDone:
		close(resume)
		if err != nil {
			t.Error(err)
		}
	case <-time.After(3 * time.Second):
		close(resume)
		<-readerDone
		t.Error("query waited for the busy writer")
	}
	if err := <-writerDone; err != nil {
		t.Fatal(err)
	}
	if f.reader.f == nil || f.reader.f == f.writer.f || (f.reader.f == firstHandle) != readFirst {
		t.Fatal("append displaced the handle used by the readers")
	}
}
