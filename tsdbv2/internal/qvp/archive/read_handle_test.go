package archive

import (
	"fmt"
	"io"
	"os"
	"testing"
	"time"
)

func TestArchiveReadReusesOnlyIdleWriter(t *testing.T) {
	t.Run("first_read_before_append", func(t *testing.T) { testArchiveReadHandle(t, true) })
	t.Run("first_read_during_append", func(t *testing.T) { testArchiveReadHandle(t, false) })
}

func testArchiveReadHandle(t *testing.T, readFirst bool) {
	store := New(t.TempDir(), 1, 0)
	t.Cleanup(func() { _ = store.Close() })
	image := store.NewImage()
	defer image.Close()
	const value = "committed prefix"
	if _, err := image.Write([]byte(value)); err != nil {
		t.Fatal(err)
	}
	span, err := store.Append(Ref{ID: 1, Partition: 0}, image, false, true)
	if err != nil {
		t.Fatal(err)
	}
	f := span.file
	firstHandle := f.writer.f
	read := func() error {
		buf, err := io.ReadAll(span.Reader())
		if err == nil && string(buf) != value {
			return fmt.Errorf("unexpected committed bytes %q", buf)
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
