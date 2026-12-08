package engine

import (
	"errors"
	"fmt"
	"os"
	"slices"
	"testing"
	"time"
)

func TestWALSyncAllowsLaterBatchesToPublish(t *testing.T) {
	for _, rotate := range []bool{false, true} {
		t.Run(fmt.Sprintf("rotate=%t", rotate), func(t *testing.T) {
			dir := t.TempDir()
			opts := Options{FlushInterval: -1}
			db, err := Open(dir, opts)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = db.Close() })
			if err := db.Write("gauge", 1, 1); err != nil {
				t.Fatal(err)
			}
			if err := db.waitIngest(); err != nil {
				t.Fatal(err)
			}
			w := db.wal
			w.mu.Lock()
			firstFile := w.f
			if rotate {
				w.maxSize = 1
			}
			w.mu.Unlock()

			entered, resume := make(chan struct{}), make(chan struct{})
			synced := make(chan error, 1)
			go func() {
				synced <- w.syncAfter(func() error {
					err := db.cat.sync()
					close(entered)
					<-resume
					return err
				})
			}()
			select {
			case <-entered:
			case err := <-synced:
				t.Fatalf("group sync did not reach the metadata barrier: %v", err)
			}
			want := []Sample{{1, 1}, {2, 2}}
			read := make(chan error, 1)
			go func() {
				if err := db.WriteBatch([]Point{{"gauge", 2, 2}, {"new", 2, 3}}); err != nil {
					read <- err
					return
				}
				rows, err := db.Query("gauge", 1, 2)
				if err == nil && !slices.Equal(rows, want) {
					err = fmt.Errorf("query returned %v, want %v", rows, want)
				}
				read <- err
			}()
			select {
			case err = <-read:
				close(resume)
			case <-time.After(2 * time.Second):
				t.Error("a later write and query waited for the previous sync group")
				close(resume)
				err = <-read
			}
			if syncErr := <-synced; syncErr != nil || err != nil {
				t.Fatalf("sync: %v, write and query: %v", syncErr, err)
			}
			if w.syncedThrough != 1 || !w.dirty.Load() {
				t.Fatalf("first sync covered %d, dirty=%t; frame 2 needs another sync", w.syncedThrough, w.dirty.Load())
			}
			if !db.cat.dirty {
				t.Error("group 1 cleared the name first written for frame 2")
			}
			if rotate {
				if err := firstFile.Sync(); !errors.Is(err, os.ErrClosed) {
					t.Fatalf("retired writer after sync: %v", err)
				}
			}
			if err := db.Sync(); err != nil || w.syncedThrough != 2 || w.dirty.Load() {
				t.Fatalf("second sync: watermark %d, dirty=%t, error %v", w.syncedThrough, w.dirty.Load(), err)
			}
			db.abandon()
			reopened, err := Open(dir, opts)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = reopened.Close() })
			got, err := reopened.Query("gauge", 1, 2)
			if err != nil || !slices.Equal(got, want) {
				t.Fatalf("after WAL replay: %v, %v", got, err)
			}
			if got, ok, err := reopened.QueryLatest("new"); err != nil || !ok || got != (Sample{2, 3}) {
				t.Fatalf("replayed frame with new series: %v, %t, %v", got, ok, err)
			}
		})
	}
}

func TestWALSyncRacesCheckpointRetirement(t *testing.T) {
	dir := t.TempDir()
	opts := Options{Sync: Synced, SyncInterval: time.Hour, FlushInterval: -1}
	db, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	db.wal.mu.Lock()
	db.wal.maxSize = walHeaderSize + 1
	db.wal.mu.Unlock()
	for ts := int64(1); ts <= 2; ts++ {
		if err := db.Write("gauge", ts, float64(ts)); err != nil {
			t.Fatal(err)
		}
		if err := db.waitIngest(); err != nil {
			t.Fatal(err)
		}
	}
	if len(db.wal.segments) != 2 {
		t.Fatalf("wanted a closed segment and an active segment, got %v", db.wal.segments)
	}
	entered, resume := make(chan struct{}), make(chan struct{})
	synced := make(chan error, 1)
	go func() {
		synced <- db.wal.syncAfter(func() error {
			close(entered)
			<-resume
			return db.cat.sync()
		})
	}()
	select {
	case <-entered:
	case err := <-synced:
		t.Fatalf("group sync did not reach the metadata barrier: %v", err)
	}
	published := make(chan struct{})
	db.CommitHook = func(step CommitStep) error {
		if step == StepSnapshotSwapped {
			close(published)
		}
		return nil
	}
	flushed := make(chan error, 1)
	go func() { flushed <- db.Flush() }()
	// The manifest covers both frames. Give the checkpoint a chance to
	// retire the closed segment before the sync opens it.
	select {
	case <-published:
		time.AfterFunc(100*time.Millisecond, func() { close(resume) })
		err = <-flushed
	case err = <-flushed:
		close(resume)
	}
	syncErr := <-synced
	if syncErr != nil || err != nil {
		t.Fatalf("overlapping group sync and checkpoint: %v, %v", syncErr, err)
	}
	db.abandon()
	reopened, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	got, err := reopened.Query("gauge", 1, 2)
	if err != nil || !slices.Equal(got, []Sample{{1, 1}, {2, 2}}) {
		t.Fatalf("reopened checkpoint: %v, %v", got, err)
	}
}
