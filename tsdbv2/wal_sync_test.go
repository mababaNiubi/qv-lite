package tsdbv2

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
					close(entered)
					<-resume
					return db.cat.sync()
				})
			}()
			<-entered
			want := []Sample{{1, 1}, {2, 2}}
			read := make(chan error, 1)
			go func() {
				if err := db.Write("gauge", 2, 2); err != nil {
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
		})
	}
}
