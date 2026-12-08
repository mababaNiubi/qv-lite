package engine

import (
	"errors"
	"os"
	"testing"
	"time"
)

func TestSeriesSyncFailureKeepsCheckpoint(t *testing.T) {
	for _, operation := range []string{"flush", "sync"} {
		t.Run(operation, func(t *testing.T) {
			dir := t.TempDir()
			opts := Options{Sync: Synced, SyncInterval: time.Hour, FlushInterval: -1}
			db, err := Open(dir, opts)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = db.Close() })
			if err := db.Write("new-series", 10, 3.75); err != nil {
				t.Fatal(err)
			}
			if _, _, err := db.QueryLatest("new-series"); err != nil {
				t.Fatal(err)
			}
			// The new name and the WAL frame have reached the OS. Fail just
			// the catalog sync, retaining the real file for recovery.
			broken, err := os.CreateTemp(t.TempDir(), "sync")
			if err != nil {
				t.Fatal(err)
			}
			if err := broken.Close(); err != nil {
				t.Fatal(err)
			}
			swap := func(f *os.File) *os.File {
				db.cat.mu.Lock()
				defer db.cat.mu.Unlock()
				previous := db.cat.f
				db.cat.f = f
				return previous
			}
			real := swap(broken)
			if operation == "flush" {
				err = db.Flush()
			} else {
				err = db.Sync()
			}
			swap(real)
			if !errors.Is(err, os.ErrClosed) {
				t.Errorf("%s returned %v on catalog sync failure", operation, err)
			}
			if seq := db.man.currentWatermark(); seq != 0 || db.PartCount() != 0 {
				t.Errorf("failed sync published %d parts at watermark %d", db.PartCount(), seq)
			}
			if err := db.Write("later", 11, 42); !errors.Is(err, os.ErrClosed) {
				t.Errorf("write after %s failed: %v", operation, err)
			}
			if _, err := db.Expire(11); !errors.Is(err, os.ErrClosed) {
				t.Errorf("expiry after %s failed: %v", operation, err)
			}
			if err := db.Close(); !errors.Is(err, os.ErrClosed) {
				t.Errorf("close lost the original error: %v", err)
			}
			reopened, err := Open(dir, opts)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = reopened.Close() })
			last, ok, err := reopened.QueryLatest("new-series")
			if err != nil || !ok || last != (Sample{10, 3.75}) {
				t.Fatalf("recovered stored row: %v, %t, %v", last, ok, err)
			}
			if _, _, err := reopened.QueryLatest("later"); !errors.Is(err, ErrTagNotFound) {
				t.Fatalf("rejected series reappeared: %v", err)
			}
		})
	}
}
