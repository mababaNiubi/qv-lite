package engine

import (
	"slices"
	"testing"
	"time"
)

func TestWALSyncRacesCheckpointRetirement(t *testing.T) {
	dir := t.TempDir()
	opts := Options{Sync: Synced, SyncInterval: time.Hour, FlushInterval: -1}
	db, err := openTestTable(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	db.shared.owner.journal.wal.SetSegmentBytes(1)
	for ts := int64(1); ts <= 2; ts++ {
		if err := db.Write("gauge", ts, float64(ts)); err != nil {
			t.Fatal(err)
		}
		if err := db.waitIngest(); err != nil {
			t.Fatal(err)
		}
	}
	synced := make(chan error, 1)
	go func() { synced <- db.Sync() }()
	err = db.Flush()
	syncErr := <-synced
	if syncErr != nil || err != nil {
		t.Fatalf("overlapping group sync and checkpoint: %v, %v", syncErr, err)
	}
	db.abandon()
	reopened, err := openTestTable(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	got, err := reopened.Query("gauge", 1, 2)
	if err != nil || !slices.Equal(got, []Sample{{1, 1}, {2, 2}}) {
		t.Fatalf("reopened checkpoint: %v, %v", got, err)
	}
}
