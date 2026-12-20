package engine

import (
	"errors"
	"testing"
	"time"
)

// TestRetentionRejectsOldWrites checks the two refusals on the write path:
// with a retention set, rows older than the limit are refused, and negative
// timestamps are always refused.
func TestRetentionRejectsOldWrites(t *testing.T) {
	const tag = "plant/sensor/00000000"
	db, err := openTestTable(t.TempDir(), Options{FlushInterval: -1, FloatPrecision: 2, Retention: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	// Advance from open: its initial cutoff is already stored in the manifest.
	now := time.Now().Add(time.Hour).UnixNano()
	db.now = func() int64 { return now }
	if err := db.Write(tag, now-2*int64(time.Hour), 1); !errors.Is(err, ErrExpired) {
		t.Errorf("a row 2 h old with a 1 h retention: %v, want ErrExpired", err)
	}
	if err := db.Write(tag, now-int64(time.Hour), 2); err != nil {
		t.Errorf("a row exactly at the limit: %v", err)
	}
	if err := db.Write(tag, now, 3); err != nil {
		t.Fatal(err)
	}
	// The retention check comes first, so with a retention set a negative
	// timestamp is refused as expired rather than by its own error.
	if err := db.Write(tag, -1, 4); err == nil {
		t.Error("a negative timestamp was accepted")
	}
	if got, err := db.Query(tag, 0, 1<<62); err != nil || len(got) != 2 {
		t.Errorf("%d rows, %v; want the 2 accepted ones", len(got), err)
	}

	plain, err := openTestTable(t.TempDir(), Options{FlushInterval: -1, FloatPrecision: 2})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = plain.Close() })
	if err := plain.Write(tag, -1, 4); !errors.Is(err, ErrNegativeTime) {
		t.Errorf("a negative timestamp without a retention: %v, want ErrNegativeTime", err)
	}
}
