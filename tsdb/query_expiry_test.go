package tsdb

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/mababaNiubi/variant"
)

// With expiration enabled, every entry point must agree on the visibility
// window. QueryLatest used to return expired points forever because it read the
// WAL last-point index without applying the window.
func TestQueryLatestRespectsExpirationWindow(t *testing.T) {
	t.Cleanup(func() { RegisterClock(nil) })
	fixed := time.Date(2040, 1, 2, 3, 4, 5, 0, time.UTC)
	RegisterClock(fixedClock{fixed})

	db, err := Open(Config{Path: t.TempDir(), ExpirationMinuteTime: 1}, context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()

	base := fixed.UnixNano()
	writes := map[string]int64{
		"expired":      base - int64(2*time.Minute),
		"fresh":        base,
		"future":       base + int64(2*time.Minute),
		"insidefuture": base + int64(30*time.Second),
	}
	for tag, ts := range writes {
		if ok, werr := db.Write("", tag, ts, variant.NewInt64(1)); werr != nil || !ok {
			t.Fatalf("write %s: ok=%v err=%v", tag, ok, werr)
		}
	}

	for tag, want := range map[string]bool{
		"expired":      false,
		"fresh":        true,
		"future":       false,
		"insidefuture": true,
	} {
		point, qerr := db.QueryLatest("", tag)
		if want {
			if qerr != nil || point == nil || point.Tms != writes[tag] {
				t.Fatalf("QueryLatest(%s) = %v, %v; want the written point", tag, point, qerr)
			}
			continue
		}
		if !errors.Is(qerr, ErrorNoDataForTag) {
			t.Fatalf("QueryLatest(%s) = %v, %v; want %v", tag, point, qerr, ErrorNoDataForTag)
		}
	}

	// Range queries use the same window: the out-of-window tags stay empty.
	for _, tag := range []string{"expired", "future"} {
		pts, qerr := db.QueryAll("", tag, base-int64(time.Hour), base+int64(time.Hour), nil)
		if qerr == nil && len(pts) != 0 {
			t.Fatalf("QueryAll(%s) returned %d points outside the expiration window", tag, len(pts))
		}
	}
	if pts, qerr := db.QueryAll("", "fresh", base-int64(time.Hour), base+int64(time.Hour), nil); qerr != nil || len(pts) != 1 {
		t.Fatalf("QueryAll(fresh) = %d points, %v; want 1", len(pts), qerr)
	}
}

// endTime == 0 is a valid bound (epoch), not "no limit". The disk decoder used
// to skip filtering entirely in that case and leak every positive timestamp.
func TestQueryWithEndTimeZeroFiltersPoints(t *testing.T) {
	db, err := Open(Config{
		Path:      t.TempDir(),
		WalConfig: WalConfig{MaxFileSize: 256, MaxBufferBatchSize: 128},
	}, context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()

	all := []int64{-500, -300, 300, 500}
	for _, ts := range all {
		if ok, werr := db.Write("", "t", ts, variant.NewInt64(ts)); werr != nil || !ok {
			t.Fatalf("write %d: ok=%v err=%v", ts, ok, werr)
		}
	}
	check := func(label string) {
		t.Helper()
		pts, qerr := db.QueryAll("", "t", -600, 0, nil)
		if qerr != nil {
			t.Fatalf("%s: QueryAll: %v", label, qerr)
		}
		if len(pts) != 2 || pts[0].Tms != -500 || pts[1].Tms != -300 {
			t.Fatalf("%s: QueryAll(-600, 0) = %v, want only the two negative points", label, pts)
		}
		full, qerr := db.QueryAll("", "t", -600, 600, nil)
		if qerr != nil {
			t.Fatalf("%s: full QueryAll: %v", label, qerr)
		}
		if len(full) != len(all) {
			t.Fatalf("%s: full range returned %d points, want %d", label, len(full), len(all))
		}
	}
	check("wal")
	// Force a segment flush so the same range is served from disk.
	churn(t, db, "k", 1_000_000, 40)
	check("disk")
}
