package engine

import (
	"errors"
	"testing"
	"time"
)

// TestQueryLatestFollowsCommits checks the latest row of a series through
// the places it can live: the memtable, newer than what is committed,
// behind a late row, committed, after a reopen, and after expiry. The
// write path keeps no last value; QueryLatest works it out and caches
// only the committed part.
func TestQueryLatestFollowsCommits(t *testing.T) {
	const a, b = "plant/sensor/00000000", "plant/sensor/00000001"
	s := testBase + 10*int64(time.Second)
	dir := t.TempDir()
	opts := Options{FlushInterval: -1, FloatPrecision: 2}
	db, err := openTestTable(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	write := func(tag string, at int64, v float64) {
		t.Helper()
		if err := db.Write(tag, at, v); err != nil {
			t.Fatal(err)
		}
	}
	latest := func(tag string, want Sample) {
		t.Helper()
		got, ok, err := db.QueryLatest(tag)
		if err != nil || !ok || got != want {
			t.Fatalf("%s: latest %v %v %v, want %v", tag, got, ok, err, want)
		}
	}
	write(a, s, 1)
	write(b, s-5*int64(time.Second), 4)
	latest(a, Sample{s, 1})
	latest(b, Sample{s - 5*int64(time.Second), 4})

	// Newer rows in the memtable are ahead of what is committed; a late
	// row is behind and does not become the latest one.
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	latest(a, Sample{s, 1}) // fills the committed cache
	write(a, s+10*int64(time.Second), 2)
	write(b, s+20*int64(time.Second), 3)
	latest(a, Sample{s + 10*int64(time.Second), 2})
	latest(b, Sample{s + 20*int64(time.Second), 3})
	write(a, s-5*int64(time.Second), 9)
	latest(a, Sample{s + 10*int64(time.Second), 2})
	// The same timestamp twice: the last arrival wins.
	write(b, s+20*int64(time.Second), 5)
	latest(b, Sample{s + 20*int64(time.Second), 5})

	// A commit invalidates the cache; the next query sees the new parts.
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	latest(a, Sample{s + 10*int64(time.Second), 2})
	latest(b, Sample{s + 20*int64(time.Second), 5})

	// After a reopen the rows are only in the parts.
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = openTestTable(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	latest(a, Sample{s + 10*int64(time.Second), 2})
	latest(b, Sample{s + 20*int64(time.Second), 5})
	// Rows arrive later than the parts they land in: still ordered.
	write(a, s+30*int64(time.Second), 6)
	latest(a, Sample{s + 30*int64(time.Second), 6})

	// Expiry changes the committed rows too: the cached value must go.
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	latest(a, Sample{s + 30*int64(time.Second), 6})
	// Expire reports the parts it dropped: one per commit, three here.
	if n, err := db.Expire(s + 2*int64(time.Hour)); err != nil || n != 3 {
		t.Fatalf("expire: %d parts, %v; want 3", n, err)
	}
	if _, ok, err := db.QueryLatest(a); err != nil || ok {
		t.Errorf("latest of an expired series: ok %v, err %v; want none", ok, err)
	}
	if _, _, err := db.QueryLatest("plant/sensor/nope"); !errors.Is(err, ErrTagNotFound) {
		t.Errorf("unknown tag: %v, want ErrTagNotFound", err)
	}
}
