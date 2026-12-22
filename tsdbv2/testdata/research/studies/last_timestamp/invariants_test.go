package tsdbv2

import (
	"math/rand"
	"slices"
	"testing"
	"time"
)

// Cross from WAL replay into normal admission in the very same buffer.
// C's last arrival is below its maximum timestamp. D starts at the epoch.
func TestArrivalReplayHandoff(t *testing.T) {
	root := t.TempDir()
	opts := Options{FlushInterval: -1, Sync: Synced, PartitionInterval: 31 * 24 * time.Hour}
	open := func() *DB {
		db, err := Open(root, opts)
		if err != nil {
			t.Fatal(err)
		}
		return db
	}
	db := open()
	defer func() {
		if db != nil {
			if err := db.Close(); err != nil {
				t.Error(err)
			}
		}
	}()
	write := func(points ...Point) {
		if err := db.WriteBatch(points); err != nil {
			t.Fatal(err)
		}
		if err := db.Sync(); err != nil {
			t.Fatal(err)
		}
	}
	write(Point{"A", 0, 1}, Point{"A", 10, 2}, Point{"B", 2, 3}, Point{"B", 7, 4},
		Point{"C", 10, 5}, Point{"C", 4, 6}, Point{"D", 0, 7})
	if db.Stats().Commits != 0 {
		t.Fatal("expected all rows to be recovered from the WAL")
	}
	db.abandon()
	db = nil
	db = open()
	write(Point{"A", 5, 8}, Point{"B", 7, 9}, Point{"C", 6, 10}, Point{"D", 0, 11})
	want := map[string][]Sample{
		"A": {{0, 1}, {5, 8}, {10, 2}}, "B": {{2, 3}, {7, 9}},
		"C": {{4, 6}, {6, 10}, {10, 5}}, "D": {{0, 11}},
	}
	check := func() {
		t.Helper()
		for tag, expected := range want {
			got, err := db.Query(tag, 0, 100)
			if err != nil || !slices.Equal(got, expected) {
				t.Fatalf("%s: got %v, want %v, err %v", tag, got, expected, err)
			}
			latest, ok, err := db.QueryLatest(tag)
			if err != nil || !ok || latest != expected[len(expected)-1] {
				t.Fatalf("%s: latest %v, %t, %v", tag, latest, ok, err)
			}
		}
	}
	check()
	for tag := range want {
		rows, runs, unordered, dup, ok := db.active.lookup(db.cat.resolve(tag).id, true)
		if !ok {
			t.Fatal("missing active series", tag)
		}
		checkBuffer(t, rows, runs, unordered, dup, rand.New(rand.NewSource(91)), 8)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	write(Point{"C", 6, 12}, Point{"C", 3, 13}, Point{"A", 11, 14})
	want["C"] = []Sample{{3, 13}, {4, 6}, {6, 12}, {10, 5}}
	want["A"] = append(want["A"], Sample{11, 14})
	check()
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = nil
	db = open()
	check()
}
