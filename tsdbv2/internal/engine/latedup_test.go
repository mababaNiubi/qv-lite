package engine

import (
	"testing"
	"time"
)

// TestLateDuplicateTimestamp is about a row that repeats the timestamp of
// an earlier row without following it: the rows arrive 4, 0, 2, 6, 2, so
// the second 2 comes after a 6 and does not repeat its neighbour. The
// latest write still wins for a timestamp, so a query must return one row
// for timestamp 2, the second one. The duplicate is noticed through the
// sort of the out-of-order series: once rows are in order, equal
// timestamps are next to each other.
func TestLateDuplicateTimestamp(t *testing.T) {
	dir := t.TempDir()
	db, err := openTestTable(dir, Options{FloatPrecision: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ts := testBase + int64(time.Hour)
	write := func(offset int64, v float64) {
		if err := db.WriteBatch([]Point{{Tag: "a", Timestamp: ts + offset, Value: v}}); err != nil {
			t.Fatal(err)
		}
	}
	write(4, 1)
	write(0, 2)
	write(2, 3)
	write(6, 4)
	// In the memtable.
	check := func(where string) {
		t.Helper()
		got, err := db.Query("a", ts, ts+10)
		if err != nil {
			t.Fatal(err)
		}
		want := []Sample{{ts, 2}, {ts + 2, 3}, {ts + 4, 1}, {ts + 6, 4}}
		if len(got) != len(want) {
			t.Fatalf("%s: %d rows, want %d: %+v", where, len(got), len(want), got)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("%s: row %d is %+v, want %+v", where, i, got[i], want[i])
			}
		}
	}
	check("in the memtable")

	// The second row for timestamp 2, after a row for 6.
	write(2, 5)
	got, err := db.Query("a", ts, ts+10)
	if err != nil {
		t.Fatal(err)
	}
	want := []Sample{{ts, 2}, {ts + 2, 5}, {ts + 4, 1}, {ts + 6, 4}}
	if len(got) != len(want) {
		t.Fatalf("%d rows after the late duplicate, want %d: %+v", len(got), len(want), got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("row %d is %+v, want %+v", i, got[i], want[i])
		}
	}

	// The same rows, read back from a part.
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	got, err = db.Query("a", ts, ts+10)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != len(want) {
		t.Fatalf("%d rows from the part, want %d: %+v", len(got), len(want), got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("from the part, row %d is %+v, want %+v", i, got[i], want[i])
		}
	}

	// And the latest value of the series is the second row for 6, not the
	// late row for 2.
	latest, ok, err := db.QueryLatest("a")
	if err != nil || !ok {
		t.Fatalf("QueryLatest: %v, %v", latest, err)
	}
	if latest.Tms != ts+6 || latest.V != 4 {
		t.Fatalf("latest is %+v, want {%d 4}", latest, ts+6)
	}
}
