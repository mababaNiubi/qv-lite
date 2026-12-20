package engine

import (
	"fmt"
	"slices"
	"testing"
)

func tagN(i int) string { return fmt.Sprintf("plant/sensor/%02d", i) }

// TestLateAndDuplicateTimestamps pins down the read semantics: rows come
// back in timestamp order however they arrived, and when several writes
// carry one timestamp the newest one wins, whether the older writes are in
// the same memtable, in a committed part, or both.
func TestLateAndDuplicateTimestamps(t *testing.T) {
	const a, b, c = 1.0, 2.0, 3.0
	t1, t2, t3, t4 := testBase+1, testBase+2, testBase+3, testBase+4
	opts := Options{FlushInterval: -1, FloatPrecision: 2}
	dir := t.TempDir()
	db, err := openTestTable(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	q := func(i int, stage string) []Sample {
		t.Helper()
		got, err := db.Query(tagN(i), 0, 1<<62)
		if err != nil {
			t.Fatalf("%s: %v", stage, err)
		}
		return got
	}

	// 1. One batch, out of order, with a timestamp written twice.
	if err := db.WriteBatch([]Point{
		{Tag: tagN(0), Timestamp: t3, Value: a}, {Tag: tagN(0), Timestamp: t1, Value: a},
		{Tag: tagN(0), Timestamp: t2, Value: a}, {Tag: tagN(0), Timestamp: t2, Value: b},
	}); err != nil {
		t.Fatal(err)
	}
	// Visible at once, without a flush.
	if got := q(0, "read your writes"); !slices.Equal(got, []Sample{{t1, a}, {t2, b}, {t3, a}}) {
		t.Fatalf("read your writes: got %v", got)
	}

	// 2. A committed part, then a memtable that rewrites and extends it.
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := db.WriteBatch([]Point{{Tag: tagN(0), Timestamp: t4, Value: a}, {Tag: tagN(0), Timestamp: t1, Value: c}}); err != nil {
		t.Fatal(err)
	}
	if got := q(0, "memtable over part"); !slices.Equal(got, []Sample{{t1, c}, {t2, b}, {t3, a}, {t4, a}}) {
		t.Fatalf("memtable over part: got %v", got)
	}

	// 3. Both committed: two parts, the older one rewritten by the newer.
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	if got := q(0, "two parts"); !slices.Equal(got, []Sample{{t1, c}, {t2, b}, {t3, a}, {t4, a}}) {
		t.Fatalf("two parts: got %v", got)
	}

	// 4. A late row older than everything committed.
	if err := db.Write("plant/sensor/01", t4, a); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := db.WriteBatch([]Point{{Tag: "plant/sensor/01", Timestamp: t2, Value: b}, {Tag: "plant/sensor/01", Timestamp: t1, Value: a}}); err != nil {
		t.Fatal(err)
	}
	if got := q(1, "late older than the part"); !slices.Equal(got, []Sample{{t1, a}, {t2, b}, {t4, a}}) {
		t.Fatalf("late older than the part: got %v", got)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	if got := q(1, "late older than the part, committed"); !slices.Equal(got, []Sample{{t1, a}, {t2, b}, {t4, a}}) {
		t.Fatalf("late older than the part, committed: got %v", got)
	}

	// 5. Newest by timestamp, not by arrival: a late row is not the latest.
	if got, ok, _ := db.QueryLatest("plant/sensor/01"); !ok || got != (Sample{t4, a}) {
		t.Fatalf("latest: got %v %v", got, ok)
	}

	// 6. Unknown tag.
	if _, err := db.Query("nope", 0, 1); err != ErrTagNotFound {
		t.Fatalf("unknown tag: got %v", err)
	}

	// 7. A closed database reports that instead of reading closed files.
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Query(tagN(0), 0, 1<<62); err != ErrClosed {
		t.Fatalf("query after close: got %v", err)
	}
	db, err = openTestTable(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if got := q(0, "reopened"); !slices.Equal(got, []Sample{{t1, c}, {t2, b}, {t3, a}, {t4, a}}) {
		t.Fatalf("reopened: got %v", got)
	}
	if got := q(1, "reopened"); !slices.Equal(got, []Sample{{t1, a}, {t2, b}, {t4, a}}) {
		t.Fatalf("reopened: got %v", got)
	}
}
