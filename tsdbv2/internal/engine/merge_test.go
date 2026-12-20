package engine

import (
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
	"time"
)

// TestMergeKeepsPartsBounded commits one small part after another into a
// single partition with MaxParts = 4 and checks that the part count never
// exceeds it when a flush returns, that the data survives every merge, and
// what the merges cost in written bytes.
func TestMergeKeepsPartsBounded(t *testing.T) {
	const cycles = 30
	tags, model := buildModel(200, cycles)
	opts := Options{FlushInterval: -1, FloatPrecision: 2, MaxParts: 4}
	dir := t.TempDir()
	db, err := openTestTable(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	peak := 0
	for k := 0; k < cycles; k++ {
		writePolledRange(t, db, tags, model, k, k+1, 64)
		if err := db.Flush(); err != nil {
			t.Fatalf("flush %d: %v", k, err)
		}
		n := db.PartCount()
		if n > opts.MaxParts {
			t.Fatalf("after flush %d: %d parts, the limit is %d", k, n, opts.MaxParts)
		}
		peak = max(peak, n)
	}
	checkIntact(t, db, dir, tags, model, cycles, "after repeated merges")
	st := db.Stats()
	// Parts pile up to MaxParts, and the flush that adds one more merges
	// them all into one.
	wantMerges, count := 0, 0
	for k := 0; k < cycles; k++ {
		count++
		if count > opts.MaxParts {
			wantMerges++
			count = 1
		}
	}
	if st.Merges != wantMerges {
		t.Errorf("%d merges, want %d", st.Merges, wantMerges)
	}
	t.Logf("peak %d parts; %d commits wrote %.0f KB, %d merges wrote %.0f KB: write amplification %.2fx",
		peak, st.Commits, float64(st.PartBytes)/1e3, st.Merges, float64(st.MergeBytes)/1e3,
		float64(st.PartBytes+st.MergeBytes)/float64(st.PartBytes))
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = openTestTable(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	checkIntact(t, db, dir, tags, model, cycles, "reopened after merges")
}

// TestMergeLateAndDuplicateRows commits three parts whose rows overlap in
// time: a later part often repeats an earlier timestamp with a new value.
// After they are merged every timestamp must carry the value of its newest
// write.
func TestMergeLateAndDuplicateRows(t *testing.T) {
	const tagsN, flushes, perTag = 150, 3, 12
	rng := rand.New(rand.NewPCG(11, 12))
	want := make([]map[int64]float64, tagsN)
	db, err := openTestTable(t.TempDir(), Options{FlushInterval: -1, FloatPrecision: 2, MaxParts: 2})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	for f := 0; f < flushes; f++ {
		var pts []Point
		for i := 0; i < tagsN; i++ {
			for k := 0; k < perTag; k++ {
				ts := testBase + int64(rng.IntN(40))*int64(time.Second)
				val := float64(rng.IntN(1000)) / 100
				pts = append(pts, Point{Tag: fmt.Sprintf("plant/sensor/%08d", i), Timestamp: ts, Value: val})
			}
		}
		rng.Shuffle(len(pts), func(a, b int) { pts[a], pts[b] = pts[b], pts[a] })
		// The model follows the arrival order: of several writes of one
		// timestamp, the one written last wins.
		for start := 0; start < len(pts); start += 64 {
			batch := pts[start:min(start+64, len(pts))]
			for _, p := range batch {
				i, _ := strconv.Atoi(p.Tag[len("plant/sensor/"):])
				if want[i] == nil {
					want[i] = map[int64]float64{}
				}
				want[i][p.Timestamp] = p.Value
			}
			if err := db.WriteBatch(batch); err != nil {
				t.Fatal(err)
			}
		}
		if err := db.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	if st := db.Stats(); st.Merges != 1 {
		t.Errorf("%d merges, want 1", st.Merges)
	}
	for i := range want {
		got, err := db.Query(fmt.Sprintf("plant/sensor/%08d", i), 0, 1<<62)
		if err != nil {
			t.Fatal(err)
		}
		ts := make([]int64, 0, len(want[i]))
		for t := range want[i] {
			ts = append(ts, t)
		}
		slices.Sort(ts)
		if len(got) != len(ts) {
			t.Fatalf("tag %d: %d rows, want %d", i, len(got), len(ts))
		}
		for k, s := range got {
			if s.Tms != ts[k] || s.V != want[i][ts[k]] {
				t.Fatalf("tag %d row %d: got %v, want %v", i, k, s, Sample{ts[k], want[i][ts[k]]})
			}
		}
	}
}

// TestExpireDropsPartitions writes one point every 30 minutes, which spans
// five hourly partitions, and expires the first two by dropping their
// directories.
func TestExpireDropsPartitions(t *testing.T) {
	const tagsN, points = 40, 9
	dir := t.TempDir()
	opts := Options{FlushInterval: -1, FloatPrecision: 2}
	db, err := openTestTable(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	var ts []int64
	b := make([]Point, 0, tagsN)
	for k := 0; k < points; k++ {
		at := testBase + int64(k)*30*int64(time.Minute)
		ts = append(ts, at)
		b = b[:0]
		for i := 0; i < tagsN; i++ {
			b = append(b, Point{Tag: fmt.Sprintf("plant/sensor/%08d", i), Timestamp: at, Value: float64(k) + float64(i)/100})
		}
		if err := db.WriteBatch(b); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	if db.PartCount() != 5 {
		t.Fatalf("%d parts, want one per hourly partition (5)", db.PartCount())
	}
	exists := func(k int) bool {
		t.Helper()
		pattern := fmt.Sprintf("p%d-*.qvp", ts[k]/int64(time.Hour))
		files, err := filepath.Glob(filepath.Join(testTableDir(dir), "data", pattern))
		if err != nil {
			t.Fatal(err)
		}
		return len(files) > 0
	}
	// Rows [0, firstKept) are older than the cut.
	check := func(firstKept int, stage string) {
		t.Helper()
		for i := 0; i < tagsN; i++ {
			got, err := db.Query(fmt.Sprintf("plant/sensor/%08d", i), 0, 1<<62)
			if err != nil {
				t.Fatal(err)
			}
			if len(got) != points-firstKept {
				t.Fatalf("%s: tag %d: %d rows, want the %d that are not expired", stage, i, len(got), points-firstKept)
			}
			for j, s := range got {
				if s.Tms != ts[firstKept+j] {
					t.Fatalf("%s: tag %d row %d: timestamp %d, want %d", stage, i, j, s.Tms, ts[firstKept+j])
				}
			}
		}
	}
	cut := testBase + 2*int64(time.Hour)
	if n, err := db.Expire(cut); err != nil || n != 2 {
		t.Fatalf("expire: %d partitions, %v; want 2", n, err)
	}
	if n, err := db.Expire(cut); err != nil || n != 0 {
		t.Errorf("second expire: %d partitions, %v; want 0", n, err)
	}
	if exists(0) || exists(2) || !exists(4) || !exists(8) {
		t.Errorf("partition archives after expiry: %v %v %v %v", exists(0), exists(2), exists(4), exists(8))
	}
	if db.PartCount() != 3 {
		t.Errorf("%d parts after expiry, want 3", db.PartCount())
	}
	check(4, "after expiry")
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = openTestTable(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if db.PartCount() != 3 {
		t.Errorf("%d parts after reopen, want 3", db.PartCount())
	}
	check(4, "after reopen")
	// The last row sits in the partition covering 4 h .. 5 h, so the cut
	// has to reach that partition's end for it to go: expiry is whole
	// partitions, and data can outlive the cut by up to one.
	if n, err := db.Expire(ts[8] + 1); err != nil || n != 2 {
		t.Errorf("cut inside the last partition: %d partitions, %v; want 2", n, err)
	}
	if n, err := db.Expire(ts[8] + int64(time.Hour)); err != nil || n != 1 {
		t.Fatalf("expire the last partition: %d partitions, %v; want 1", n, err)
	}
	if got, err := db.Query("plant/sensor/00000000", 0, 1<<62); err != nil || len(got) != 0 {
		t.Errorf("after expiring everything: %d rows, %v", len(got), err)
	}
}
