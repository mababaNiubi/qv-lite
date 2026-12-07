package tsdbv2

import (
	"os"
	"path/filepath"
	"testing"
)

type scheduleState struct {
	Live                        map[uint64][][3]int64
	Files                       int
	PhysicalQVP, LiveQVP, Whole int64
}

func checkpointState(t *testing.T, db *DB) scheduleState {
	t.Helper()
	out := scheduleState{Live: make(map[uint64][][3]int64)}
	s := db.acquire()
	defer db.release(s)
	for _, p := range s.parts {
		out.Live[p.pid] = append(out.Live[p.pid], [3]int64{int64(p.rows), p.minTs, p.maxTs})
		out.LiveQVP += p.size + archiveHeaderSize
	}
	files, err := filepath.Glob(filepath.Join(db.dir, "data", "*.qvp"))
	if err != nil {
		t.Fatal(err)
	}
	out.Files = len(files)
	for _, path := range files {
		st, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		out.PhysicalQVP += st.Size()
	}
	out.Whole = out.PhysicalQVP
	for _, name := range []string{"SERIES", "MANIFEST"} {
		st, err := os.Stat(filepath.Join(db.dir, name))
		if err != nil {
			t.Fatal(err)
		}
		out.Whole += st.Size()
	}
	return out
}

type scheduleEvidence struct {
	Events                []scheduledMerge
	BeforeFinal, Reopened scheduleState
	Queries               map[string]clockReads
	PartVisits            map[string]int
	WriteCPU, FinalCPU    int64
}

// Snapshot the quiescent files after Flush+Sync and before the forced final
// merge. Recovery is allowed to trim a dead suffix in the copy. Measure the
// running store first so that trimming cannot hide the online space cost.
func inspectScheduleCheckpoint(t *testing.T, db *DB, o Options, d *profileData, result *scheduleEvidence) {
	t.Helper()
	result.BeforeFinal = checkpointState(t, db)
	copyDir := filepath.Join(t.TempDir(), "checkpoint")
	if err := os.CopyFS(copyDir, os.DirFS(db.dir)); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(copyDir, o)
	if err != nil {
		t.Fatal(err)
	}
	result.Reopened = checkpointState(t, reopened)
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
	result.Queries = make(map[string]clockReads)
	result.PartVisits = make(map[string]int)
	for _, family := range []string{"four", "latest", "long"} {
		visits := 0
		countReadParts = &visits
		result.Queries[family] = readClockWorkload(t, copyDir, o, d, family)
		countReadParts = nil
		result.PartVisits[family] = visits
	}
}

func TestScheduleLowerLimit(t *testing.T) {
	boundedSelection = true
	defer func() { boundedSelection = false }()
	parts := []*part{{rows: 1}, {rows: 1}, {rows: 100}, {rows: 1000}}
	if got := scheduleInputs(parts, 2); len(got) != len(parts) {
		t.Fatalf("lowered limit should restore the bound in one merge, selected %d of %d", len(got), len(parts))
	}
}

// The field panel contains no overwrites. This counterexample exercises
// duplicate precedence inside the selected tail and against its retained base.
func TestScheduledOverwrite(t *testing.T) {
	boundedSelection = true
	defer func() { boundedSelection = false }()
	root := t.TempDir()
	opts := Options{MaxParts: 2, FlushInterval: -1, Sync: Synced}
	db, err := Open(root, opts)
	if err != nil {
		t.Fatal(err)
	}
	write := func(rows []Point) {
		t.Helper()
		if err := db.WriteBatch(rows); err != nil {
			t.Fatal(err)
		}
		if err := db.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	var base []Point
	for i := range 10 {
		base = append(base, Point{Tag: "a", Timestamp: int64(i + 1), Value: float64(i + 1)})
	}
	write(base)
	write([]Point{{Tag: "a", Timestamp: 5, Value: 50}, {Tag: "a", Timestamp: 10, Value: 100}})
	write([]Point{{Tag: "a", Timestamp: 10, Value: 101}})
	check := func(from int64) {
		t.Helper()
		got, err := db.Query("a", 0, 10)
		if err != nil || len(got) != int(11-from) {
			t.Fatalf("range %v %v", got, err)
		}
		for i, row := range got {
			ts := from + int64(i)
			v := float64(ts)
			if ts == 5 {
				v = 50
			}
			if ts == 10 {
				v = 101
			}
			if row != (Sample{Tms: ts, V: v}) {
				t.Fatal("overwrite", row)
			}
		}
		row, ok, err := db.QueryLatest("a")
		if err != nil || !ok || row != (Sample{Tms: 10, V: 101}) {
			t.Fatal("latest", row, ok, err)
		}
	}
	if db.PartCount() != 2 {
		t.Fatal("expected the base plus the compacted tail")
	}
	check(1)
	if _, err := db.Expire(6); err != nil {
		t.Fatal(err)
	}
	check(6)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = Open(root, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
	}()
	check(6)
}
