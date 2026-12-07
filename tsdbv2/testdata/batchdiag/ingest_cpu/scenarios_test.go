package tsdbv2

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"strconv"
	"testing"
	"time"
)

const (
	fieldReplays = 4
	fieldShift   = int64(186 * 24 * time.Hour)
	probeSeries  = 32768
	probeRounds  = 64
)

func probeSample(id, k int) Sample {
	return Sample{1704067200000000000 + int64(k)*1000000, float64((k/3+id*19)%9761-4000) / 100}
}

func writeProbeRounds(db *DB, tags []string, from, to, first, end, width int) error {
	batch := make([]Point, width)
	for k := first; k < end; k++ {
		for pos := from; pos < to; pos += len(batch) {
			n := min(len(batch), to-pos)
			for j := range n {
				s := probeSample(pos+j, k)
				batch[j] = Point{tags[pos+j], s.Tms, s.V}
			}
			if err := db.WriteBatch(batch[:n]); err != nil {
				return err
			}
		}
	}
	return nil
}

func writeProbeSeries(db *DB, tags []string, writers, width int) error {
	// Include registration in the timed writes. Give the same tags the same
	// IDs before letting concurrent callers advance disjoint series.
	if err := writeProbeRounds(db, tags, 0, len(tags), 0, 1, width); err != nil {
		return err
	}
	errors := make(chan error, writers)
	for w := range writers {
		go func() {
			errors <- writeProbeRounds(db, tags, w*len(tags)/writers, (w+1)*len(tags)/writers, 1, probeRounds, width)
		}()
	}
	var first error
	for range writers {
		if err := <-errors; first == nil {
			first = err
		}
	}
	return first
}

func writeFieldReplays(db *DB, d *profileData, width int) error {
	batch := make([]Point, width)
	for k := range fieldReplays {
		for i := 0; i < len(d.points); i += len(batch) {
			n := copy(batch[:], d.points[i:])
			for j := range n {
				batch[j].Timestamp += int64(k) * fieldShift
			}
			if err := db.WriteBatch(batch[:n]); err != nil {
				return err
			}
		}
	}
	return nil
}

func verifyScenario(t *testing.T, db *DB, tags []string, field, queryModel *profileData) int {
	checked := 0
	for id, tag := range tags {
		got, err := db.Query(tag, 0, math.MaxInt64)
		n := probeRounds
		if field != nil {
			n = fieldReplays * len(field.series[id])
		}
		if err != nil || len(got) != n {
			t.Fatalf("%s: got %d rows, want %d: %v", tag, len(got), n, err)
		}
		for i, sample := range got {
			want := probeSample(id, i)
			if field != nil {
				h := field.series[id]
				want = h[i%len(h)]
				want.Tms += int64(i/len(h)) * fieldShift
			}
			checkProfileRow(t, sample, want)
		}
		if queryModel != nil {
			queryModel.series[id] = got
		}
		checked += n
	}
	return checked
}

// Include the public admission path and wait for durable completion. Keep
// the extra final merge and the query verifier outside the write profile.
func TestWriteCPUScenario(t *testing.T) {
	job := os.Getenv("QV_SCENARIO_JOB")
	if job == "" {
		t.Skip("use scenarios.py")
	}
	name := os.Getenv("QV_SCENARIO")
	width, err := strconv.Atoi(os.Getenv("QV_SCENARIO_BATCH"))
	if err != nil || width < 1 || width > 8192 {
		t.Fatal("invalid batch width", width)
	}
	var field *profileData
	var tags []string
	if name == "field" {
		field = panelData(t, "building-all")
		tags = field.tags
	} else {
		tags = make([]string, probeSeries)
		for i := range tags {
			tags[i] = fmt.Sprintf("s/%05d", i)
		}
	}
	opts := Options{Sync: Synced, MemtableBytes: 4 << 20, MaxParts: 4, FlushInterval: -1, PartitionInterval: 31 * 24 * time.Hour}
	root := filepath.Join(job, "db")
	db, err := Open(root, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	var r struct {
		Series, Checked, Batch  int
		WriteNS, CPUNS, FinalNS int64
		SealWaitNS, CommitNS    int64
		Commits, BlockedSeals   int
		GCs                     uint32
		AllocBytes, Allocs      uint64
		Stats                   Stats
		Layout                  profileLayout
		Reads                   map[string]clockReads
	}
	r.Series, r.Batch = len(tags), width
	runtime.GC()
	profile := os.Getenv("QV_SCENARIO_TIMING_ONLY") == ""
	if profile {
		f, err := os.Create(filepath.Join(job, "cpu.pprof"))
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		if err := pprof.StartCPUProfile(f); err != nil {
			t.Fatal(err)
		}
	}
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	start, cpu := monotonicNanos(), cpuNanos()
	if field != nil {
		err = writeFieldReplays(db, field, width)
	} else {
		writers := 1
		if name == "concurrent" {
			writers = 4
		}
		err = writeProbeSeries(db, tags, writers, width)
	}
	if err == nil {
		err = db.Flush()
	}
	if err == nil {
		err = db.Sync()
	}
	r.WriteNS, r.CPUNS = monotonicNanos()-start, cpuNanos()-cpu
	if runtime.GOOS != "windows" {
		r.CPUNS = 0 // cpuNanos only reads process CPU on Windows
	}
	runtime.ReadMemStats(&after)
	if profile {
		pprof.StopCPUProfile()
	}
	if err != nil {
		t.Fatal(err)
	}
	r.GCs, r.AllocBytes, r.Allocs = after.NumGC-before.NumGC, after.TotalAlloc-before.TotalAlloc, after.Mallocs-before.Mallocs
	r.Stats = db.Stats()
	db.ftiming.mu.Lock()
	r.BlockedSeals, r.SealWaitNS = db.ftiming.sealWait.n, db.ftiming.sealWait.total
	r.Commits, r.CommitNS = db.ftiming.commit.n, db.ftiming.commit.total
	db.ftiming.mu.Unlock()
	db.wal.mu.Lock()
	last := db.wal.nextSeq - 1
	db.wal.mu.Unlock()
	if db.man.currentWatermark() != last {
		t.Fatal("incomplete WAL checkpoint")
	}
	start = monotonicNanos()
	finalizeProfile(t, db)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	man, err := readManifest(filepath.Join(root, "MANIFEST"))
	if err != nil || man.tornAt >= 0 || man.watermark != last {
		t.Fatal("final manifest", err)
	}
	if err := man.compact(); err != nil {
		t.Fatal(err)
	}
	r.FinalNS = monotonicNanos() - start
	reopened, err := Open(root, opts)
	if err != nil {
		t.Fatal(err)
	}
	r.Layout = inspectFinal(t, reopened, false)
	var queryModel *profileData
	if os.Getenv("QV_SCENARIO_READS") != "" {
		queryModel = &profileData{tags: tags, series: make([][]Sample, len(tags))}
	}
	r.Checked = verifyScenario(t, reopened, tags, field, queryModel)
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
	if queryModel != nil {
		r.Reads = make(map[string]clockReads)
		for _, family := range []string{"four", "latest", "long"} {
			r.Reads[family] = readClockWorkload(t, root, opts, queryModel, family)
		}
	}
	b, err := json.Marshal(r)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(job, "result.json"), b, 0644); err != nil {
		t.Fatal(err)
	}
}
