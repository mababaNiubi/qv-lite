package tsdbv2

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"syscall"
	"testing"
	"time"
	"unsafe"
)

// Both builds use the same public commit hook. At MANIFEST publication the
// snapshot still holds every input table. Its durable watermark identifies
// the exact FIFO prefix, including its row counts, in either implementation.
type observedFlush struct {
	Tables, Rows, QueuedAtStart        int
	HeadSealedNS, StartNS, PublishedNS int64
}

func observeFlushes(db *DB, commits *[]observedFlush) func(CommitStep) error {
	var current observedFlush
	return func(step CommitStep) error {
		switch step {
		case StepSealed:
			current = observedFlush{StartNS: monotonicNanos()}
			db.mu.Lock()
			current.QueuedAtStart = len(db.sealedQ)
			db.mu.Unlock()
		case StepManifestCommitted:
			current.PublishedNS = monotonicNanos()
			last := db.man.currentWatermark()
			sealed := db.snap.Load().sealed
			current.HeadSealedNS = sealed[len(sealed)-1].sealedAt
			for i := len(sealed) - 1; i >= 0 && sealed[i].maxSeq <= last; i-- {
				current.Tables++
				current.Rows += sealed[i].rows
			}
			*commits = append(*commits, current)
		}
		return nil
	}
}

var processMemoryInfo = kernel32.NewProc("K32GetProcessMemoryInfo")

// The optional timing overlay fills this only in the focused tail run.
var beginPairTrace func(*DB) func() any

// PeakWorkingSetSize is the OS high-water mark up to this call. Read it
// before final compaction and verification, once per fresh process.
func peakWorkingSet(t *testing.T) uint64 {
	t.Helper()
	var info struct {
		Size, Faults     uint32
		Peak, Current    uintptr
		QuotaAndPagefile [6]uintptr
	}
	info.Size = uint32(unsafe.Sizeof(info))
	h, err := syscall.GetCurrentProcess()
	if err != nil {
		t.Fatal(err)
	}
	if ok, _, err := processMemoryInfo.Call(uintptr(h), uintptr(unsafe.Pointer(&info)), uintptr(info.Size)); ok == 0 {
		t.Fatal(err)
	}
	return uint64(info.Peak)
}

func TestSealedPairStudy(t *testing.T) {
	job := os.Getenv("QV_PAIR_JOB")
	if job == "" {
		t.Skip("use study.py")
	}
	mixed := os.Getenv("QV_PAIR_MIXED") == "1"
	tags := make([]string, probeSeries)
	for i := range tags {
		tags[i] = fmt.Sprintf("s/%05d", i)
	}
	root := filepath.Join(job, "db")
	opts := Options{Sync: Synced, MemtableBytes: 4 << 20, MaxParts: 4, FlushInterval: -1, PartitionInterval: 31 * 24 * time.Hour}
	db, err := Open(root, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	var result struct {
		Checked                             int
		WriteNS, CPUNS, SealWaitNS, FinalNS int64
		PeakBefore, PeakWrite, AllocBytes   uint64
		GCs                                 uint32
		Commits                             []observedFlush
		Stats                               Stats
		Mixed                               map[string]pairReadSummary
		FinalReads                          map[string]clockReads
		Layout                              profileLayout
		Tail                                any `json:",omitempty"`
	}
	db.CommitHook = observeFlushes(db, &result.Commits)
	var endTrace func() any
	if beginPairTrace != nil {
		endTrace = beginPairTrace(db)
	}
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	result.PeakBefore = peakWorkingSet(t)
	start, cpu := monotonicNanos(), cpuNanos()
	if mixed {
		result.Mixed = writeWithPairReads(t, db, tags)
	} else if err := writeProbeSeries(db, tags, 1, 512); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}
	result.WriteNS, result.CPUNS = monotonicNanos()-start, cpuNanos()-cpu
	result.PeakWrite = peakWorkingSet(t)
	runtime.ReadMemStats(&after)
	result.GCs, result.AllocBytes = after.NumGC-before.NumGC, after.TotalAlloc-before.TotalAlloc
	result.Stats = db.Stats()
	if endTrace != nil {
		result.Tail = endTrace()
	}
	db.ftiming.mu.Lock()
	result.SealWaitNS = db.ftiming.sealWait.total
	db.ftiming.mu.Unlock()
	db.wal.mu.Lock()
	last := db.wal.nextSeq - 1
	db.wal.mu.Unlock()
	if result.Stats.Commits != len(result.Commits) || db.man.currentWatermark() != last {
		t.Fatal("missing commit observation or WAL checkpoint")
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
	result.FinalNS = monotonicNanos() - start
	reopened, err := Open(root, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	result.Layout = inspectFinal(t, reopened, false)
	var model *profileData
	if !mixed {
		model = &profileData{tags: tags, series: make([][]Sample, len(tags))}
	}
	result.Checked = verifyScenario(t, reopened, tags, nil, model)
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
	if model != nil {
		result.FinalReads = make(map[string]clockReads)
		for _, family := range []string{"four", "latest", "long"} {
			result.FinalReads[family] = readClockWorkload(t, root, opts, model, family)
		}
	}
	data, err := json.Marshal(result)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(job, "result.json"), data, 0644); err != nil {
		t.Fatal(err)
	}
}
