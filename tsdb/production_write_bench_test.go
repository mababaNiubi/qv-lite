package tsdb

import (
	"context"
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"runtime/metrics"
	"runtime/pprof"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mababaNiubi/variant"
)

// TestProductionWriteMatrix is an opt-in, fixed-workload experiment, not a
// benchmark of Write's asynchronous acceptance alone. Run in an otherwise idle
// process with QV_WRITE_MATRIX=1. QV_MATRIX_POINTS (default 500000),
// QV_MATRIX_ROUNDS (default 3), and QV_MATRIX_SCENARIOS (comma-separated exact
// names) allow identical A/B runs. Rounds reuse the same database so retained
// per-tag buffers and growing metadata remain visible. Each subtest emits one
// MATRIX_JSON line per round. Heap is sampled every 10 ms; this is not an RSS
// limit, an exact peak, or a measurement of the OS file cache.
//
// WAL-visible means the worker has written its buffers to the OS, not fsync.
// Segment-drained explicitly seals the final partial WAL in this test and
// commits every segment. Ordinary Close does not seal that final WAL. The
// forced seal is included in drained time. No claim of per-point fsync is made.
func TestProductionWriteMatrix(t *testing.T) {
	if os.Getenv("QV_WRITE_MATRIX") != "1" {
		t.Skip("set QV_WRITE_MATRIX=1 to run fixed-workload production write experiments")
	}
	points := matrixEnvInt(t, "QV_MATRIX_POINTS", 500000)
	rounds := matrixEnvInt(t, "QV_MATRIX_ROUNDS", 3)
	cases := []matrixScenario{
		{name: "single_tag_point", tags: 1, writers: 1, batch: 1},
		{name: "tags10000", tags: 10000, writers: 1, batch: 256},
		{name: "tags100000", tags: 100000, writers: 1, batch: 256},
		{name: "registered100000_active10000", tags: 100000, activeTags: 10000, writers: 1, batch: 256},
		{name: "new_tags100000", tags: 100000, writers: 1, batch: 256, fresh: true},
		{name: "parallel4_tags10000", tags: 10000, writers: 4, batch: 256},
		{name: "parallel8_tags100000", tags: 100000, writers: 8, batch: 256},
		{name: "hotspot_tags100000", tags: 100000, writers: 8, batch: 256, hot: true},
		{name: "late2pct_tags10000", tags: 10000, writers: 1, batch: 256, late: true},
		{name: "jitter_tags10000", tags: 10000, writers: 1, batch: 256, jitter: true},
		{name: "strings_tags10000", tags: 10000, writers: 4, batch: 256, valueType: ColumnTypeString},
		{name: "structures_tags10000", tags: 10000, writers: 4, batch: 256, valueType: ColumnTypeStructure},
		{name: "mixed_tags10000", tags: 10000, writers: 4, batch: 256, reads: true},
	}
	selected := "," + os.Getenv("QV_MATRIX_SCENARIOS") + ","
	for _, scenario := range cases {
		if selected != ",," && !strings.Contains(selected, ","+scenario.name+",") {
			continue
		}
		t.Run(scenario.name, func(t *testing.T) {
			runWriteMatrixScenario(t, scenario, points, rounds)
		})
	}
}

type matrixScenario struct {
	name                 string
	tags, writers, batch int
	activeTags           int // Optional subset written after warming every registered tag.
	fresh, hot, late     bool
	reads, jitter        bool
	valueType            ColumnType
	scratchLayout        string // Timestamp-only A/B: cyclic or eight adjacent points per tag.
}

func matrixEnvInt(t *testing.T, key string, fallback int) int {
	t.Helper()
	if value := os.Getenv(key); value != "" {
		n, err := strconv.Atoi(value)
		if err != nil || n <= 0 {
			t.Fatalf("%s must be a positive integer, got %q", key, value)
		}
		return n
	}
	return fallback
}

func runWriteMatrixScenario(t *testing.T, sc matrixScenario, points, rounds int) {
	t.Helper()
	// Keep small smoke runs useful; disjoint writer ownership preserves per-tag
	// timestamp order except in the deliberate late-arrival case.
	sc.tags = min(sc.tags, max(sc.writers, points))
	sc.tags = max(sc.writers, sc.tags/sc.writers*sc.writers)
	activeTags := sc.tags
	if sc.activeTags > 0 {
		activeTags = min(sc.tags, sc.activeTags)
	}
	if sc.fresh {
		points = min(points, sc.tags) // each measured point creates a new tag
	}
	tagCount := sc.tags
	if sc.fresh {
		tagCount *= rounds
	}
	tags := make([]string, tagCount)
	for i := range tags {
		tags[i] = fmt.Sprintf("plant/sensor/%08d", i)
	}
	textValues := make([]variant.Variant, 4096)
	if sc.valueType == ColumnTypeString {
		for i := range textValues {
			textValues[i] = variant.NewString(fmt.Sprintf("state-%04d-%s", i, strings.Repeat("x", 96)))
		}
	}
	structureValues := make([]variant.Variant, 256)
	if sc.valueType == ColumnTypeStructure {
		for i := range structureValues {
			structureValues[i] = variant.New(map[string]variant.Variant{
				"temperature": variant.NewFloat64(float64(i) * 0.25),
				"count":       variant.NewInt(i),
				"enabled":     variant.New(i%2 == 0),
			})
		}
	}
	var inputMaxTimestamps []int64
	if sc.late {
		inputMaxTimestamps = make([]int64, sc.tags)
	}
	// Fixtures exist before the baseline and remain live through the experiment.
	runtime.GC()
	var fixtureBaseline runtime.MemStats
	runtime.ReadMemStats(&fixtureBaseline)
	dir := t.TempDir()
	db, err := Open(Config{
		Path:         dir,
		WalConfig:    WalConfig{MaxFileSize: 8 << 20, MaxFileNumber: 2, CloseBuffer: false},
		IngestConfig: IngestConfig{Shards: 16, MaxBatchSize: 4096, FlushIntervalMs: 5, QueueSize: 2},
		AsyncFlush:   true, MaxStorageTime: 365 * 24 * 60 * 60,
	}, context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	}()
	if err := db.CreateTable(TableInfo{ColumnAttribute: ColumnAttribute{Name: "matrix", FloatPrecision: 2}}); err != nil {
		t.Fatal(err)
	}
	table, ok := db.ssTables.Load("matrix")
	if !ok {
		t.Fatal("missing matrix table")
	}
	base := time.Now().Add(-12 * time.Hour).UnixNano()
	if sc.scratchLayout != "" {
		base = 1_650_000_000_000_000_000 // identical timestamp bytes across processes
	}
	valueAt := func(i int) variant.Variant {
		switch sc.valueType {
		case ColumnTypeInt:
			return variant.NewInt64(int64(i%100003) - 50001)
		case ColumnTypeBool:
			return variant.NewBool((i/sc.tags+i%sc.tags)%3 == 0)
		case ColumnTypeString:
			return textValues[i%len(textValues)]
		case ColumnTypeStructure:
			return structureValues[i%len(structureValues)]
		}
		return variant.NewFloat64(float64(i%100003) * 0.01)
	}
	if !sc.fresh {
		batch := make([]TagPoint, 0, 256)
		for i := 0; i < sc.tags; i++ {
			batch = append(batch, TagPoint{Tag: tags[i], Timestamp: base - 1, Value: valueAt(i)})
			if len(batch) == cap(batch) || i+1 == sc.tags {
				if _, err := db.WriteBatch("matrix", batch); err != nil {
					t.Fatal(err)
				}
				batch = batch[:0]
			}
		}
		if err := table.batcher.Flush(); err != nil {
			t.Fatal(err)
		}
		if err := matrixSealAndDrain(table); err != nil {
			t.Fatal(err)
		}
	}
	expectedLatest := Point{Tms: base - 1, V: valueAt(0)}
	for i := range inputMaxTimestamps {
		inputMaxTimestamps[i] = base - 1 // the prewarmed point for each tag
	}
	for round := 0; round < rounds; round++ {
		sampleTagIndex := 0
		if sc.fresh {
			sampleTagIndex = round * sc.tags
			expectedLatest = Point{Tms: 0}
		}
		runtime.GC()
		var before runtime.MemStats
		runtime.ReadMemStats(&before)
		blocksBefore := matrixLogicalBlocks(table)
		gcCPU := []metrics.Sample{{Name: "/cpu/classes/gc/total:cpu-seconds"}, {Name: "/cpu/classes/gc/mark/assist:cpu-seconds"}}
		metrics.Read(gcCPU)
		gcBefore, assistBefore := gcCPU[0].Value.Float64(), gcCPU[1].Value.Float64()
		stopSample := make(chan struct{})
		sampleDone := make(chan [3]uint64, 1)
		go matrixSampleHeap(stopSample, sampleDone, before)
		start := time.Now()
		errors := make(chan error, sc.writers+1)
		writeLatencyGroups := make([][]time.Duration, sc.writers)
		var wg sync.WaitGroup
		for worker := 0; worker < sc.writers; worker++ {
			wg.Add(1)
			go func(worker int) {
				defer wg.Done()
				batch := make([]TagPoint, 0, sc.batch)
				// Sample every actual WriteBatch call. The single-point control
				// has no batch-latency samples, avoiding a clock call per point.
				var writeLatencies []time.Duration
				if sc.batch > 1 {
					writeLatencies = make([]time.Duration, 0, points/sc.writers/sc.batch+1)
				}
				defer func() { writeLatencyGroups[worker] = writeLatencies }()
				localTags := activeTags / sc.writers
				for local, index := 0, worker; index < points; local, index = local+1, index+sc.writers {
					tagIndex := (local%localTags)*sc.writers + worker
					if sc.hot && local%10 != 9 {
						tagIndex = ((local/10)%max(1, localTags/100))*sc.writers + worker
					}
					if sc.fresh {
						tagIndex += round * sc.tags
					}
					sequence := round*points + index
					if sc.scratchLayout == "burst8" {
						// Reorder the same points into short per-tag runs. Each tag
						// keeps the timestamps and values of the cyclic input.
						span := 8 * sc.tags
						tagIndex = (index % span) / 8
						sequence = round*points + (index/span)*span + (index%8)*sc.tags + tagIndex
					}
					timestamp := base + int64(sequence)*int64(time.Millisecond)
					if sc.jitter {
						// Small, deterministic jitter keeps timestamps strictly
						// increasing while defeating constant-delta timestamp RLE.
						if sc.scratchLayout != "" {
							timestamp += int64((sequence/sc.tags)%2) * 137
						} else {
							timestamp += int64(sequence%17) * 37
						}
					}
					if sc.late {
						timestamp = matrixLateTimestamp(base, sequence, tagIndex, sc.tags)
					}
					point := TagPoint{Tag: tags[tagIndex], Timestamp: timestamp, Value: valueAt(sequence)}
					// Tag zero belongs only to writer zero, so this expected-value
					// check adds no shared lock or atomic to the measured hot path.
					if tagIndex == sampleTagIndex && timestamp >= expectedLatest.Tms {
						expectedLatest = Point{Tms: timestamp, V: point.Value}
					}
					if sc.batch == 1 {
						if _, err := db.Write("matrix", point.Tag, point.Timestamp, point.Value); err != nil {
							errors <- err
							return
						}
						continue
					}
					batch = append(batch, point)
					if len(batch) == cap(batch) || index+sc.writers >= points {
						batchStart := time.Now()
						count, err := db.WriteBatch("matrix", batch)
						writeLatencies = append(writeLatencies, time.Since(batchStart))
						if err != nil || count != len(batch) {
							errors <- fmt.Errorf("write accepted %d/%d: %v", count, len(batch), err)
							return
						}
						batch = batch[:0]
					}
				}
			}(worker)
		}
		readerDone := make(chan []time.Duration, 1)
		if sc.reads {
			go func() {
				latencies := make([]time.Duration, 0, 12)
				for i := 0; i < 12; i++ {
					time.Sleep(2 * time.Millisecond)
					queryStart := time.Now()
					_, err := db.QueryAll("matrix", tags[i%sc.tags], 0, time.Now().UnixNano(), nil)
					if err != nil {
						errors <- err
						break
					}
					latencies = append(latencies, time.Since(queryStart))
				}
				readerDone <- latencies
			}()
		} else {
			readerDone <- nil
		}
		wg.Wait()
		accepted := time.Since(start)
		flushErr := table.batcher.Flush()
		visible := time.Since(start)
		latencies := <-readerDone
		drainErr := matrixSealAndDrain(table)
		drained := time.Since(start)
		metrics.Read(gcCPU)
		close(stopSample)
		peak := <-sampleDone
		close(errors)
		for err := range errors {
			t.Error(err)
		}
		if flushErr != nil || drainErr != nil || t.Failed() {
			t.Fatalf("flush=%v drain=%v", flushErr, drainErr)
		}
		var after runtime.MemStats
		runtime.ReadMemStats(&after)
		runtime.GC()
		var retained runtime.MemStats
		runtime.ReadMemStats(&retained)
		var diskBytes int64
		if err := filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
			if err != nil || entry.IsDir() {
				return err
			}
			info, err := entry.Info()
			if err == nil {
				diskBytes += info.Size()
			}
			return err
		}); err != nil {
			t.Fatal(err)
		}
		sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
		queryP95 := float64(0)
		if len(latencies) > 0 {
			queryP95 = float64(latencies[(len(latencies)*95+99)/100-1]) / float64(time.Millisecond)
		}
		var writeLatencies []time.Duration
		for _, group := range writeLatencyGroups {
			writeLatencies = append(writeLatencies, group...)
		}
		sort.Slice(writeLatencies, func(i, j int) bool { return writeLatencies[i] < writeLatencies[j] })
		writeP95 := float64(0)
		if len(writeLatencies) > 0 {
			writeP95 = float64(writeLatencies[(len(writeLatencies)*95+99)/100-1]) / float64(time.Millisecond)
		}
		result := map[string]any{
			"segment_blocks_added": matrixLogicalBlocks(table) - blocksBefore,
			"gc_cpu_s":             gcCPU[0].Value.Float64() - gcBefore,
			"gc_assist_cpu_s":      gcCPU[1].Value.Float64() - assistBefore,
			"scenario":             sc.name, "round": round + 1, "points": points,
			"tags_per_round": sc.tags, "writers": sc.writers, "batch": sc.batch,
			"gomaxprocs": runtime.GOMAXPROCS(0), "wal_file_bytes": 8 << 20, "wal_file_limit": 2, "queue": 2,
			"accept_ms":                float64(accepted) / float64(time.Millisecond),
			"wal_visible_ms":           float64(visible) / float64(time.Millisecond),
			"segment_drained_ms":       float64(drained) / float64(time.Millisecond),
			"accept_points_s":          float64(points) / accepted.Seconds(),
			"wal_visible_points_s":     float64(points) / visible.Seconds(),
			"segment_drained_points_s": float64(points) / drained.Seconds(),
			"sampled_peak_heap_bytes":  peak[0], "sampled_peak_heap_inuse_bytes": peak[1], "sampled_peak_heap_sys_bytes": peak[2],
			"retained_heap_bytes":         retained.HeapAlloc,
			"retained_engine_delta_bytes": int64(retained.HeapAlloc) - int64(fixtureBaseline.HeapAlloc),
			"allocated_bytes_per_point":   float64(after.TotalAlloc-before.TotalAlloc) / float64(points),
			"gc_cycles":                   after.NumGC - before.NumGC,
			"gc_pause_ms":                 float64(after.PauseTotalNs-before.PauseTotalNs) / float64(time.Millisecond),
			"disk_bytes":                  diskBytes, "read_count": len(latencies), "read_p95_ms": queryP95,
			"write_batch_count": len(writeLatencies), "write_batch_p95_ms": writeP95,
		}
		if sc.late {
			// Replay the successful single-writer input outside timing. A point
			// is late only relative to this tag's observed maximum, carried from
			// prewarm through all rounds, regardless of its selected offset.
			var latePoints int
			for i := 0; i < points; i++ {
				tagIndex := i % sc.tags
				ts := matrixLateTimestamp(base, round*points+i, tagIndex, sc.tags)
				if ts < inputMaxTimestamps[tagIndex] {
					latePoints++
				} else {
					inputMaxTimestamps[tagIndex] = ts
				}
			}
			// Each complete sweep of the standard 10k-tag workload must
			// contain exactly 2% actual late arrivals, including round one.
			if points%sc.tags == 0 && sc.tags%50 == 0 && latePoints != points/50 {
				t.Fatalf("round %d: %d of %d input points were late, want %d", round+1, latePoints, points, points/50)
			}
			result["input_late_points"] = latePoints
			result["input_late_fraction"] = float64(latePoints) / float64(points)
		}
		if sc.scratchLayout != "" && round+1 == rounds {
			result["timestamp_wire_sample"] = scratchModeSample(t, table, blocksBefore)
		}
		encoded, err := json.Marshal(result)
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("MATRIX_JSON %s", encoded)
		// Capture live allocations after GC while the measured table is still
		// open. Set the path for an individual scenario in a fresh process.
		if profilePath := os.Getenv("QV_MATRIX_HEAP_PROFILE"); profilePath != "" && round+1 == rounds {
			f, err := os.Create(profilePath)
			if err != nil {
				t.Fatal(err)
			}
			writeErr := pprof.WriteHeapProfile(f)
			closeErr := f.Close()
			if writeErr != nil || closeErr != nil {
				t.Fatalf("heap profile: write=%v close=%v", writeErr, closeErr)
			}
		}
		// Validate a bounded sample outside timing. Late arrivals are deliberately
		// retained, so this check does not assume sorted delivery of all points.
		latest, err := db.QueryLatest("matrix", tags[sampleTagIndex])
		if err != nil || latest == nil || latest.Tms != expectedLatest.Tms || !latest.V.IsEqual(expectedLatest.V) {
			t.Fatalf("sample query after drain: latest=%v want=%v err=%v", latest, expectedLatest, err)
		}
	}
	runtime.KeepAlive(tags)
	runtime.KeepAlive(textValues)
	runtime.KeepAlive(structureValues)
}

func matrixLateTimestamp(base int64, sequence, tagIndex, tags int) int64 {
	// Rotate the affected tags on each pass. Delaying the same residue class
	// every pass would merely shift entire series backward by a constant.
	if (tagIndex+sequence/tags)%50 == 49 {
		sequence -= 3 * tags
	}
	return base + int64(sequence)*int64(time.Millisecond)
}

// Called at quiet round boundaries. The index counts logical per-tag blocks,
// independently of the physical compressed blocks used by BlockFile.
func matrixLogicalBlocks(table *ssTable) int {
	blocks := 0
	table.segments.Range(func(segment, next FileSegment) bool {
		if index := segment.GetIndex(); index != nil {
			blocks += len(index.Blocks)
		}
		return true
	})
	return blocks
}

func matrixSampleHeap(stop <-chan struct{}, done chan<- [3]uint64, initial runtime.MemStats) {
	peak := [3]uint64{initial.HeapAlloc, initial.HeapInuse, initial.HeapSys}
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
		case <-stop:
			var stats runtime.MemStats
			runtime.ReadMemStats(&stats)
			peak[0], peak[1], peak[2] = max(peak[0], stats.HeapAlloc), max(peak[1], stats.HeapInuse), max(peak[2], stats.HeapSys)
			done <- peak
			return
		}
		var stats runtime.MemStats
		runtime.ReadMemStats(&stats)
		peak[0], peak[1], peak[2] = max(peak[0], stats.HeapAlloc), max(peak[1], stats.HeapInuse), max(peak[2], stats.HeapSys)
	}
}

// Only call after writers and the batcher visibility barrier have completed.
// Sealing is a test-only operation, under the same lock order as flushCache.
func matrixSealAndDrain(table *ssTable) error {
	table.flusher.wg.Wait()
	table.locks.flush.Lock()
	defer table.locks.flush.Unlock()
	if value := table.flusher.asyncErr.Load(); value != nil {
		return value.(error)
	}
	wal := table.walFile.(*walFile)
	wal.mutex.Lock()
	err := wal.flushPending()
	if err == nil && wal.walFiles[len(wal.walFiles)-1].length > 0 {
		err = wal.addWalFile()
	}
	wal.mutex.Unlock()
	if err != nil {
		return err
	}
	for table.walFile.NeedFlush() {
		if err := table.flusher.flushCache(); err != nil {
			return err
		}
	}
	return nil
}
