package tsdb

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"unsafe"

	"github.com/mababaNiubi/variant"
)

// This is a bounded WAL-only experiment, NOT a persistence implementation.
// Every operation writes 40,000 points to 100,000 already-known tags, waits for
// every independent WAL worker and calls FlushPending. It does NOT include tag
// registration/Meta, tableBatcher, segment encoding/commit, queries, recovery,
// or fsync. Completed WAL files are deliberately discarded without creating
// segments, so throughput cannot be reported as end-to-end database throughput.
//
// Across partition counts the configured WAL generation byte budget, retained
// spare-cache budget, queue-slot budget and input-point count stay fixed. One
// global round is in flight, so queue payload does not grow with worker count.
// These are component budgets, not a strict Go heap cap: read-cache decoding,
// batch overshoot, per-worker serialization buffers and runtime overhead remain.
// tag-state-B exposes the existing dense global-code array amplification;
// local code is only an experimental arithmetic mapping, not a format proposal.
//
// Example (run serially with other performance experiments):
// go test ./tsdb -run '^$' -bench '^BenchmarkWALPartitionExperiment$' -benchtime=30x -count=3 -benchmem
func BenchmarkWALPartitionExperiment(b *testing.B) {
	const (
		tags          = 100000
		points        = 40000
		walBytes      = 16 << 20
		retainedBytes = 12 << 20
		queueSlots    = 8
	)
	for _, workload := range []string{"uniform", "hot90"} {
		for _, localCodes := range []bool{false, true} {
			mapping := "global"
			if localCodes {
				mapping = "local"
			}
			for _, partitions := range []int{1, 2, 4, 8} {
				b.Run(fmt.Sprintf("%s/%s/p%d", workload, mapping, partitions), func(b *testing.B) {
					b.StopTimer()
					root := b.TempDir()
					workers := make([]*walPartitionExperimentWorker, partitions)
					results := make(chan walPartitionExperimentResult, partitions)
					// Stop workers before closing their WAL files, including if
					// setup fails partway through constructing the partitions.
					defer func() {
						for _, worker := range workers {
							if worker != nil {
								close(worker.jobs)
							}
						}
						for _, worker := range workers {
							if worker != nil {
								<-worker.done
							}
						}
					}()
					var stateBytes, inputBytes int64
					maxWorkerPoints := 0
					for partition := range workers {
						dir := filepath.Join(root, fmt.Sprintf("p%d", partition))
						if err := os.Mkdir(dir, 0755); err != nil {
							b.Fatal(err)
						}
						file, err := NewWalFile(dir, 0, 0, WalConfig{
							MaxFileSize:        walBytes / int64(partitions),
							MaxFileNumber:      2,
							MaxBufferBatchSize: 4096 / partitions,
						})
						if err != nil {
							b.Fatal(err)
						}
						wal := file.(*walFile)
						b.Cleanup(func() {
							if err := wal.Close(); err != nil {
								b.Error(err)
							}
						})
						// Seed equal logical cardinality without allocating a full
						// historical input. No newly-created-tag cost is measured.
						for global := partition + 1; global <= tags; global += partitions {
							code := walPartitionExperimentCode(global, partitions, localCodes)
							wal.lastPoints.store(code, 0, variant.NewInt64(0))
						}
						stateBytes += int64(cap(wal.lastPoints.tagStates)) * int64(unsafe.Sizeof(walTagState{}))
						worker := newWALPartitionExperimentWorker(partition, partitions, tags, points, workload == "hot90", localCodes)
						worker.wal = wal
						worker.jobs = make(chan int, queueSlots/partitions)
						worker.done = make(chan struct{})
						worker.retainedBytes = retainedBytes / int64(partitions)
						workers[partition] = worker
						inputBytes += int64(cap(worker.points))*int64(unsafe.Sizeof(rawWritePoint{})) + int64(cap(worker.runs))*int64(unsafe.Sizeof(walDataRun{}))
						if len(worker.points) > maxWorkerPoints {
							maxWorkerPoints = len(worker.points)
						}
						go worker.run(results)
					}
					var peakCacheBytes int64
					b.ReportAllocs()
					b.ResetTimer()
					b.StartTimer()
					for round := 0; round < b.N; round++ {
						for _, worker := range workers {
							worker.jobs <- round
						}
						var roundCacheBytes int64
						var roundErr error
						for range workers {
							result := <-results
							roundCacheBytes += result.cacheBytes
							if result.err != nil && roundErr == nil {
								roundErr = result.err
							}
						}
						if roundErr != nil {
							b.Fatal(roundErr)
						}
						if roundCacheBytes > peakCacheBytes {
							peakCacheBytes = roundCacheBytes
						}
					}
					b.StopTimer()
					b.ReportMetric(float64(points), "points/op")
					b.ReportMetric(float64(b.N)*points/b.Elapsed().Seconds(), "points/s")
					b.ReportMetric(float64(stateBytes), "tag-state-B")
					b.ReportMetric(float64(inputBytes), "input-B")
					b.ReportMetric(float64(peakCacheBytes), "cache-peak-B")
					b.ReportMetric(float64(maxWorkerPoints)/points, "max-worker-share")
					b.ReportMetric(walBytes, "wal-budget-B")
					b.ReportMetric(queueSlots, "queue-slots")
				})
			}
		}
	}
}

type walPartitionExperimentWorker struct {
	wal           *walFile
	jobs          chan int
	done          chan struct{}
	partition     int
	partitions    int
	tagCount      int
	batchPoints   int
	hotPoints     int
	localCodes    bool
	retainedBytes int64
	points        []rawWritePoint
	runs          []walDataRun
}

type walPartitionExperimentResult struct {
	cacheBytes int64
	err        error
}

func walPartitionExperimentCode(global, partitions int, local bool) tagCode {
	if local {
		return tagCode((global-1)/partitions + 1)
	}
	return tagCode(global)
}

func newWALPartitionExperimentWorker(partition, partitions, tags, points int, hot, local bool) *walPartitionExperimentWorker {
	coldPoints, hotPoints := points, 0
	if hot {
		hotPoints = points * 9 / 10
		coldPoints -= hotPoints
	}
	count := coldPoints / partitions
	runCount := count
	if partition != 0 {
		hotPoints = 0
	} else if hotPoints != 0 {
		runCount++
	}
	w := &walPartitionExperimentWorker{
		partition: partition, partitions: partitions, tagCount: tags,
		batchPoints: points, hotPoints: hotPoints, localCodes: local,
		points: make([]rawWritePoint, count+hotPoints),
		runs:   make([]walDataRun, runCount),
	}
	runOffset := 0
	if hotPoints != 0 {
		w.runs[0] = walDataRun{Key: 1, Points: w.points[:hotPoints]}
		runOffset = 1
	}
	for i := 0; i < count; i++ {
		w.runs[runOffset+i].Points = w.points[hotPoints+i : hotPoints+i+1]
	}
	w.prepare(0)
	return w
}

// Inputs are reused, with one run per cold tag and a single run for the hot
// tag. Preparation is included in timing and has the same total point count
// at every partition count. Cold tags rotate through the full known tag set.
func (w *walPartitionExperimentWorker) prepare(round int) {
	for i := range w.points {
		ts := int64(round)*int64(w.batchPoints) + int64(i) + 1
		w.points[i] = rawWritePoint{timestamp: ts, value: variant.NewInt64(ts)}
	}
	runOffset, firstLocal := 0, 0
	if w.hotPoints != 0 {
		runOffset, firstLocal = 1, 1 // Tag 1 belongs only to the hot run.
	}
	coldRuns := len(w.runs) - runOffset
	available := w.tagCount/w.partitions - firstLocal
	for i := 0; i < coldRuns; i++ {
		local := (int64(round)*int64(coldRuns)+int64(i))%int64(available) + int64(firstLocal)
		global := int(local)*w.partitions + w.partition + 1
		w.runs[runOffset+i].Key = walPartitionExperimentCode(global, w.partitions, w.localCodes)
	}
}

func (w *walPartitionExperimentWorker) run(results chan<- walPartitionExperimentResult) {
	defer close(w.done)
	for round := range w.jobs {
		w.prepare(round)
		written, err := w.wal.WriteRuns(w.runs)
		if err == nil && written != len(w.points) {
			err = fmt.Errorf("partition %d: wrote %d of %d points", w.partition, written, len(w.points))
		}
		if err == nil {
			err = w.wal.FlushPending()
		}
		cacheBytes := walPartitionExperimentCacheBytes(w.wal)
		if err == nil {
			// Deliberate data sink: this experiment does not preserve full WALs.
			complete, _ := w.wal.completeFileState()
			w.wal.truncate(complete)
			if w.wal.spareReadBuffer != nil {
				w.wal.spareReadBuffer.resetForReuse(w.retainedBytes)
			}
		}
		results <- walPartitionExperimentResult{cacheBytes: cacheBytes, err: err}
	}
}

// Counts allocated capacities, including inactive/spare chunks. The metric is
// the sum of each worker's pre-drain sample, a conservative sampled aggregate,
// not a process heap peak. No query indexes are constructed in this experiment.
func walPartitionExperimentCacheBytes(w *walFile) int64 {
	bufferBytes := func(buffer *walReadBuffer) int64 {
		if buffer == nil {
			return 0
		}
		n := int64(unsafe.Sizeof(*buffer)) + int64(cap(buffer.chunks))*int64(unsafe.Sizeof(walReadChunk{}))
		for _, chunk := range buffer.chunks {
			n += int64(cap(chunk.keys))*int64(unsafe.Sizeof(tagCode(0))) + int64(cap(chunk.timestamps))*8 + int64(cap(chunk.values))*int64(unsafe.Sizeof(variant.Variant{}))
		}
		return n
	}
	n := bufferBytes(w.spareReadBuffer)
	for _, file := range w.walFiles {
		n += bufferBytes(file.readBuffer)
	}
	return n
}

func TestWALPartitionExperimentMappingAndStateBudget(t *testing.T) {
	const tags, points = 8000, 80
	for _, partitions := range []int{1, 2, 4, 8} {
		var globalBytes, localBytes int64
		for partition := 0; partition < partitions; partition++ {
			global, local := &walFile{}, &walFile{}
			for code := partition + 1; code <= tags; code += partitions {
				global.lastPoints.store(tagCode(code), 1, variant.NewInt64(1))
				local.lastPoints.store(walPartitionExperimentCode(code, partitions, true), 1, variant.NewInt64(1))
			}
			if global.lastPoints.tagStateCount != tags/partitions || local.lastPoints.tagStateCount != tags/partitions {
				t.Fatal("mapping changed logical tag cardinality")
			}
			globalBytes += int64(cap(global.lastPoints.tagStates)) * int64(unsafe.Sizeof(walTagState{}))
			localBytes += int64(cap(local.lastPoints.tagStates)) * int64(unsafe.Sizeof(walTagState{}))
		}
		// Report amplification instead of asserting it: a future production
		// state-layout optimization should not fail this experiment's test.
		t.Logf("p%d: global tag-state=%d B, local tag-state=%d B, ratio=%.2f", partitions, globalBytes, localBytes, float64(globalBytes)/float64(localBytes))
		for _, hot := range []bool{false, true} {
			for _, local := range []bool{false, true} {
				for round := 0; round < 3; round++ {
					total, hotCount := 0, 0
					for partition := 0; partition < partitions; partition++ {
						w := newWALPartitionExperimentWorker(partition, partitions, tags, points, hot, local)
						w.prepare(round)
						for _, run := range w.runs {
							global := int(run.Key)
							if local {
								global = (global-1)*partitions + partition + 1
							}
							if global < 1 || global > tags || (global-1)%partitions != partition {
								t.Fatalf("invalid route: p%d code=%d", partition, global)
							}
							for _, point := range run.Points {
								if point.timestamp <= int64(round*points) || point.timestamp > int64((round+1)*points) {
									t.Fatal("timestamp escaped round boundary")
								}
							}
							total += len(run.Points)
							if global == 1 {
								hotCount += len(run.Points)
							}
						}
					}
					if total != points || (hot && hotCount != points*9/10) {
						t.Fatalf("p%d hot=%v local=%v: points=%d hot points=%d", partitions, hot, local, total, hotCount)
					}
				}
			}
		}
	}
}
