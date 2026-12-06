package tsdbv2

import (
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"
)

// Run on an otherwise idle machine. The writer flushes at fixed sample
// boundaries. Two independent readers keep their scheduled arrival times,
// including time spent waiting behind earlier requests.
func TestStorageMixedLoad(t *testing.T) {
	if os.Getenv("QV2_AB") != "1" {
		t.Skip("set QV2_AB=1 to run the mixed storage load")
	}
	cases := []struct {
		name                                 string
		series, epochs, flushEvery, pps, qps int
	}{
		{"steady", 1000, 4096, 32, 450000, 480},
		{"cardinality", 100000, 16, 4, 1000000, 800},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pts := pollingFixture(tc.series, tc.epochs)
			dir := t.TempDir()
			opts := Options{PartitionInterval: 24 * time.Hour, FlushInterval: -1, MemtableBytes: 128 << 20, FloatPrecision: 2, Sync: Synced}
			db, err := Open(dir, opts)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = db.Close() })
			write := func(batch []Point) {
				t.Helper()
				for len(batch) > 0 {
					n := min(512, len(batch))
					if err := db.WriteBatch(batch[:n]); err != nil {
						t.Fatal(err)
					}
					batch = batch[n:]
				}
			}
			stride := tc.series * tc.flushEvery
			write(pts[:stride])
			if err := db.Flush(); err != nil {
				t.Fatal(err)
			}
			timed := len(pts) - stride
			start := time.Now().Add(5 * time.Millisecond)
			var reads [2][]mixedRead
			var readers sync.WaitGroup
			stop := make(chan struct{})
			defer func() { close(stop); readers.Wait() }()
			for kind := range 2 {
				readers.Add(1)
				go func() {
					defer readers.Done()
					for i := range timed * tc.qps / tc.pps {
						select {
						case <-stop:
							return
						default:
						}
						due := start.Add(time.Duration(i) * time.Second / time.Duration(tc.qps))
						time.Sleep(time.Until(due))
						p := pts[pollingHash(uint64(i+1))%uint64(stride)]
						began := time.Now()
						if kind == 0 {
							result, err := db.Query(p.Tag, p.Timestamp, p.Timestamp+int64(3*time.Second))
							if err != nil || len(result) == 0 || result[0].Tms != p.Timestamp {
								t.Errorf("scheduled range %s: %d rows, %v", p.Tag, len(result), err)
								return
							}
						} else {
							result, ok, err := db.QueryLatest(p.Tag)
							if err != nil || !ok || result.Tms < p.Timestamp {
								t.Errorf("scheduled latest %s: %v, %t, %v", p.Tag, result, ok, err)
								return
							}
						}
						reads[kind] = append(reads[kind], mixedRead{began.Sub(due), time.Since(began)})
					}
				}()
			}
			for offset := stride; offset < len(pts); {
				end := min(offset+stride, len(pts))
				for offset < end {
					due := start.Add(time.Duration(offset-stride) * time.Second / time.Duration(tc.pps))
					time.Sleep(time.Until(due))
					n := min(512, end-offset)
					write(pts[offset : offset+n])
					offset += n
				}
				if err := db.Flush(); err != nil {
					t.Fatal(err)
				}
			}
			pps := float64(timed) / time.Since(start).Seconds()
			readers.Wait()
			stats := db.Stats()
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			size, n := storageFootprint(t, dir)
			rangeTotal, rangeArrival, rangeCall := mixedReadReport(reads[0])
			latestTotal, latestArrival, latestCall := mixedReadReport(reads[1])
			result := struct {
				Points, Timed, Commits, Merges, Archives int
				PPS, BPerPoint                           float64
				Range, Latest                            mixedLatency
				RangeArrival, RangeCall                  mixedLatency
				LatestArrival, LatestCall                mixedLatency
			}{
				Points: len(pts), Timed: timed, Commits: stats.Commits, Merges: stats.Merges, Archives: n,
				PPS: pps, BPerPoint: float64(size) / float64(len(pts)),
				Range: rangeTotal, Latest: latestTotal, RangeArrival: rangeArrival, RangeCall: rangeCall,
				LatestArrival: latestArrival, LatestCall: latestCall,
			}
			data, err := json.Marshal(result)
			if err != nil {
				t.Fatal(err)
			}
			t.Logf("STORAGE_LOAD %s %s", tc.name, data)
		})
	}
}

func pollingHash(v uint64) uint64 {
	v += 0x9e3779b97f4a7c15
	v = (v ^ (v >> 30)) * 0xbf58476d1ce4e5b9
	v = (v ^ (v >> 27)) * 0x94d049bb133111eb
	return v ^ (v >> 31)
}

func pollingFixture(series, epochs int) []Point {
	tags := make([]string, series)
	for i := range tags {
		tags[i] = fmt.Sprintf("plant/sensor/%06d", i)
	}
	pts := make([]Point, 0, series*epochs)
	for epoch := range epochs {
		ts := (1704067200 + int64(epoch)) * int64(time.Second)
		for id, tag := range tags {
			step := (epoch + id%7) / (3 + id%8)
			v := float64(int(pollingHash(uint64(id))%10000)+step) / 100
			pts = append(pts, Point{tag, ts, v})
		}
	}
	return pts
}

type mixedLatency struct {
	N, Over5ms   int
	P99ms, Maxms float64
}

type mixedRead struct{ arrival, call time.Duration }

// Measure each request from its scheduled arrival as well as the delay
// before it entered the API and the time spent serving it.
func mixedReadReport(samples []mixedRead) (total, arrival, call mixedLatency) {
	endToEnd := make([]time.Duration, len(samples))
	beforeCall := make([]time.Duration, len(samples))
	inCall := make([]time.Duration, len(samples))
	for i, s := range samples {
		endToEnd[i], beforeCall[i], inCall[i] = s.arrival+s.call, s.arrival, s.call
	}
	return latencyReport(endToEnd), latencyReport(beforeCall), latencyReport(inCall)
}

func latencyReport(samples []time.Duration) mixedLatency {
	if len(samples) == 0 {
		return mixedLatency{}
	}
	slices.Sort(samples)
	limit, _ := slices.BinarySearch(samples, 5*time.Millisecond+1)
	n := len(samples)
	return mixedLatency{n, n - limit, float64(samples[(99*n+99)/100-1]) / 1e6, float64(samples[n-1]) / 1e6}
}

func storageFootprint(t testing.TB, dir string) (int64, int) {
	t.Helper()
	var size int64
	files := 0
	err := filepath.WalkDir(dir, func(path string, e fs.DirEntry, err error) error {
		if err != nil || e.IsDir() {
			return err
		}
		st, err := e.Info()
		if err != nil {
			return err
		}
		size += st.Size()
		if ext := filepath.Ext(path); ext == ".qvp" || ext == ".part" {
			files++
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return size, files
}
