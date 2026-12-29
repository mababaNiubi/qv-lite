package engine

import (
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"testing"
)

// The oracle stores only the last value offered for each (tag, time).
// It shares no indexing, merge, retention or decoding logic with the DB.
type seriesOracle map[string]map[int64]float64

func (m seriesOracle) apply(batch []Point, precision int) {
	for _, p := range batch {
		if m[p.Tag] == nil {
			m[p.Tag] = make(map[int64]float64)
		}
		v := p.Value
		if precision == 2 {
			v = math.Round(v*100) / 100 // generated inputs are exact eighths
		}
		m[p.Tag][p.Timestamp] = v
	}
}

func (m seriesOracle) expire(cutoff int64) {
	for _, values := range m {
		for ts := range values {
			if ts < cutoff {
				delete(values, ts)
			}
		}
	}
}

func (m seriesOracle) verify(t *testing.T, db *Table, tags []string, cutoff int64, stage string) {
	t.Helper()
	windows := [][2]int64{{math.MinInt64, math.MaxInt64}, {-5, -1}, {cutoff - 1, cutoff},
		{31, 32}, {39, 38}, {math.MaxInt64 - 1, math.MaxInt64}}
	for _, tag := range tags {
		values, known := m[tag]
		times := make([]int64, 0, len(values))
		for ts := range values {
			times = append(times, ts)
		}
		slices.Sort(times)
		for _, w := range windows {
			rows, err := db.Query(tag, w[0], w[1])
			if !known && errors.Is(err, ErrTagNotFound) {
				continue
			}
			if err != nil || !known {
				t.Fatalf("%s range %q %v: known=%t, error %v", stage, tag, w, known, err)
			}
			var expected []Sample
			for _, ts := range times {
				if w[0] <= ts && ts <= w[1] {
					expected = append(expected, Sample{ts, values[ts]})
				}
			}
			if !slices.Equal(rows, expected) {
				t.Fatalf("%s range %q %v: got %v, want %v", stage, tag, w, rows, expected)
			}
		}
		last, ok, err := db.QueryLatest(tag)
		if !known && errors.Is(err, ErrTagNotFound) {
			continue
		}
		if err != nil || !known || ok != (len(times) > 0) {
			t.Fatalf("%s latest %q: %v, %t, %v, model has %d timestamps", stage, tag, last, ok, err, len(times))
		}
		if ok {
			ts := times[len(times)-1]
			if last != (Sample{ts, values[ts]}) {
				t.Fatalf("%s latest %q: got %v, want %d %v", stage, tag, last, ts, values[ts])
			}
		}
	}
}

func TestSeriesLifecycleModel(t *testing.T) {
	for _, seed := range []uint64{11, 207, 9901} {
		for _, precision := range []int{0, 2} {
			t.Run(fmt.Sprintf("seed%d/precision%d", seed, precision), func(t *testing.T) {
				runSeriesLifecycle(t, seed, precision)
			})
		}
	}
}

func lifecycleBatch(rng *rand.Rand, round int, tags []string, cutoff int64) []Point {
	widths := [...]int{1, 16, 17, 256, 513, 2049}
	batch := make([]Point, widths[round%len(widths)])
	for i := range batch {
		tag := tags[rng.IntN(min(len(tags), 2+round/3))]
		ts := cutoff + int64(rng.IntN(96))
		if i%19 == 0 {
			ts = math.MaxInt64 - int64(i%3)
		}
		if i > 0 && i%5 == 0 {
			tag, ts = batch[i-1].Tag, batch[i-1].Timestamp
		}
		batch[i] = Point{tag, ts, float64(rng.IntN(20001)-10000) / 8}
	}
	return batch
}

func runSeriesLifecycle(t *testing.T, seed uint64, precision int) {
	t.Helper()
	rng := rand.New(rand.NewPCG(seed, 17))
	dir := t.TempDir()
	opts := Options{PartitionInterval: 32, FlushInterval: -1, ingestBlockRows: 16, maxParts: 2,
		FloatPrecision: precision, Sync: SyncBuffered, FrameCacheBytes: -1}
	if precision == 2 {
		opts.Sync, opts.FrameCacheBytes = Synced, 0
		opts.CompressWorkers = 2
	}
	open := func() *Table {
		db, err := openTestTable(dir, opts)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		return db
	}
	db := open()
	model := seriesOracle{}
	tags := []string{"", "CPU", "cpu", "站点/压力", "sparse", "new.after.reopen"}
	checked := append(slices.Clone(tags), "rejected")
	var cutoff int64
	if err := db.WriteBatch([]Point{{"rejected", 0, 1}, {"CPU", -1, 2}}); !errors.Is(err, ErrNegativeTime) {
		t.Fatalf("invalid batch: %v", err)
	}
	model.verify(t, db, checked, cutoff, "empty")
	for round := range 24 {
		batch := lifecycleBatch(rng, round, tags, cutoff)
		if len(batch) == 1 {
			if err := db.Write(batch[0].Tag, batch[0].Timestamp, batch[0].Value); err != nil {
				t.Fatal(err)
			}
		} else if err := db.WriteBatch(batch); err != nil {
			t.Fatal(err)
		}
		model.apply(batch, precision)
		stage := fmt.Sprintf("round %d", round)
		model.verify(t, db, checked, cutoff, stage+" admitted")
		switch round % 6 {
		case 0, 3, 5:
			if err := db.Flush(); err != nil {
				t.Fatal(err)
			}
		case 1:
			if err := db.Sync(); err != nil {
				t.Fatal(err)
			}
			db.abandon()
			db = open()
		case 2:
			cutoff += 11
			if _, err := db.Expire(cutoff); err != nil {
				t.Fatal(err)
			}
			model.expire(cutoff)
			bad := []Point{{"rejected", cutoff, 1}, {"CPU", cutoff - 1, 2}}
			if err := db.WriteBatch(bad); !errors.Is(err, ErrExpired) {
				t.Fatalf("%s partially expired batch: %v", stage, err)
			}
		case 4:
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			db = open()
		}
		model.verify(t, db, checked, cutoff, stage+" after transition")
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	model.verify(t, open(), checked, cutoff, "final reopen")
}
