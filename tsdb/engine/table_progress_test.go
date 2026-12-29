package engine

import (
	"math"
	"sync"
	"testing"
	"time"
)

func TestWriteProgressRecovery(t *testing.T) {
	dir := t.TempDir()
	opts := Options{ingestBlockRows: 4, WriteBufferBytes: 8 << 20, FlushInterval: -1}
	tb, err := openTestTable(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer tb.abandon()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	_, err = tb.PrepareTags([]string{"skip", "x"})
	check(err)
	special := math.Float64frombits(0x7ff8000000000042)
	batch := []Point{{"x", testBase + 2, 1}, {"x", testBase, 0}, {"x", testBase + 1, special}, {"x", testBase, math.Copysign(0, -1)}}
	check(tb.WriteBatch(batch))
	check(tb.Sync())
	check(tb.WriteBatch(batch))
	check(tb.Sync())
	p := tb.Stats().Write
	if p.WALSyncedLSN == 0 || p.CheckpointLSN != 0 || p.AcceptedRows != 8 || p.PublishedRows != 8 || p.PublishedBatches != 2 || p.UnpublishedRows != 0 || p.UncommittedRows != 8 {
		t.Fatal(p)
	}
	tb.abandon()
	tb, err = openTestTable(dir, opts)
	check(err)
	defer tb.Close()
	verify := func() {
		got, e := tb.Query("x", 0, math.MaxInt64)
		check(e)
		if len(got) != 3 || math.Float64bits(got[0].V) != 1<<63 || math.Float64bits(got[1].V) != math.Float64bits(special) || got[2].V != 1 {
			t.Fatal(got)
		}
	}
	verify()
	check(tb.WriteBatch(batch))
	check(tb.Flush())
	verify()
	p = tb.Stats().Write
	if p.CheckpointLSN == 0 || p.WALSyncedLSN < p.CheckpointLSN || p.AcceptedRows != 4 || p.CommittedRows != 4 || p.UncommittedRows != 0 || p.AcceptedBatches != 1 {
		t.Fatal(p)
	}
}

func TestWriteProgressConcurrent(t *testing.T) {
	tb, err := openTestTable(t.TempDir(), Options{ingestBlockRows: 64, maxParts: 2, WriteBufferBytes: 8 << 20, FlushInterval: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer tb.Close()
	if _, err := tb.PrepareTags([]string{"a", "b"}); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	defer wg.Wait()
	for _, tag := range []string{"a", "b"} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			pts := make([]Point, 64)
			for k := 0; k < 40; k++ {
				for i := range pts {
					pts[i] = Point{tag, testBase + int64(k*64+i), float64(i)}
				}
				if e := tb.WriteBatch(pts); e != nil {
					t.Error(e)
					return
				}
				if k%10 == 0 {
					if e := tb.Flush(); e != nil {
						t.Error(e)
						return
					}
				}
			}
		}()
	}
	for i := 0; i < 100; i++ {
		p := tb.Stats().Write
		if p.CommittedRows > p.PublishedRows || p.PublishedRows > p.AcceptedRows {
			t.Fatal(p)
		}
		if _, _, e := tb.QueryLatest("a"); e != nil {
			t.Fatal(e)
		}
	}
	wg.Wait()
	if err = tb.Flush(); err != nil {
		t.Fatal(err)
	}
	waitAsyncMerges(t, tb, 10*time.Second)
	p := tb.Stats().Write
	if p.MergeInputRows == 0 || p.MergeOutputRows == 0 || p.CommittedRows != 5120 || p.UnpublishedRows != 0 || p.UncommittedRows != 0 || p.MergeReencodedRows > p.MergeOutputRows {
		t.Fatal(p)
	}
	for _, tag := range []string{"a", "b"} {
		got, e := tb.Query(tag, 0, math.MaxInt64)
		if e != nil || len(got) != 2560 {
			t.Fatal(len(got), e)
		}
		for i, v := range got {
			if v.Tms != testBase+int64(i) || v.V != float64(i%64) {
				t.Fatal(i, v)
			}
		}
	}
}
