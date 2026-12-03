package tsdb

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/mababaNiubi/variant"
)

// A query that spans several segment files must read each block from the
// segment its index entry belongs to. One query reuses a single fileReader
// across segments, and the index-driven path calls ReadAt without OpenReader;
// a reader still bound to the previous segment used to return duplicate,
// missing or foreign points (or panic on a garbage block header).
func TestQueryAcrossSegmentsReturnsEveryPointOnce(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Config{
		Path:           dir,
		MaxSegmentSize: 64, // one block per flush rotates the segment
		WalConfig:      WalConfig{MaxFileSize: 2048, MaxBufferBatchSize: 64},
	}, context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	if err := db.CreateTable(TableInfo{ColumnAttribute: ColumnAttribute{Name: "ms", Type: ColumnTypeInt}}); err != nil {
		t.Fatal(err)
	}

	base := int64(1_700_001_200_000_000_000)
	const (
		batches  = 8
		perBatch = 800
	)
	for b := 0; b < batches; b++ {
		batch := make([]TagPoint, 0, perBatch)
		for i := 0; i < perBatch; i++ {
			batch = append(batch, TagPoint{
				Tag:       "t",
				Timestamp: base + int64(b)*10_000_000 + int64(i),
				Value:     variant.NewInt64(int64(i)),
			})
		}
		if n, werr := db.WriteBatch("ms", batch); werr != nil || n != len(batch) {
			t.Fatalf("WriteBatch %d: n=%d err=%v", b, n, werr)
		}
		// Drive WAL rotation and the segment flush, then wait for the
		// visibility barrier to publish the batch.
		for k := 0; k < 50; k++ {
			if _, err := db.Write("ms", "kick", base+int64(b)*10_000_000+50_000+int64(k), variant.NewInt64(-1)); err != nil {
				t.Fatalf("kick: %v", err)
			}
		}
		time.Sleep(15 * time.Millisecond)
		if _, err := db.QueryAll("ms", "kick", base+500_000_000, base+500_000_000, nil); err != nil {
			t.Fatalf("barrier: %v", err)
		}
	}

	segs, err := filepath.Glob(filepath.Join(dir, "ms", "data", "*.tsb"))
	if err != nil {
		t.Fatal(err)
	}
	if len(segs) < 3 {
		t.Fatalf("probe setup: want at least 3 segments, got %d", len(segs))
	}

	check := func(label string, pts []Point) {
		t.Helper()
		want := batches * perBatch
		if len(pts) != want {
			t.Fatalf("%s: got %d points, want %d", label, len(pts), want)
		}
		seen := make(map[int64]int, want)
		for _, p := range pts {
			seen[p.Tms]++
			if seen[p.Tms] > 1 {
				t.Fatalf("%s: timestamp %d returned twice", label, p.Tms)
			}
			v, verr := p.V.AsInt64()
			if verr != nil {
				t.Fatalf("%s: timestamp %d value: %v", label, p.Tms, verr)
			}
			offset := p.Tms - base
			bucket, idx := offset/10_000_000, offset%10_000_000
			if bucket < 0 || bucket >= batches || idx != v {
				t.Fatalf("%s: timestamp %d carries value %d, want %d", label, p.Tms, v, idx)
			}
		}
	}

	pts, err := db.QueryAll("ms", "t", base-1, base+int64(batches)*10_000_000, nil)
	if err != nil {
		t.Fatalf("QueryAll across segments: %v", err)
	}
	check("QueryAll", pts)

	it, err := db.QueryIter(context.Background(), "ms", "t", base-1, base+int64(batches)*10_000_000, nil, nil)
	if err != nil {
		t.Fatalf("QueryIter: %v", err)
	}
	var streamed []Point
	for {
		p, ok, nerr := it.Next()
		if nerr != nil {
			it.Close()
			t.Fatalf("QueryIter across segments: %v", nerr)
		}
		if !ok {
			break
		}
		streamed = append(streamed, p)
	}
	it.Close()
	check("QueryIter", streamed)

	// Reopen: the same cross-segment read must survive a restart.
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db2, err := Open(Config{
		Path:           dir,
		MaxSegmentSize: 64,
		WalConfig:      WalConfig{MaxFileSize: 2048, MaxBufferBatchSize: 64},
	}, context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db2.Close() }()
	pts, err = db2.QueryAll("ms", "t", base-1, base+int64(batches)*10_000_000, nil)
	if err != nil {
		t.Fatalf("QueryAll after reopen: %v", err)
	}
	check("QueryAll after reopen", pts)
	_ = os.Environ
}
