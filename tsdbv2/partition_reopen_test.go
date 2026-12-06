package tsdbv2

import (
	"errors"
	"slices"
	"testing"
	"time"
)

func TestReopenChecksPartitionTimeBounds(t *testing.T) {
	for _, tc := range []struct {
		name       string
		was, other time.Duration
		first, end int64
	}{
		{"lower bound changes partition", 10, 12, 10, 18},
		{"upper bound changes partition", 20, 10, 0, 15},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			opts := Options{PartitionInterval: tc.was, FlushInterval: -1}
			db, err := Open(dir, opts)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = db.Close() })
			if err := db.WriteBatch([]Point{{"gauge", tc.first, 1}, {"gauge", tc.end, 2}}); err != nil {
				t.Fatal(err)
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			other := opts
			other.PartitionInterval = tc.other
			if wrong, err := Open(dir, other); err == nil {
				t.Cleanup(func() { _ = wrong.Close() })
				first, _ := wrong.Query("gauge", tc.first, tc.first)
				last, _ := wrong.Query("gauge", tc.end, tc.end)
				t.Fatalf("opened incompatible partitions: exact queries returned %v and %v", first, last)
			} else if !errors.Is(err, ErrPartitionInterval) {
				t.Fatalf("incompatible interval: %v", err)
			}
			reopened, err := Open(dir, opts)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = reopened.Close() })
			rows, err := reopened.Query("gauge", tc.first, tc.end)
			if err != nil || !slices.Equal(rows, []Sample{{tc.first, 1}, {tc.end, 2}}) || reopened.DamagedParts() != 0 {
				t.Fatalf("reopened with original interval: %v, %v, damaged=%d", rows, err, reopened.DamagedParts())
			}
		})
	}
}
