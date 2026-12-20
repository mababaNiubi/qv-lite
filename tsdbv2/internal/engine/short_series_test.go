package engine

import (
	"strconv"
	"testing"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/columncodec"
)

// A shorter QVC can make the combined frame larger. Compare persisted
// extent bytes after flushing the same short runs with both value encoders.
func TestShortSeriesFrameSize(t *testing.T) {
	for _, rows := range []int{4, 32} {
		t.Run(strconv.Itoa(rows), func(t *testing.T) {
			points := pollingFixture(4096, rows)
			extentSize := func(strategy columncodec.Strategy) int64 {
				t.Helper()
				db, err := openTestTable(t.TempDir(), Options{FloatPrecision: 2, FlushInterval: -1, MemtableBytes: 64 << 20})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = db.Close() })
				db.parts.valueOptions.Strategy = strategy
				for start := 0; start < len(points); start += 512 {
					if err := db.WriteBatch(points[start:min(start+512, len(points))]); err != nil {
						t.Fatal(err)
					}
				}
				if err := db.Flush(); err != nil {
					t.Fatal(err)
				}
				parts := db.view.current.Load().parts
				if len(parts) != 1 {
					t.Fatalf("expected one extent, got %d", len(parts))
				}
				return parts[0].size
			}
			auto := extentSize(columncodec.Auto)
			framed := extentSize(columncodec.FrameTicks)
			if framed >= auto {
				t.Fatalf("%d-row runs expanded the archive: framed %d bytes, Auto %d", rows, framed, auto)
			}
		})
	}
}
