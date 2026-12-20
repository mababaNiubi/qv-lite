package engine

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"testing"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/columncodec"
	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp"
)

// Read the QVC bytes produced by Flush and by merge with the columncodec
// decoder, independently of the DB's query path.
func TestQVCMatchesCommittedFloatValues(t *testing.T) {
	for _, precision := range []int{0, 2} {
		t.Run(fmt.Sprintf("precision%d", precision), func(t *testing.T) {
			dir := t.TempDir()
			opts := Options{FloatPrecision: precision, FlushInterval: -1, MaxParts: 1}
			db, err := openTestTable(dir, opts)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { db.Close() })
			special := []float64{0, math.Copysign(0, -1), math.Float64frombits(0x7ff8000000000042), math.Inf(-1)}
			points := make([]Point, qvp.MergeGroupRows)
			for i := range points {
				v := float64(i-1000) / 1000
				if i < len(special) {
					v = special[i]
				}
				points[i] = Point{"sensor", int64(i), v}
			}
			if err := db.WriteBatch(points); err != nil {
				t.Fatal(err)
			}
			visible, err := db.Query("sensor", 0, int64(len(points)-1))
			if err != nil || len(visible) != len(points) {
				t.Fatalf("visible rows: %d, error %v", len(visible), err)
			}
			words := make([]uint64, len(visible))
			for i, row := range visible {
				words[i] = math.Float64bits(row.V)
			}
			checkPayload := func() {
				t.Helper()
				if err := db.Flush(); err != nil {
					t.Fatal(err)
				}
				parts := db.view.current.Load().parts
				if len(parts) != 1 {
					t.Fatalf("expected one extent, got %d", len(parts))
				}
				p := parts[0]
				var stored []uint64
				var b readBuf
				for i := 0; i < p.dir.N; i++ {
					g := groupAt(&p.dir, i)
					raw, err := p.frame(int(g.frame), &b)
					if err != nil {
						t.Fatal(err)
					}
					group, err := qvp.OpenGroup(raw[g.off : g.off+g.rawLen])
					if err != nil {
						t.Fatal(err)
					}
					for group.More() {
						run, err := group.Next()
						if err != nil {
							t.Fatal(err)
						}
						col, err := columncodec.DecodeRows(run.Values, run.Rows)
						if err != nil || col.Kind != columncodec.Float64 || col.Valid != nil {
							t.Fatalf("invalid QVC column: %v", err)
						}
						stored = append(stored, col.Words...)
					}
				}
				if !slices.Equal(stored, words) {
					t.Fatal("on-disk QVC differs from accepted float64 bits")
				}
			}
			checkPayload()
			if err := db.Write("sensor", 10, 51.25); err != nil {
				t.Fatal(err)
			}
			words[10] = math.Float64bits(51.25)
			checkPayload()
			if db.Stats().Merges != 1 {
				t.Fatal("expected the second flush to merge the two parts")
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			reopened, err := openTestTable(dir, opts)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { reopened.Close() })
			rows, err := reopened.Query("sensor", 0, int64(len(points)-1))
			if err != nil || len(rows) != len(points) {
				t.Fatalf("read original part: %d rows, error %v", len(rows), err)
			}
			for i, row := range rows {
				if row.Tms != int64(i) || math.Float64bits(row.V) != words[i] {
					t.Fatalf("reopened row %d: %v", i, row)
				}
			}
			last, ok, err := reopened.QueryLatest("sensor")
			if err != nil || !ok || last.Tms != int64(len(rows)-1) || math.Float64bits(last.V) != words[len(rows)-1] {
				t.Fatalf("reopened latest: %v, %t, %v", last, ok, err)
			}
		})
	}
}

func TestQVCEncodeFailureKeepsWALRecoverable(t *testing.T) {
	dir := t.TempDir()
	opts := Options{FlushInterval: -1}
	db, err := openTestTable(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	db.parts.valueOptions.TileRows = -1 // make the real encoder reject this flush
	if err := db.Write("sensor", 10, 3.75); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); !errors.Is(err, columncodec.ErrColumn) {
		t.Fatalf("flush error %v, want columncodec.ErrColumn", err)
	}
	if db.PartCount() != 0 || db.man.currentWatermark() != 0 {
		t.Fatal("failed encoding published a part or advanced the WAL checkpoint")
	}
	db.abandon()
	reopened, err := openTestTable(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { reopened.Close() })
	if err := reopened.Flush(); err != nil {
		t.Fatal(err)
	}
	got, ok, err := reopened.QueryLatest("sensor")
	if err != nil || !ok || got != (Sample{Tms: 10, V: 3.75}) {
		t.Fatalf("WAL recovery after encoding failure: %v, %t, %v", got, ok, err)
	}
}

func TestQVCRejectsMismatchedValueColumns(t *testing.T) {
	for _, input := range []columncodec.Column{
		{Kind: columncodec.Int64, Words: []uint64{5}},
		{Kind: columncodec.Float64, Words: []uint64{5}, Valid: []byte{0}},
		{Kind: columncodec.Float64, Words: []uint64{5, 6}},
	} {
		payload, err := columncodec.Encode(input, columncodec.Options{})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := qvp.DecodeValueColumn(payload, 1, nil); !errors.Is(err, errCorrupt) {
			t.Fatalf("accepted a mismatched column: %+v, error %v", input, err)
		}
	}
}
