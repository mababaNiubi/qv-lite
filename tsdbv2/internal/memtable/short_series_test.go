package memtable

import (
	"math"
	"slices"
	"testing"
	"unsafe"
)

func TestShortSeriesBufferAllocations(t *testing.T) {
	const n = 4096
	tags := make([]Series, n)
	for i := range tags {
		tags[i].ID = uint32(i) * 100003 // sparse IDs must cost as little as dense IDs
	}
	allocs := testing.AllocsPerRun(3, func() {
		m := New(0)
		for i := range tags {
			b := m.buffer(&tags[i], false)
			for ts := range 4 {
				b.wrows = append(b.wrows, floatRow(int64(ts), float64(i)))
			}
		}
		for i := range tags {
			rows := m.bufs.get(tags[i].ID).wrows
			if len(rows) != 4 || rows[0].Float64() != float64(i) || rows[3] != (floatRow(3, float64(i))) {
				t.Fatalf("series %d shares or lost its initial rows: %v", i, rows)
			}
		}
	})
	if allocs > n/4 {
		t.Fatalf("allocating four rows for %d series used %.0f allocations", n, allocs)
	}
	t.Logf("%d short series, %.0f allocations", n, allocs)
}

func TestMemtableSeriesLookup(t *testing.T) {
	for _, ids := range [][]uint32{
		{12, 13, 14, 7, 16, 15, 0, math.MaxUint32},
		{math.MaxUint32 - 1, math.MaxUint32, 0, 1, 19},
	} {
		m := New(0)
		for _, id := range ids {
			m.RestoreFloat(&Series{ID: id}, 1, float64(id))
		}
		for _, id := range ids {
			rows, _, _, _, ok := m.Lookup(id, true)
			if !ok || len(rows) != 1 || rows[0] != (floatRow(1, float64(id))) {
				t.Fatalf("series %d after inserting %v: %v", id, ids, rows)
			}
		}
		for _, absent := range []uint32{2, 8, 17, 18} {
			if _, _, _, _, ok := m.Lookup(absent, true); ok {
				t.Fatalf("found missing series %d after inserting %v", absent, ids)
			}
		}
	}
}

func TestMemtablePagedSeries(t *testing.T) {
	for _, tc := range []struct {
		name            string
		ids             []uint32
		pages, expanded int64
	}{
		{"ascending sparse", []uint32{12, 13, 17, 22, 41, math.MaxUint32}, 3, 1},
		{"wrapped fills partial page", []uint32{19, 20, 21, 16, 17, 18, 22, 23, 64, 65, 128, 200, math.MaxUint32, math.MaxUint32 - 2, 0, 1}, 6, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := New(ChunkSlots)
			buffers := make(map[uint32]*Buffer, len(tc.ids))
			for _, id := range tc.ids {
				m.RestoreFloat(&Series{ID: id}, 1, float64(id))
				buffers[id] = m.bufs.get(id)
			}
			ids := slices.Clone(tc.ids)
			slices.Sort(ids)
			out := m.Series()
			if len(out) != len(ids) {
				t.Fatalf("got %d series, want %d", len(out), len(ids))
			}
			for i, id := range ids {
				b := m.bufs.get(id)
				if b == nil || out[i] != b || b != buffers[id] || b.wrows[0] != floatRow(1, float64(id)) {
					t.Fatalf("ID %d at output position %d did not retain its original slot", id, i)
				}
			}
			if m.bufs.get(math.MaxUint32-1) != nil {
				t.Fatal("missing neighbor resolved to a live slot")
			}
			m.Settle()
			paged := m.Reserved() - m.writeAlloc - int64(len(m.bufs.dense))*bufferDenseBytes -
				int64(len(m.bufs.chunks))*bufferChunkBytes
			want := tc.pages*bufferSparseBytes + tc.expanded*8*int64(unsafe.Sizeof((*Buffer)(nil)))
			if paged != want {
				t.Fatalf("paged index charged %d B, want %d B", paged, want)
			}
		})
	}
}

func BenchmarkMemtableShortSeries(b *testing.B) {
	for _, shape := range []struct {
		name string
		step uint32
	}{{"dense", 1}, {"sparse", 100003}} {
		b.Run(shape.name, func(b *testing.B) {
			tags := make([]Series, 100000)
			for i := range tags {
				tags[i].ID = 1024 + uint32(i)*shape.step
			}
			b.ReportAllocs()
			for b.Loop() {
				m := New(0)
				for i := range tags {
					buf := m.buffer(&tags[i], true)
					buf.wrows = append(buf.wrows, floatRow(1, float64(i)))
				}
				m.Detach()
			}
		})
	}
}

func floatRow(ts int64, value float64) Row { return Row{TS: ts, Word: math.Float64bits(value)} }
