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
		m.BeginBlock()
		for i := range tags {
			for ts := range 4 {
				m.Append(&tags[i], floatRow(int64(ts), float64(i)), false)
			}
		}
		m.Publish()
		for i := range tags {
			rows, _, _, _ := m.bufs.get(tags[i].ID).View()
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
			out := slices.Collect(m.Series())
			if len(out) != len(ids) {
				t.Fatalf("got %d series, want %d", len(out), len(ids))
			}
			for i, id := range ids {
				b := m.bufs.get(id)
				if b == nil || out[i] != b || b != buffers[id] || b.first[0] != floatRow(1, float64(id)) {
					t.Fatalf("ID %d at output position %d did not retain its original slot", id, i)
				}
			}
			if m.bufs.get(math.MaxUint32-1) != nil {
				t.Fatal("missing neighbor resolved to a live slot")
			}
			m.Settle()
			paged := m.Reserved() - m.writeAlloc -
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
				m.BeginBlock()
				for i := range tags {
					m.Append(&tags[i], floatRow(1, float64(i)), true)
				}
				m.Publish()
				m.Detach()
			}
		})
	}
}

func floatRow(ts int64, value float64) Row { return Row{TS: ts, Word: math.Float64bits(value)} }

func TestPromotionPublishReplay(t *testing.T) {
	for _, limit := range []int{0, 16} {
		live, replay := New(limit), New(limit)
		s := &Series{ID: math.MaxUint32}
		var held []Row
		var expected []Row
		for i := 0; i < MaxRuns+8; i++ {
			ts := int64(1000 - i)
			if i == 1 {
				ts = 1000
			}
			r := Row{TS: ts, Word: uint64(i) + 1}
			live.BeginBlock()
			live.Append(s, r, true)
			if i == 0 {
				live.AppendTexts([]string{"first"})
			}
			before, _, _, _, ok := live.Lookup(s.ID, true)
			if ok != (i > 0) || !slices.Equal(before, expected) {
				t.Fatalf("unpublished row at %d", i)
			}
			if i == 0 && len(live.Texts()) != 0 {
				t.Fatal("early text")
			}
			live.Publish()
			replay.Restore(s, ts, r.Word)
			expected = append(expected, r)
			rows, runs, unordered, dup, ok := live.Lookup(s.ID, true)
			rr, rs, ru, rd, _ := replay.Lookup(s.ID, false)
			if !ok || !slices.Equal(rows, expected) || len(rows) != cap(rows) || !slices.Equal(rows, rr) || !slices.Equal(runs, rs) || unordered != ru || dup != rd || unordered != (i >= 2) || dup != (i >= 1) {
				t.Fatalf("bad publish or replay at %d", i)
			}
			if i == 0 {
				held = rows
				if live.promoted != 0 || live.smallCapacity != 0 || live.Texts()[0] != "first" {
					t.Fatal("first row allocated extra state")
				}
			}
			if held[0] != expected[0] || cap(held) != 1 {
				t.Fatal("invalidated borrowed first row")
			}
			if i >= 2 && i <= MaxRuns+1 && len(runs) != i-1 {
				t.Fatalf("missing run %d", i)
			}
			if i > MaxRuns+1 && runs != nil {
				t.Fatal("run limit")
			}
		}
		if live.promoted != 1 || replay.promoted != 1 {
			t.Fatal("promotion count")
		}
		next := New(limit)
		next.block = math.MaxUint32
		next.BeginBlock()
		next.Append(s, Row{TS: 3}, true)
		next.Append(s, Row{TS: 1}, true)
		live.Detach()
		if len(next.Touched()) != 1 || s.cur.Load() != next.Touched()[0] {
			t.Fatal("lost next generation")
		}
		next.Publish()
		rows, runs, u, _, _ := next.Lookup(s.ID, true)
		if len(rows) != 2 || !u || !slices.Equal(runs, []int32{1}) {
			t.Fatal("same-block promotion")
		}
	}
}

func TestMixedExpansionReservation(t *testing.T) {
	// New slots, second-row blocks, overflow and first out-of-order runs can
	// all cross allocation boundaries within one ingest block.
	const limit = 16
	m := New(limit)
	tags := make([]Series, 2049)
	for i := range tags {
		tags[i].ID = uint32(i) * 100003
	}
	for step := range 10 {
		for start := 0; start < len(tags); start += 17 {
			m.BeginBlock()
			n := 0
			for i := start; i < min(start+17, len(tags)); i++ {
				if step < i%5 {
					continue
				}
				m.Append(&tags[i], Row{TS: int64(10 - step)}, true)
				n++
			}
			m.Publish()
			delta := m.Settle()
			bound := int64(n)*ReservationPerRow + int64(limit-1)*(SlotBytes+SmallBytes)
			if delta < 0 || delta > bound || m.CapacityBytes() > m.Reserved() {
				t.Fatalf("step=%d n=%d delta=%d bound=%d capacity=%d reserved=%d", step, n, delta, bound, m.CapacityBytes(), m.Reserved())
			}
		}
	}
}

func TestConcurrentPromotionAndLookup(t *testing.T) {
	m := New(0)
	s := &Series{ID: 9}
	m.BeginBlock()
	m.Append(s, Row{TS: 2, Word: 0}, true)
	m.Publish()
	ready, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		<-ready
		for i := 1; i < 512; i++ {
			m.BeginBlock()
			m.Append(s, Row{TS: int64(i % 7), Word: uint64(i)}, true)
			m.Publish()
		}
	}()
	close(ready)
	for {
		rows, runs, u, _, ok := m.Lookup(9, true)
		if !ok || len(rows) == 0 || len(rows) != cap(rows) || u != (len(rows) > 1) {
			t.Fatalf("invalid published prefix: n=%d unordered=%t", len(rows), u)
		}
		for _, idx := range runs {
			if idx < 1 || int(idx) >= len(rows) || rows[idx].TS >= rows[idx-1].TS {
				t.Fatal("invalid published run")
			}
		}
		for i, r := range rows {
			if r.Word != uint64(i) {
				t.Fatal("borrowed row modified")
			}
		}
		if len(rows) == 512 {
			break
		}
	}
	<-done
}

func TestCompactPrefixBoundaries(t *testing.T) {
	for _, limit := range []int{0, 1, 3, 16, 91, ChunkSlots} {
		m := New(limit)
		const count = 1025
		tags := make([]Series, count)
		m.BeginBlock()
		for i := range tags {
			tags[i].ID = uint32(i + 9)
			m.Append(&tags[i], Row{TS: 1, Word: uint64(i)}, true)
		}
		// Append charges the slot. The engine charges row bytes at the batch boundary.
		if m.promoted != 0 || m.bufs.pagedSeries != 0 || m.Bytes != 96*count {
			t.Fatalf("limit %d: early promotion, paging or seal drift", limit)
		}
		m.Publish()
		m.BeginBlock()
		for i := range tags {
			rows, _, _, _, ok := m.Lookup(tags[i].ID, true)
			if !ok || rows[0].Word != uint64(i) || tags[i].cur.Load() != nil {
				t.Fatalf("limit %d slot %d", limit, i)
			}
			m.Append(&tags[i], Row{TS: 0, Word: uint64(i)}, true)
		}
		// A failed WAL block must leave every old prefix readable, even with new sparse IDs.
		m.Append(&Series{ID: 1}, Row{}, true)
		m.Append(&Series{ID: math.MaxUint32}, Row{}, true)
		for i := range tags {
			rows, _, u, _, ok := m.Lookup(tags[i].ID, true)
			if !ok || len(rows) != 1 || u || rows[0].TS != 1 {
				t.Fatal("partial publication")
			}
		}
		if _, _, _, _, ok := m.Lookup(1, true); ok {
			t.Fatal("early sparse publication")
		}
		m.Publish()
		var last uint32
		n := 0
		for b := range m.Series() {
			id := b.Identity().ID
			if id <= last {
				t.Fatal("unordered flush")
			}
			if n > 0 && n <= count {
				rows, _, u, _, _ := m.Lookup(id, false)
				if len(rows) != 2 || !u || rows[1].Word != uint64(n-1) {
					t.Fatal("bad promotion")
				}
			}
			last = id
			n++
		}
		if n != count+2 {
			t.Fatal(n)
		}
	}
}
