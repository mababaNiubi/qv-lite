package tsdbv2

import (
	"encoding/binary"
	"os"
	"testing"
	"time"
)

// TestPartReadParts splits part.read for a dense series into what it does,
// on the hit frame's bytes read once so that the split does not depend on
// the file: the directory lookup, decoding the hit row group with the
// series filter, appending the rows of the window to a slice, and the
// whole read. A query for one second of a series with a million rows
// returns a thousand rows. Enable with QV2_AB=1.
func TestPartReadParts(t *testing.T) {
	if os.Getenv("QV2_AB") == "" {
		t.Skip("set QV2_AB=1 to run")
	}
	pts := abWorkload(1, 1_000_000, 0, false)
	db, err := Open(t.TempDir(), Options{FlushInterval: -1, FloatPrecision: 2})
	if err != nil {
		t.Fatal(err)
	}
	batch := make([]Point, 0, 256)
	for start := 0; start+256 <= len(pts); start += 256 {
		batch = batch[:0]
		for _, p := range pts[start : start+256] {
			batch = append(batch, Point{Tag: abTags[p.tagIdx], Timestamp: p.ts, Value: p.val})
		}
		if err := db.WriteBatch(batch); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	snap := db.acquire()
	p := snap.parts[0]
	sid := db.cat.resolve(abTags[0]).id
	qs := abBase + 500_000*int64(time.Millisecond)
	start, end := qs, qs+int64(time.Second)
	hits := p.hits(sid, start, end, nil)
	var rb readBuf
	raw, _ := p.frame(int(hits[0].frame), &rb)
	group := raw[hits[0].off : hits[0].off+hits[0].rawLen]
	t.Logf("%d groups in the directory, %d frames; the query hits %d group(s), in frame %d (%d bytes raw); the hit group is %d bytes",
		p.dir.n, len(p.foff), len(hits), hits[0].frame, len(raw), len(group))
	const runs = 500
	per := func(f func()) float64 {
		best := 1e18
		for r := 0; r < 5; r++ {
			t0 := monotonicNanos()
			for i := 0; i < runs; i++ {
				f()
			}
			best = min(best, float64(sinceNanos(t0))/runs)
		}
		return best / 1e3
	}
	var scratch scratchRows
	decoded := 0
	t.Logf("us, best of 5 x %d:", runs)
	t.Logf("  decodeGroup, filtered to the series, counting rows      %7.1f", per(func() {
		_ = decodeGroup(group, true, sid, func(_ uint32, ts []int64, _ []float64) { decoded = len(ts) }, &scratch)
	}))
	samples := make([]Sample, 0, 4096+16)
	t.Logf("  the same, appending the window to a slice              %7.1f", per(func() {
		samples = samples[:0]
		_ = decodeGroup(group, true, sid, func(_ uint32, ts []int64, val []float64) {
			for r := range ts {
				if ts[r] >= start && ts[r] <= end {
					samples = append(samples, Sample{Tms: ts[r], V: val[r]})
				}
			}
		}, &scratch)
	}))
	// The group's first run, decoded one block at a time: the group is
	// [base varint | rows | runs | tabLen | vecsLen | run table | vectors | values]
	// and the first run's entry in the table is [sid delta | rows | voff | vlen | aoff | alen].
	base, k := binary.Varint(group)
	g := group[k:]
	var head [4]uint64
	for i := range head {
		v, n := binary.Uvarint(g)
		g = g[n:]
		head[i] = v
	}
	tab, rest := g[:head[2]], g[head[2]:]
	vecs, vals := rest[:head[3]], rest[head[3]:]
	_, n := binary.Varint(tab)
	tab = tab[n:]
	var f [5]uint64
	for i := range f {
		v, m := binary.Uvarint(tab)
		tab = tab[m:]
		f[i] = v
	}
	t.Logf("  decodeTimeBlock of that run (%d rows)                   %7.1f", f[0], per(func() {
		scratch.ts, _, _ = decodeTimeBlock(vecs[f[1]:f[1]+f[2]], base, scratch.ts[:0])
	}))
	t.Logf("  decodeFloatBlock of that run                           %7.1f", per(func() {
		scratch.val, _, _ = decodeFloatBlock(vals[f[3]:f[3]+f[4]], int(f[0]), scratch.val[:0])
	}))
	t.Logf("  the whole part.read                                    %7.1f  (%d rows returned, %d decoded in the group)", per(func() {
		samples, _ = p.read(sid, start, end, samples[:0], &rb)
	}), len(samples), decoded)
	db.release(snap)
	db.abandon()
}
