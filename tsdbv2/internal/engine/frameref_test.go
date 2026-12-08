package engine

import (
	"encoding/binary"
	"math"
	"math/rand/v2"
	"testing"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/wal"
)

// frameBuilderRef is the frame builder as it was before the varints were
// laid out by hand: every column was appended through encoding/binary. It
// is the reference the hand-written encoder must agree with byte for byte,
// and its partner in the benchmark.
type frameBuilderRef struct {
	sid, time, vals, raw []byte
	mask                 []uint64
	base                 int64
	rows, raws, timed    int
	prev                 uint32
	hasScaled, hasRaw    bool
}

func (f *frameBuilderRef) reset(base int64, rows int) {
	f.sid, f.time, f.vals, f.raw = f.sid[:0], f.time[:0], f.vals[:0], f.raw[:0]
	words := (rows + 63) >> 6
	if cap(f.mask) < words {
		f.mask = make([]uint64, words)
	}
	f.mask = f.mask[:words]
	clear(f.mask)
	f.base, f.rows, f.raws, f.timed = base, 0, 0, 0
	f.prev, f.hasScaled, f.hasRaw = 0, false, false
}

func (f *frameBuilderRef) add(sid uint32, ts int64, scaled bool, n int64, v float64) {
	f.sid = binary.AppendVarint(f.sid, int64(sid)-int64(f.prev))
	f.prev = sid
	d := ts - f.base
	f.time = binary.AppendVarint(f.time, d)
	if d != 0 {
		f.timed++
	}
	if scaled {
		f.hasScaled = true
		f.vals = binary.AppendVarint(f.vals, n)
	} else {
		f.hasRaw = true
		f.mask[f.rows>>6] |= 1 << (f.rows & 63)
		f.raw = binary.LittleEndian.AppendUint64(f.raw, math.Float64bits(v))
		f.raws++
	}
	f.rows++
}

func (f *frameBuilderRef) finish(dst []byte, seq uint64, scale int) []byte {
	var flags byte
	if f.timed == 0 {
		flags |= colTimeSame
	}
	if f.hasScaled {
		flags |= colScaled
	}
	if f.hasRaw {
		flags |= colRaw
	}
	dst = append(dst, 0, 0, 0, 0, 0, 0, 0, 0, walFrameColumns, 0, 0, 0, 0, 0, 0, 0, 0)
	binary.LittleEndian.PutUint64(dst[9:], seq)
	dst = binary.AppendVarint(dst, f.base)
	dst = binary.AppendUvarint(dst, uint64(f.rows))
	dst = append(dst, flags)
	if f.hasScaled {
		dst = append(dst, byte(scale))
	}
	dst = append(dst, f.sid...)
	if flags&colTimeSame == 0 {
		dst = append(dst, f.time...)
	}
	if f.hasScaled && f.hasRaw {
		for _, w := range f.mask {
			dst = binary.LittleEndian.AppendUint64(dst, w)
		}
	}
	dst = append(dst, f.vals...)
	dst = append(dst, f.raw...)
	binary.LittleEndian.PutUint32(dst[0:], uint32(len(dst)-8))
	binary.LittleEndian.PutUint32(dst[4:], crc32c(dst[8:]))
	return dst
}

// TestFrameBuilderMatchesRef encodes random batches of every shape with the
// hand-written encoder and with the one built on encoding/binary, and wants
// the same bytes. The builders are reused from batch to batch with sizes
// that go up and down, so the buffers' growth is covered too.
func TestFrameBuilderMatchesRef(t *testing.T) {
	rng := rand.New(rand.NewPCG(2026, 12))
	odd := []float64{math.NaN(), math.Inf(1), math.Inf(-1), math.Copysign(0, -1), 1e300, 1e-300,
		float64(maxScaled) / 100, -float64(maxScaled) / 100, 0.1 + 0.2, 123.456, -0.001, 0}
	var got, want []byte
	var scratch scratchRows
	// One pair of builders for every batch, so their buffers grow and are
	// reused the way the worker's are.
	var f frameBuilder
	var r frameBuilderRef
	for trial := 0; trial < 3000; trial++ {
		scale := rng.IntN(maxScale + 1)
		mul := pow10[scale]
		rows := 1 + rng.IntN(600)
		base := testBase + int64(rng.IntN(1<<40)) - 1<<39
		sameTime := rng.IntN(5) == 0
		sorted := rng.IntN(3) == 0
		allOdd := rng.IntN(8) == 0
		seq := rng.Uint64()
		type row struct {
			sid uint32
			TS  int64
			v   float64
		}
		batch := make([]row, rows)
		sid := uint32(rng.IntN(1 << 20))
		for i := range batch {
			if sorted {
				sid += uint32(rng.IntN(3))
			} else {
				sid = uint32(rng.Int64N(1 << 32))
			}
			ts := base
			if !sameTime {
				ts += int64(rng.IntN(2000)) - 500
			}
			v := float64(rng.IntN(1000000)) / 100
			if rng.IntN(4) == 0 {
				v = odd[rng.IntN(len(odd))]
			}
			if allOdd {
				v = odd[rng.IntN(len(odd))]
			}
			batch[i] = row{sid, ts, v}
		}
		f.reset(batch[0].TS, rows)
		r.reset(batch[0].TS, rows)
		for _, x := range batch {
			rv, n, scaled := roundValue(x.v, mul)
			f.add(x.sid, x.TS, scaled, n, rv)
			r.add(x.sid, x.TS, scaled, n, rv)
		}
		got = f.finish(got[:0], seq, scale)
		want = r.finish(want[:0], seq, scale)
		if string(got) != string(want) {
			t.Fatalf("trial %d: %d rows, scale %d: the frames differ\n got %x\nwant %x", trial, rows, scale, got, want)
		}
		var decoded []row
		if err := decodeFrameColumns(got[wal.FrameHeaderSize:], func(sid uint32, ts int64, val float64) {
			decoded = append(decoded, row{sid, ts, val})
		}, &scratch); err != nil {
			t.Fatalf("trial %d: %v", trial, err)
		}
		if len(decoded) != len(batch) {
			t.Fatalf("trial %d: %d rows decoded, want %d", trial, len(decoded), len(batch))
		}
		for i := range batch {
			rv, _, _ := roundValue(batch[i].v, mul)
			if decoded[i].sid != batch[i].sid || decoded[i].TS != batch[i].TS ||
				math.Float64bits(decoded[i].v) != math.Float64bits(rv) {
				t.Fatalf("trial %d, row %d: decoded %+v, want %+v", trial, i, decoded[i], row{batch[i].sid, batch[i].TS, rv})
			}
		}
	}
}
