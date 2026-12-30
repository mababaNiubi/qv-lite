package columncodec

import (
	"encoding/binary"
	"math"
	"slices"
	"testing"
)

func TestTickSet(t *testing.T) {
	for _, p := range []byte{0, 2, 6} {
		q := make([]uint64, 512)
		x := make([]uint64, len(q))
		for i := range q {
			v := int64((i*173%439)*100 - 21000 + i%3)
			if i == 490 {
				v += 50000000
			}
			q[i] = uint64(v)
			x[i] = math.Float64bits(float64(v) / math.Pow10(int(p)))
		}
		b, err := Encode(Column{Kind: Float64, Words: x}, Options{Strategy: RepairFrameTicks})
		h := len(appendColumnHeader(nil, Float64, len(q), 512, nil))
		if err != nil || len(b) < h+8 || b[h] != byte(frameTicks) || b[h+2] != frameSet|frameNarrowBase || b[h+5]&setRank == 0 || b[h+6] != 1 || b[h+7] != 0 {
			t.Fatalf("expected ranked set with one exception, got %x %v", b[:min(h+8, len(b))], err)
		}
		out := make([]uint64, len(q))
		if ok, err := DecodeDenseFrameTicks(b, p, out); !ok || err != nil || !slices.Equal(q, out) {
			t.Fatal("merge", err)
		}
		for i := 0; i <= len(q); i++ {
			clear(out)
			j := min(i+27, len(q))
			if DecodeDenseWindow(b, Float64, out, i, j) != nil || !slices.Equal(x[i:j], out[i:j]) {
				t.Fatal(i)
			}
		}
		for j := range b {
			if DecodeDenseWindow(b[:j], Float64, out, 0, 1) == nil {
				t.Fatal("truncated", j)
			}
		}
	}
}

func TestTickSetMalformed(t *testing.T) {
	// One low bit per value, last two exceptions lie outside the requested window.
	b := appendColumnHeader(nil, Float64, 10, 512, nil)
	b = frameTickHeader(b, 0, frameSet, 0)
	h := len(b)
	b = append(b, 1, 2, 0, 0, 0, 7, 0, 1, 9, 0, 1)
	out := make([]uint64, 10)
	if err := DecodeDenseWindow(b, Float64, out, 0, 1); err != nil {
		t.Fatal(err)
	}
	for _, m := range [][2]byte{{0, 0}, {0, 33}, {0, 129}, {1, 11}, {4, 4}, {7, 0}, {8, 7}, {8, 10}} {
		data := slices.Clone(b)
		data[h+int(m[0])] = m[1]
		if DecodeDenseWindow(data, Float64, out, 0, 1) == nil {
			t.Fatalf("accepted %v", m)
		}
		if _, err := DecodeDenseFrameTicks(data, 0, out); err == nil {
			t.Fatal(m)
		}
	}
	for _, last := range []byte{0, 16} {
		data := append(slices.Clone(b[:h]), 1|setRank, 0, 0)
		data = append(data, make([]byte, 15)...)
		data[h+15] = last
		if DecodeDenseWindow(data, Float64, out, 0, 0) == nil {
			t.Fatal("invalid mask")
		}
	}
}

func TestTickSetWidths(t *testing.T) {
	// Keep an unaligned suffix, an exception near the end, and a full
	// 32-bit span. Exercise both signed bases and multi-tile merging.
	for width := 1; width <= 32; width++ {
		for _, n := range []int{31, 32, 255, 511, 512, 1025, 4096} {
			v := make([]uint64, n)
			mask := (uint64(1) << width) - 1
			for i := range v {
				x := (uint64(i) * 2654435761) & mask
				if i == n-2 {
					x = math.MaxUint32
				}
				v[i] = x - 123456
			}
			opts := Options{Strategy: FrameTicks, Decimal: true, Places: 6, TileRows: 511}
			var enc Encoder
			b, err := enc.AppendFrameTickValues(nil, v, 6, opts)
			if err != nil {
				t.Fatal(err)
			}
			out := make([]uint64, n)
			for _, lo := range []int{0, n / 2, n - 3, n} {
				hi := min(lo+37, n)
				if lo == 0 {
					hi = n
				}
				if err := DecodeDenseWindow(b, Float64, out, lo, hi); err != nil {
					t.Fatal(width, n, err)
				}
				for i := lo; i < hi; i++ {
					if out[i] != math.Float64bits(float64(int64(v[i]))/1e6) {
						t.Fatal(width, n, i)
					}
				}
			}
			if ok, err := DecodeDenseFrameTicks(b, 6, out); err != nil || ok && !slices.Equal(out, v) {
				t.Fatal(width, n, err)
			}
		}
	}
}

// The fast rejection must not discard a smaller prediction, including
// Simple8b's special 120/240 runs and byte-plane exception boundaries.
func TestPredictionFloor(t *testing.T) {
	var enc Encoder
	var scratch []byte
	var seed uint64 = 12345
	for width := 1; width <= 32; width++ {
		for _, n := range []int{32, 119, 120, 121, 240, 241, 511, 512, 4096} {
			for _, run := range []int{0, 120, 240} {
				ticks := make([]uint64, n)
				for i := range ticks {
					seed = seed*6364136223846793005 + 1
					ticks[i] = seed >> (64 - width)
					if i > 0 && i <= run {
						ticks[i] = ticks[i-1] - 1
					}
				}
				ticks[n-1] = ticks[n-2] + 128
				scratch = enc.appendTickPrediction(scratch[:0], ticks, 0, 0, false)
				var floor tickFloor
				for i, q := range ticks[1:] {
					floor.add(q - ticks[i])
				}
				if lower := floor.size(); lower > len(scratch) {
					t.Fatalf("width=%d n=%d run=%d floor=%d actual=%d", width, n, run, lower, len(scratch))
				}
			}
		}
	}
}

func TestRankedTickQuotients(t *testing.T) {
	for k := 1; k <= 100; k++ {
		const n = 257
		hdr := []byte{setRank | 32, 0, 0}
		hdr = append(hdr, make([]byte, 13)...)
		for i := 0; i < k; i++ {
			hdr[3+i/8] |= 1 << (i % 8)
		}
		want := make([]uint64, n)
		for i := range want {
			x := uint64(uint32(i) * 16777213)
			if i < 128 {
				x = math.MaxUint32 - uint64(i)
			}
			want[i] = x/uint64(k)*100 + x%uint64(k)
			hdr = binary.LittleEndian.AppendUint32(hdr, uint32(x))
		}
		r := reader{data: hdr}
		got := make([]uint64, n)
		readTickSet(&r, got, 0, n, 0, 0)
		if r.bad || len(r.data) != 0 || !slices.Equal(got, want) {
			t.Fatal(k)
		}
	}
}

func TestFusedDeltaFallback(t *testing.T) {
	for _, step := range []int64{-128, -2, 2, 127} {
		for _, jump := range []int{2, 3, 17, 255, 510, 511, 512} {
			q := make([]uint64, 512)
			x := make([]uint64, len(q))
			v := int64(-121)
			for i := range q {
				if i != 0 {
					v += step
				}
				if i == 4 {
					v -= step
				}
				if i == jump {
					v += 1000000
				}
				q[i] = uint64(v)
				x[i] = math.Float64bits(float64(v) / 100)
			}
			opts := Options{Strategy: FrameTicks, Decimal: true, Places: 2}
			var e Encoder
			b, err := e.Append(make([]byte, 0, 600), Column{Kind: Float64, Words: x}, opts)
			if err != nil {
				t.Fatal(err)
			}
			if jump == 512 && len(e.values) != 0 {
				t.Fatal("materialized byte-step ticks")
			}
			merged, err := e.AppendFrameTickValues(nil, q, 2, opts)
			if err != nil || !slices.Equal(b, merged) {
				t.Fatal("merge mismatch", step, jump, err)
			}
			out := make([]uint64, len(x))
			if DecodeDenseWords(b, Float64, out) != nil || !slices.Equal(x, out) {
				t.Fatal(step, jump)
			}
			x[509] = math.Float64bits(math.Copysign(0, -1))
			b, err = e.Append(b[:0], Column{Kind: Float64, Words: x}, opts)
			if err != nil || DecodeDenseWords(b, Float64, out) != nil || !slices.Equal(x, out) {
				t.Fatal("fallback", step, jump)
			}
		}
	}
}
