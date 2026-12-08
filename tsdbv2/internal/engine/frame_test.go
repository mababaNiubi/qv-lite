package engine

import (
	"encoding/binary"
	"math"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/wal"
)

// TestColumnFrameRoundTrip encodes batches of every shape the columnar
// frame has and decodes them again. The rows must come back in order and
// bit for bit, and every truncated frame must be refused.
func TestColumnFrameRoundTrip(t *testing.T) {
	type row struct {
		sid uint32
		TS  int64
		v   float64
	}
	base := testBase + 1234567*int64(time.Millisecond)
	polling := func(series, n int, step int64) []row {
		rows := make([]row, n)
		for i := range rows {
			rows[i] = row{uint32(i % series), base + int64(i)*step, float64(i%100003) * 0.01}
		}
		return rows
	}
	mixed := append(polling(50, 200, int64(time.Millisecond)),
		row{7, base, math.NaN()}, row{8, base, math.Inf(1)}, row{9, base, math.Inf(-1)},
		row{10, base, 1e300}, row{11, base, math.Copysign(0, -1)}, row{12, base, -0.001},
		row{13, base, float64(maxScaled) / 100}, row{14, base, 0}, row{15, base, -0},
		row{16, base, 1e19}, row{17, base, 123.456})
	rng := rand.New(rand.NewPCG(3, 4))
	late := polling(40, 300, int64(time.Millisecond))
	rng.Shuffle(len(late), func(i, j int) { late[i], late[j] = late[j], late[i] })
	for i := range late[:60] {
		late[i].TS = late[rng.IntN(len(late))].TS // duplicates of earlier rows
	}
	cases := []struct {
		name  string
		mul   float64
		flags byte // the flags the frame must carry
		rows  []row
	}{
		{"polling, one timestamp per row", 100, colScaled, polling(1000, 256, int64(time.Millisecond))},
		{"one timestamp for the whole batch", 100, colTimeSame | colScaled, polling(500, 256, 0)},
		{"values that cannot be scaled, among others", 100, colScaled | colRaw, mixed},
		{"all values raw", 100, colRaw, []row{{1, base, math.NaN()}, {2, base + 1, math.Inf(-1)}, {3, base, 1e300}}},
		{"all values zero", 100, colScaled, polling(20, 64, int64(time.Millisecond))[:0]},
		{"late and duplicate timestamps", 100, colScaled, late},
		{"a single row", 100, colTimeSame | colScaled, polling(1, 1, 0)[:1]},
		{"no declared precision", 0, colRaw, polling(300, 256, int64(time.Millisecond))},
	}
	for i := 0; i < 64; i++ {
		cases[4].rows = append(cases[4].rows, row{uint32(i), base + int64(i), 0})
	}
	var f frameBuilder
	var scratch scratchRows
	for _, c := range cases {
		want := make([]row, len(c.rows))
		f.reset(c.rows[0].TS, len(c.rows))
		for i, r := range c.rows {
			v, n, scaled := roundValue(r.v, c.mul)
			want[i] = row{r.sid, r.TS, v}
			f.add(r.sid, r.TS, scaled, n, v)
		}
		frame := f.finish(nil, 42, 2)
		if got := frame[8]; got != walFrameColumns {
			t.Errorf("%s: frame type %d", c.name, got)
		}
		payload := frame[wal.FrameHeaderSize:]
		if got := payload[headerPrefix(payload)-1]; got != c.flags {
			t.Errorf("%s: flags %d, want %d", c.name, got, c.flags)
		}
		var got []row
		err := decodeFrameColumns(payload, func(sid uint32, ts int64, val float64) {
			got = append(got, row{sid, ts, val})
		}, &scratch)
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if len(got) != len(want) {
			t.Fatalf("%s: %d rows, want %d", c.name, len(got), len(want))
		}
		for i := range want {
			if got[i].sid != want[i].sid || got[i].TS != want[i].TS ||
				math.Float64bits(got[i].v) != math.Float64bits(want[i].v) {
				t.Fatalf("%s: row %d is %+v, want %+v", c.name, i, got[i], want[i])
			}
		}
		// The payload has no slack: cutting any of it must be noticed.
		for cut := 0; cut < len(payload); cut++ {
			if err := decodeFrameColumns(payload[:cut], func(uint32, int64, float64) {}, &scratch); err != errCorrupt {
				t.Fatalf("%s: a frame cut to %d of %d bytes decodes with %v", c.name, cut, len(payload), err)
			}
		}
		t.Logf("%-42s %4d rows, %5d bytes, %4.1f B per row", c.name, len(c.rows), len(frame), float64(len(frame))/float64(len(c.rows)))
	}
}

// headerPrefix returns where the columns start: the base timestamp, the
// row count and the flags.
func headerPrefix(payload []byte) int {
	_, n := binary.Varint(payload)
	_, m := binary.Uvarint(payload[n:])
	return n + m + 1
}
