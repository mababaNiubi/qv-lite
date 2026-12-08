package engine

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"slices"
	"testing"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/columncodec"
)

func TestScalarWALFrameWords(t *testing.T) {
	for _, tc := range []struct {
		kind  columncodec.Kind
		words []uint64
	}{
		{columncodec.Int64, []uint64{1 << 63, math.MaxInt64, 1<<53 + 1, math.MaxUint64, 0}},
		{columncodec.Bool, []uint64{0, 1, 1, 0, 1, 0, 0, 1, 1}},
	} {
		db := &DB{shared: &sharedTable{kind: tc.kind}}
		m := newMemtable()
		m.BeginBlock()
		series := [2]*series{newSeries(1, ""), newSeries(0, "")}
		in := make([]ingestPoint, len(tc.words))
		for i, w := range tc.words {
			in[i] = ingestPoint{series[i%2], math.MaxInt64 - int64(i%3), w}
		}
		db.appendBatch(m, in)
		if size := int(binary.LittleEndian.Uint32(db.write.walBuf)); size != len(db.write.walBuf)-4 {
			t.Fatalf("incorrect frame length %d", size)
		}
		frame := db.write.walBuf[4:]
		var got []uint64
		check := func(id uint32, ts int64, w uint64) {
			i := len(got)
			if id != in[i].s.ID || ts != in[i].TS {
				t.Fatalf("incorrect location %d/%d at row %d", id, ts, i)
			}
			got = append(got, w)
		}
		if err := decodeScalarFrame(frame, tc.kind, check, &scratchRows{}); err != nil || !slices.Equal(got, tc.words) {
			t.Fatalf("kind %d recovered %v, %v", tc.kind, got, err)
		}
		corrupt := [][]byte{append(bytes.Clone(frame), 0), frame[:len(frame)-1]}
		wrong := bytes.Clone(frame)
		wrong[0] ^= 1
		corrupt = append(corrupt, wrong)
		if tc.kind == columncodec.Bool {
			badPad := bytes.Clone(frame)
			badPad[len(badPad)-1] |= 0x80
			corrupt = append(corrupt, badPad)
		}
		for _, bad := range corrupt {
			if err := decodeScalarFrame(bad, tc.kind, func(uint32, int64, uint64) {}, &scratchRows{}); !errors.Is(err, errCorrupt) {
				t.Fatalf("kind %d: corrupt frame returned %v", tc.kind, err)
			}
		}
	}
}
