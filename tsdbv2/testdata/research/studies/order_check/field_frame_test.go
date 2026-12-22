package tsdbv2

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"runtime"
	"testing"
)

type measuredWALBuilder interface {
	reset(int64, int)
	add(uint32, int64, bool, int64, float64)
	finish([]byte, uint64, int) []byte
}

type fieldWALRow struct {
	ts  int64
	sid uint32
	val float64
}

func encodeFieldFrames(b measuredWALBuilder, rows []fieldWALRow, firstSeq uint64, dst []byte) []byte {
	dst = dst[:0]
	for len(rows) > 0 {
		n := min(512, len(rows))
		b.reset(rows[0].ts, n)
		for _, p := range rows[:n] {
			b.add(p.sid, p.ts, false, 0, p.val)
		}
		dst = b.finish(dst, firstSeq, 0)
		firstSeq++
		rows = rows[n:]
	}
	return dst
}

func TestFieldWALFrames(t *testing.T) {
	output := os.Getenv("QV_WIRE_OUTPUT")
	if output == "" {
		t.Skip("use field_frame.py")
	}
	data := panelData(t, "bdg-2017")
	ids := make(map[string]uint32)
	rows := make([]fieldWALRow, len(data.points))
	for i, p := range data.points {
		id, found := ids[p.Tag]
		if !found {
			id = uint32(len(ids)) // The on-disk catalog starts at ID zero.
			ids[p.Tag] = id
		}
		rows[i] = fieldWALRow{ts: p.Timestamp, sid: id, val: p.Value}
	}
	data = nil
	const tile = 32 * 512
	old, current := new(previousFrameBuilder), new(frameBuilder)
	oldBuf := encodeFieldFrames(old, rows[:tile], 1, make([]byte, 0, tile*24))
	newBuf := encodeFieldFrames(current, rows[:tile], 1, make([]byte, 0, tile*24))
	runtime.GC()
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	var oldCycles, newCycles [2]uint64
	var points [2]int
	digest := sha256.New()
	var total, sameFrames, sameRows, prefixRows, frames int
	for start := 0; start < len(rows); start += tile {
		window := rows[start:min(start+tile, len(rows))]
		firstSeq := uint64(start/512 + 1)
		order := (start / tile) % 2
		points[order] += len(window)
		c := threadCycles()
		if order == 0 {
			oldBuf = encodeFieldFrames(old, window, firstSeq, oldBuf)
			next := threadCycles()
			newBuf = encodeFieldFrames(current, window, firstSeq, newBuf)
			oldCycles[order] += next - c
			newCycles[order] += threadCycles() - next
		} else {
			newBuf = encodeFieldFrames(current, window, firstSeq, newBuf)
			next := threadCycles()
			oldBuf = encodeFieldFrames(old, window, firstSeq, oldBuf)
			newCycles[order] += next - c
			oldCycles[order] += threadCycles() - next
		}
		if !bytes.Equal(oldBuf, newBuf) {
			t.Fatalf("WAL differs in tile starting at row %d", start)
		}
		digest.Write(newBuf)
		total += len(newBuf)
		for i := 0; i < len(window); i += 512 {
			frame := window[i:min(i+512, len(window))]
			n := 0
			for n < len(frame) && frame[n].ts == frame[0].ts {
				n++
			}
			prefixRows += n
			if n == len(frame) {
				sameFrames++
				sameRows += n
			}
			frames++
		}
	}
	if total != 138228100 || oldCycles[0] == 0 || newCycles[1] == 0 {
		t.Fatal("different WAL volume or missing thread cycle clock", total)
	}
	result := map[string]any{
		"rows": len(rows), "frames": frames, "wal_bytes": total, "sha256": hex.EncodeToString(digest.Sum(nil)),
		"constant_frames": sameFrames, "constant_rows": sameRows, "prefix_rows": prefixRows, "tile_points": tile,
		"points_by_order": points, "base_cycles_by_order": oldCycles, "current_cycles_by_order": newCycles,
	}
	b, err := json.MarshalIndent(result, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(output, append(b, '\n'), 0644); err != nil {
		t.Fatal(err)
	}
}
