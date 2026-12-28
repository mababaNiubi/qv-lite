package main

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"github.com/klauspost/compress/zstd"
	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp"
	"os"
	"time"
)

func ck(e error) {
	if e != nil {
		panic(e)
	}
}
func main() {
	le := binary.LittleEndian
	dec, e := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1))
	ck(e)
	var raws [][]byte
	raw, actual := 0, 0
	for _, f := range os.Args[2:] {
		a, e := os.ReadFile(f)
		ck(e)
		a = a[bytes.Index(a, []byte("QVP2")):]
		for i := 80; i < int(le.Uint64(a[56:])); {
			n := 13 + int(le.Uint32(a[i+4:]))
			r, e := qvp.DecodeFrame(a[i:i+n], nil, dec)
			ck(e)
			raws = append(raws, bytes.Clone(r))
			raw += len(r)
			actual += n - 13
			i += n
		}
	}
	result := map[string]any{"raw": raw, "actual": actual, "frames": len(raws)}
	for _, k := range []string{"default", "fast", "noCRC", "fastNoCRC"} {
		level := zstd.SpeedDefault
		if k == "fast" || k == "fastNoCRC" {
			level = zstd.SpeedFastest
		}
		z, e := zstd.NewWriter(nil, zstd.WithEncoderLevel(level), zstd.WithEncoderConcurrency(1), zstd.WithWindowSize(1<<20), zstd.WithLowerEncoderMem(true), zstd.WithZeroFrames(true), zstd.WithEncoderCRC(k == "fast" || k == "default"))
		ck(e)
		ds := make([][]byte, len(raws))
		size, gate, skip := 0, 0, 0
		for i, r := range raws {
			v := z.EncodeAll(r, nil)
			ds[i] = v
			size += min(len(r), len(v))
			if len(r) < 128 || 10*len(v) > 9*len(r) {
				gate += len(r)
				skip++
			} else {
				gate += len(v)
			}
			p, e := dec.DecodeAll(v, nil)
			ck(e)
			if !bytes.Equal(p, r) {
				panic(i)
			}
		}
		reps := max(2, 16000000/raw)
		start := time.Now()
		for range reps {
			for i, r := range raws {
				ds[i] = z.EncodeAll(r, ds[i][:0])
			}
		}
		enc := time.Since(start).Seconds() / float64(reps)
		var buf []byte
		start = time.Now()
		for range reps {
			for i, r := range raws {
				if len(ds[i]) < len(r) {
					buf, e = dec.DecodeAll(ds[i], buf[:0])
					ck(e)
				}
			}
		}
		result[k] = map[string]any{"size": size, "enc": enc, "dec": time.Since(start).Seconds() / float64(reps), "gate": gate, "skip": skip}
		z.Close()
	}
	f, e := os.Create(os.Args[1])
	ck(e)
	ck(json.NewEncoder(f).Encode(result))
	ck(f.Close())
}
