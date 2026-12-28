package main

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"github.com/klauspost/compress/zstd"
	cc "github.com/mababaNiubi/qv-lite/tsdbv2/internal/columncodec"
	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/columncodec/ib"
	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp"
	"os"
)

func ck(e error) {
	if e != nil {
		panic(e)
	}
}
func main() {
	dec, e := zstd.NewReader(nil)
	ck(e)
	m := ib.M
	var encs []*zstd.Encoder
	for _, level := range []zstd.EncoderLevel{zstd.SpeedDefault, zstd.SpeedFastest} {
		z, e := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1), zstd.WithEncoderLevel(level), zstd.WithWindowSize(1<<20), zstd.WithLowerEncoderMem(true), zstd.WithZeroFrames(true))
		ck(e)
		encs = append(encs, z)
	}
	var buf []byte
	le := binary.LittleEndian
	for _, f := range os.Args[1:] {
		a, e := os.ReadFile(f)
		ck(e)
		m["qvp"] += float64(len(a))
		p := bytes.Index(a, []byte("QVP2"))
		a = a[p:]
		end := int(le.Uint64(a[56:]))
		pos := 80
		for pos < end {
			n := 13 + int(le.Uint32(a[pos+4:]))
			raw, e := qvp.DecodeFrame(a[pos:pos+n], nil, dec)
			ck(e)
			payload := a[pos+13 : pos+n]
			var enc *zstd.Encoder
			for _, z := range encs {
				buf = z.EncodeAll(raw, buf[:0])
				if bytes.Equal(buf, payload) || len(buf) >= len(raw) && bytes.Equal(raw, payload) {
					enc = z
					break
				}
			}
			if enc == nil {
				panic("zstd")
			}
			for i := range ib.Masks {
				ib.Masks[i] = append(ib.Masks[i][:0], raw...)
			}
			pos += n
			m["frameSave"] += float64(len(raw) - n + 13)
			m["raw"] += float64(len(raw))
			for len(raw) > 0 {
				var h [6]int
				off := 0
				for i := range h {
					v, k := binary.Uvarint(raw[off:])
					if k < 1 {
						panic("hdr")
					}
					off += k
					h[i] = int(v)
				}
				size := off + h[3] + h[4] + h[5]
				g, e := qvp.OpenGroup(raw[:size])
				ck(e)
				m["time"] += float64(h[4])
				m["value"] += float64(h[5])
				ib.Start = len(ib.Masks[0]) - len(raw) + size - h[5]
				clear(ib.Masks[0][ib.Start : ib.Start+h[5]])
				raw = raw[size:]
				for g.More() {
					r, e := g.Next()
					ck(e)
					c, e := cc.Decode(r.Values)
					ck(e)
					ib.Fold = int(r.SID & 1)
					x, e := cc.Encode(c, cc.Options{})
					ck(e)
					if !bytes.Equal(x, r.Values) {
						panic("replay")
					}
					ib.Start += len(x)
					m["n"] += float64(r.Rows)
				}
			}
			for i, k := range []string{"allZero", "lowZero", "ansZero", "directZero", "stepZero", "repairZero"} {
				v := ib.Masks[i]
				buf = enc.EncodeAll(v, buf[:0])
				m[k] += float64(len(payload) - min(len(v), len(buf)))
			}
		}
		if pos != end {
			panic("end")
		}
	}
	ib.Score()
	ib.Extra()
	ck(json.NewEncoder(os.Stdout).Encode(m))
}
