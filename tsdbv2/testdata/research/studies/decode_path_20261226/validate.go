package main

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"github.com/klauspost/compress/zstd"
	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp"
	"os"
)

func main() {
	d, _ := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1))
	le := binary.LittleEndian
	m := map[string]int{}
	var buf []byte
	for _, f := range os.Args[1:] {
		a, e := os.ReadFile(f)
		if e != nil {
			panic(e)
		}
		a = a[bytes.Index(a, []byte("QVP2")):]
		for i := 80; i < int(le.Uint64(a[56:])); {
			n := 13 + int(le.Uint32(a[i+4:]))
			v := a[i : i+n]
			i += n
			buf, e = qvp.DecodeFrame(v, buf, d)
			if e != nil {
				panic(e)
			}
			m["frames"]++
			if v[12] == 2 {
				m["mixed"]++
				for _, k := range []int{8, 13, 13 + (n-13)/2, n - 1} {
					v[k] ^= 1
					_, err := qvp.DecodeFrame(v, buf, d)
					v[k] ^= 1
					if err == nil {
						panic("undetected mutation")
					}
					m["rejected"]++
				}
			}
		}
	}
	json.NewEncoder(os.Stdout).Encode(m)
}
