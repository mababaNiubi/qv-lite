//go:build ignore

package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"github.com/klauspost/compress/zstd"
	cc "github.com/mababaNiubi/qv-lite/tsdbv2/internal/columncodec"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"slices"
	"strconv"
	"time"
)

type sample struct {
	Path   string
	Groups []struct{ IDs []int }
}

func must(ok bool) {
	if !ok {
		panic("verification")
	}
}
func main() {
	runtime.GOMAXPROCS(1)
	base, tmp := os.Args[1], os.Args[2]
	z, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1), zstd.WithEncoderLevel(zstd.SpeedDefault), zstd.WithWindowSize(1<<20), zstd.WithLowerEncoderMem(true), zstd.WithZeroFrames(true))
	must(err == nil)
	dz, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1))
	must(err == nil)
	f, err := os.Create(filepath.Join(tmp, "pairs"))
	must(err == nil)
	out := bufio.NewWriter(f)
	var bench [][]uint64
	var q cc.Encoder
	for _, name := range []string{"field", "bdg"} {
		var in sample
		data, e := os.ReadFile(filepath.Join(base, name+".json"))
		must(e == nil && json.Unmarshal(data, &in) == nil)
		tags := map[int][]uint64{}
		for _, g := range in.Groups {
			must(len(g.IDs) == 1)
			tags[g.IDs[0]] = nil
		}
		a, e := os.ReadFile(in.Path)
		must(e == nil)
		p := 16
		for i := 0; i < int(le.Uint32(a[4:])); i++ {
			p += 2 + int(le.Uint16(a[p:]))
		}
		for ; p < len(a); p += 20 {
			i := int(le.Uint32(a[p+8:]))
			if x, ok := tags[i]; ok {
				tags[i] = append(x, le.Uint64(a[p+12:]))
			}
		}
		for _, size := range []int{1024, 0} {
			for _, g := range in.Groups {
				i := g.IDs[0]
				for line := tags[i]; len(line) > 0; {
					n := len(line)
					if size > 0 {
						n = min(size, n)
					}
					x := line[:n]
					line = line[n:]
					if size > 0 {
						bench = append(bench, x)
					}
					var text []byte
					for _, w := range x {
						s := pyFloatRepr(math.Float64frombits(w))
						v, e := strconv.ParseFloat(s, 64)
						must(e == nil && math.Float64bits(v) == w)
						text = append(text, s...)
						text = append(text, 10)
					}
					text = append(text, 10)
					variants := [][]byte{text}
					for _, st := range []cc.Strategy{cc.FrameTicks, cc.FrameTicksRepair} {
						v, e := q.Append(nil, cc.Column{Kind: cc.Float64, Words: x}, cc.Options{Strategy: st})
						must(e == nil)
						y, e := cc.Decode(v)
						must(e == nil && slices.Equal(y.Words, x))
						variants = append(variants, v)
					}
					for j, v := range variants {
						d := z.EncodeAll(v, nil)
						back, e := dz.DecodeAll(d, nil)
						must(e == nil && slices.Equal(back, v))
						fmt.Fprintln(out, name, size, i, n, j, len(v), len(d))
						out.Write(v)
					}
				}
			}
		}
	}
	must(out.Flush() == nil && f.Close() == nil)
	var buf, compressed []byte
	for _, mode := range []string{"productionQVC", "repairQVC", "repairZstd", "blockB"} {
		var rows, bytes int
		profile := mode == "blockB"
		if profile {
			f, err = os.Create(filepath.Join(tmp, "cpu"))
			must(err == nil && pprof.StartCPUProfile(f) == nil)
		}
		t := time.Now()
		for pass := 0; pass == 0 || time.Since(t) < 2*time.Second; pass++ {
			for _, x := range bench {
				var b []byte
				if profile {
					b = encode(x, 2)
				} else {
					st := cc.FrameTicksRepair
					if mode == "productionQVC" {
						st = cc.FrameTicks
					}
					buf, err = q.Append(buf[:0], cc.Column{Kind: cc.Float64, Words: x}, cc.Options{Strategy: st})
					must(err == nil)
					b = buf
					if mode == "repairZstd" {
						compressed = z.EncodeAll(buf, compressed[:0])
						b = compressed
					}
				}
				rows += len(x)
				bytes += len(b)
			}
		}
		dt := time.Since(t)
		if profile {
			pprof.StopCPUProfile()
			f.Close()
		}
		fmt.Println(mode, rows, bytes, float64(dt.Nanoseconds())/float64(rows))
	}
}
