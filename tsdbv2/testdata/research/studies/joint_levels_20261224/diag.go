//go:build ignore

package main

import (
	"fmt"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"time"
)

func dense() [][]uint64 {
	r := rand.New(rand.NewSource(98271))
	a := make([]uint64, 512*limit)
	for i := range a {
		a[i] = math.Float64bits(math.Round(float64(r.Intn(101)-50)*3141.59265) / 10000)
	}
	return blocks([][]uint64{a})
}
func main() {
	runtime.GOMAXPROCS(1)
	parts := dense()
	var w worker
	w.s.predict = true
	var b []byte
	f, e := os.Create(filepath.Join(os.Args[3], "cpu"))
	must(e == nil && pprof.StartCPUProfile(f) == nil)
	start := time.Now()
	for time.Since(start) < 2*time.Second {
		for _, x := range parts {
			b, _ = w.fast(b, x, true)
		}
	}
	pprof.StopCPUProfile()
	f.Close()
	fmt.Println("name,n,bytes,span,used,variants,spread,small,mask,lower")
	for _, name := range []string{"dense", "field", "bdg"} {
		if name != "dense" {
			parts = blocks(read(os.Args[1], name, false))
		}
		for _, x := range parts {
			var c cost
			b, c = w.fast(b, x, true)
			if b[1]&stepFlag == 0 {
				continue
			}
			step := le.Uint32(b[12+c.Grid-6:])
			q := w.s.q[:len(x)]
			seen := map[int32]int64{}
			unique := map[int64]bool{}
			var span int32
			var lo, hi int64
			for _, v := range q {
				k := int32(float64(v)*unit/float64(step) + 0.5)
				seen[k] = v
				unique[v] = true
				span = max(span, k)
				d := v - project(k, step)
				lo = min(lo, d)
				hi = max(hi, d)
			}
			old, cz := w.s.encode(nil, x, true)
			fmt.Printf("%s,%d,%d,%d,%d,%d,%d,%d,%d,%d\n", name, len(x), len(b), span+1, len(seen), len(unique), hi-lo+1, len(old), cz.Mask, cz.Low)
		}
	}
}
