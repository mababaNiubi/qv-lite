//go:build ignore

package main

import (
	"fmt"
	"math"
	"math/rand"
	"os"
	"runtime"
	"slices"
	"time"
)

func timeOne(name string, parts [][]uint64) {
	var w worker
	w.s.predict = true
	var b []byte
	elapsed := [2]time.Duration{}
	rows := [2]int{}
	sizes := [2]int{}
	runtime.GC()
	for round := range 4 {
		elapsed = [2]time.Duration{}
		rows = [2]int{}
		sizes = [2]int{}
		for rep := 0; rep == 0 || elapsed[0] < 110*time.Millisecond; rep++ {
			for pos := 0; pos < len(parts); pos += 512 {
				chunk := parts[pos:min(pos+512, len(parts))]
				for j := range 2 {
					m := (j + round + pos/512 + rep) % 2
					start := time.Now()
					for _, x := range chunk {
						if m == 0 {
							b, _ = w.s.encode(b, x, true)
						} else {
							b, _ = w.fast(b, x, true)
						}
						sizes[m] += len(b)
						rows[m] += len(x)
					}
					elapsed[m] += time.Since(start)
				}
			}
		}
		must(rows[0] == rows[1] && sizes[1] <= sizes[0])
		fmt.Printf("%s,%d,%d,%d,%d,%.4f,%.4f\n", name, round, rows[0], sizes[0], sizes[1], float64(elapsed[0].Nanoseconds())/float64(rows[0]), float64(elapsed[1].Nanoseconds())/float64(rows[1]))
	}
}
func main() {
	runtime.GOMAXPROCS(1)
	fmt.Println("name,round,n,old,new,oldNs,newNs")
	for _, name := range []string{"field", "bdg"} {
		timeOne(name, blocks(read(os.Args[1], name, true)))
	}
	for mode, name := range []string{"uniform_ticks", "drift_reset", "rounded_step", "random_bits"} {
		r := rand.New(rand.NewSource(98271))
		a := make([]uint64, 512*limit)
		for i := range a {
			switch mode {
			case 0:
				a[i] = math.Float64bits(float64(r.Intn(10000000)-5000000) / 10000)
			case 1:
				a[i] = math.Float64bits(float64(i%1987) * 0.001)
			case 2:
				a[i] = math.Float64bits(math.Round(float64(r.Intn(101)-50)*3141.59265) / 10000)
			case 3:
				a[i] = r.Uint64()
			}
		}
		timeOne(name, blocks([][]uint64{a}))
	}
	var w worker
	w.s.predict = true
	var b, orig []byte
	var y [1024]uint64
	rng := rand.New(rand.NewSource(503))
	count := 0
	for n := 1; n <= 1024; n++ {
		for kind := range 9 {
			x := make([]uint64, n)
			for i := range x {
				v := float64(rng.Intn(113) - 56)
				switch kind {
				case 0:
					x[i] = rng.Uint64()
				case 1:
					x[i] = math.Float64bits(v / 100)
				case 2:
					x[i] = math.Float64bits(math.Round(v*1e4/3) / 1e4)
				case 3:
					x[i] = math.Float64bits(float64(float32(v / 3)))
				case 4:
					x[i] = math.Float64bits(math.Round(v*1e13/3) / 1e13)
				case 5:
					x[i] = math.Float64bits(math.Round(v*6794.55) / 1e4)
					if i%73 == 0 {
						x[i] = 0xfff8000000000123
					}
				case 6:
					x[i] = 1 << 63
				case 7:
					x[i] = math.Float64bits(math.Nextafter(0.00005, 0))
				case 8:
					x[i] = math.Float64bits(float64((i%11)*38000) / 1e4)
					if i%17 == 0 {
						x[i] = math.Float64bits(math.SmallestNonzeroFloat64)
					}
				}
			}
			orig, _ = w.s.encode(orig, x, true)
			b, _ = w.fast(b, x, true)
			must(len(b) <= len(orig) && restoreBlock(b, y[:n]) && slices.Equal(x, y[:n]))
			if b[1]&stepFlag == 0 {
				must(slices.Equal(b, orig))
			} else {
				count++
			}
			must(!restoreBlock(b[:len(b)-1], y[:n]))
			b[len(b)/2] ^= 1
			must(!restoreBlock(b, y[:n]))
		}
	}
	fmt.Fprintln(os.Stderr, "passed 9216; split", count)
}
