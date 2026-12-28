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

func inputDense(seed int64, num int, gap float64, jitter int, mode int) [][]uint64 {
	r := rand.New(rand.NewSource(seed))
	a := make([]uint64, 512*limit)
	for i := range a {
		k := r.Intn(num) - num/2
		if mode == 1 {
			k = i % num
		}
		if mode == 2 && i%5 != 0 {
			k = 0
		}
		v := math.Round(float64(k) * gap)
		if jitter > 0 {
			v += float64(r.Intn(2*jitter+1) - jitter)
		}
		a[i] = math.Float64bits(v / 10000)
	}
	return blocks([][]uint64{a})
}
func run(name string, parts [][]uint64, rounds int) {
	var w worker
	w.s.predict = true
	var b []byte
	var y [limit]uint64
	count := 0
	for _, a := range parts {
		b, _ = w.merged(b, a, true)
		must(decodeJoint(b, y[:len(a)]) && slices.Equal(y[:len(a)], a))
		if b[1]&jointFlag != 0 {
			count++
		}
	}
	runtime.GC()
	for round := 0; round < rounds; round++ {
		var duration [3]time.Duration
		var rows, size [3]int
		for rep := 0; rep == 0 || duration[0] < 125*time.Millisecond; rep++ {
			for p := 0; p < len(parts); p += 512 {
				group := parts[p:min(p+512, len(parts))]
				for j := range 3 {
					m := (round + j + p/512 + rep) % 3
					start := time.Now()
					for _, x := range group {
						switch m {
						case 0:
							b, _ = w.s.encode(b, x, true)
						case 1:
							b, _ = w.fast(b, x, true)
						case 2:
							b, _ = w.merged(b, x, true)
						}
						rows[m] += len(x)
						size[m] += len(b)
					}
					duration[m] += time.Since(start)
				}
			}
		}
		for m := range 3 {
			fmt.Printf("%s,%d,%d,%d,%d,%d,%d,%.4f\n", name, count, len(parts), round, m, rows[m], size[m], float64(duration[m].Nanoseconds())/float64(rows[m]))
		}
	}
}
func main() {
	runtime.GOMAXPROCS(1)
	fmt.Println("panel,joint,blocks,round,mode,points,bytes,ns")
	run("dense", inputDense(98271, 101, 3141.59265, 0, 0), 6)
	if os.Args[2] == "timing" || os.Args[2] == "recttime" || os.Args[2] == "fusetime" {
		for _, name := range []string{"field", "bdg"} {
			run(name, blocks(read(os.Args[1], name, true)), 3)
		}
		run("unseen", inputDense(5678, 173, 918.2347, 0, 0), 3)
		run("jitter", inputDense(5679, 83, 636.781, 1, 0), 3)
		run("long", inputDense(5680, 509, 317.192, 0, 0), 3)
		run("drift", inputDense(5681, 809, 82.31, 0, 1), 3)
		run("hold", inputDense(5682, 87, 139.182, 0, 2), 3)
	}
}
