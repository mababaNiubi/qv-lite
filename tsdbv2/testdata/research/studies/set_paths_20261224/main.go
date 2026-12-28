//go:build ignore

package main

import (
	"fmt"
	"math/rand"
	"os"
	"runtime"
	"slices"
	"time"
)

func main() {
	runtime.GOMAXPROCS(1)
	if os.Args[2] == "check" {
		check()
		return
	}
	must(os.Args[2] == "rectfinal" || os.Args[2] == "pilot")
	fmt.Println("name,id,n,blocks,states,runs,raw,bytes,dual,wins,domain,cuts,counts,order,enc,dec")
	if os.Args[2] == "pilot" {
		examples()
		return
	}
	panels()
	external()
	controls()
	examples()
}
func check() {
	r := rand.New(rand.NewSource(8827))
	total := 0
	for n := 0; n <= 16; n++ {
		for m := 0; m < 1<<n; m++ {
			var x []uint64
			for i := 0; i < n; i++ {
				if m>>i&1 == 1 {
					x = append(x, uint64(i))
				}
			}
			var s stream
			s.subset(x, 0, uint64(n))
			z := stream{b: s.b, reading: true}
			y := make([]uint64, len(x))
			z.subset(y, 0, uint64(n))
			must(slices.Equal(x, y))
			total++
		}
	}
	count := 0
	for n := 1; n <= limit; n++ {
		for j := range 5 {
			x := make([]uint64, n)
			y := make([]uint64, n)
			for i := range x {
				switch j {
				case 0:
					x[i] = r.Uint64()
				case 1:
					x[i] = uint64(r.Intn(2)) << 63
				case 2:
					x[i] = []uint64{1, 0, 1 << 63, 0x7ff0000000000000, 0x7ff8000000000022, 0xffffffffffffffff}[r.Intn(6)]
				case 3:
					x[i] = value(uint64(r.Intn(n * 2)))
				case 4:
					x[i] = ^uint64(0)
				}
			}
			b := writePath(x, collect(x))
			must(readPath(b, y) && slices.Equal(x, y))
			must(!readPath(b[:len(b)-1], y))
			b[10] ^= 1
			must(!readPath(b, y))
			count++
		}
	}
	fmt.Println("subsets,blocks")
	fmt.Printf("%d,%d\n", total, count)
}
func measure(name string, id int, x []uint64, part string) {
	if len(x) == 0 {
		return
	}
	var w worker
	w.s.predict = true
	var y [limit]uint64
	var d []byte
	var t [8]int
	var costs [4]float64
	var enc, dec time.Duration
	for _, v := range blocks([][]uint64{x}) {
		start := time.Now()
		a := collect(v)
		b := writePath(v, a)
		enc += time.Since(start)
		start = time.Now()
		ok := readPath(b, y[:len(v)])
		dec += time.Since(start)
		if !ok || !slices.Equal(v, y[:len(v)]) {
			panic(fmt.Sprint(name, id, t))
		}
		d, _ = w.fast(d, v, true)
		must(restoreBlock(d, y[:len(v)]) && slices.Equal(v, y[:len(v)]))
		t[0]++
		t[1] += len(a.ids)
		t[2] += len(a.order)
		if b[1] == 0 {
			t[3]++
		}
		t[4] += len(b)
		t[5] += len(d)
		if len(b) < len(d) {
			t[6]++
		}
		u, c, f, p := a.prices(len(v))
		for j, z := range []float64{u, c, f, p} {
			costs[j] += z / 8
		}
	}
	fmt.Printf("%s,%d,%d", name, id, len(x))
	for _, v := range t[:7] {
		fmt.Printf(",%d", v)
	}
	for _, v := range costs {
		fmt.Printf(",%.3f", v)
	}
	fmt.Printf(",%d,%d\n", enc.Nanoseconds(), dec.Nanoseconds())
}
func examples() {
	for j, name := range []string{"switch", "cycle", "broken", "period", "shuffled", "walk"} {
		r := rand.New(rand.NewSource(720019))
		x := make([]uint64, 1024*64+101)
		cycle := []uint64{0, 1, 0, 0x7ff8000000000001, 1 << 63, 0xfff0000000000000, 3}
		k := 0
		for i := range x {
			if r.Intn(9) == 0 {
				k++
			}
			switch j {
			case 0:
				x[i] = uint64(k%2) << 63
			case 1, 2, 4:
				x[i] = cycle[k%len(cycle)]
			case 3:
				x[i] = cycle[i%len(cycle)]
			case 5:
				x[i] = uint64(k)
			}
		}
		if j == 2 {
			for i := 512; i < len(x); i += 1024 {
				x[i] = 77
			}
		}
		if j == 4 {
			for _, v := range blocks([][]uint64{x}) {
				r.Shuffle(len(v), func(a, b int) { v[a], v[b] = v[b], v[a] })
			}
		}
		measure("test-"+name, j, x, "test")
	}
}
