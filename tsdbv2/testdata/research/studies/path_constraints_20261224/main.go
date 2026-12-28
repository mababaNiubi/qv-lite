//go:build ignore

package main

import (
	"fmt"
	"math"
	"math/rand"
	"os"
	"runtime"
	"slices"
)

func main() {
	runtime.GOMAXPROCS(1)
	if os.Args[2] == "check" {
		check()
		return
	}
	must(os.Args[2] == "rectfinal" || os.Args[2] == "sample")
	fmt.Println("name,id,n,blocks,raw,base,set,order,both,dual,sets,nodes,saveSet,saveOrder,domain,perm")
	if os.Args[2] == "sample" {
		sample()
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

func sample() {
	for _, name := range []string{"field", "bdg"} {
		rng := rand.New(rand.NewSource(277))
		for id, x := range read(os.Args[1], name, false) {
			if len(x) == 0 {
				continue
			}
			measure(name, id, x, "")
			for i, suffix := range []string{"-shuffle", "-same", "-far", "-huge"} {
				v := slices.Clone(x[:len(x)/limit*limit])
				if i == 0 {
					v = slices.Clone(x)
				}
				for _, u := range blocks([][]uint64{v}) {
					switch i {
					case 0:
						rng.Shuffle(len(u), func(a, b int) { u[a], u[b] = u[b], u[a] })
					case 2:
						u[512] = math.Float64bits(1000000.125)
					case 3:
						u[512] = math.Float64bits(1.234567890123456e100)
					}
				}
				if i < 1 {
					measure(name+suffix, id, v, "")
				} else {
					for j, u := range blocks([][]uint64{v}) {
						measure(name+suffix, id*1000+j, u, "")
					}
				}
			}
		}
	}
}
func measure(name string, id int, x []uint64, part string) {
	if len(x) == 0 {
		return
	}
	var t [13]int
	var y [limit]uint64
	var w worker
	w.s.predict = true
	var d []byte
	for _, v := range blocks([][]uint64{x}) {
		a := collect(v)
		s := stream{}
		b := s.write(v, a)
		must(readPath(b, y[:len(v)]) && slices.Equal(v, y[:len(v)]))
		d, _ = w.fast(d, v, true)
		t[0]++
		if b[1] == 0 {
			t[1]++
		}
		ds, do := s.before-s.delta, s.oldOrder-s.newOrder
		for i, z := range []int{ds + do, do, ds, 0} {
			size := 14 + min(len(v)*8, (s.pos+z+7)/8)
			t[i+2] += size
			if i == 3 {
				must(size == len(b))
			} else if os.Args[2] == "sample" {
				e := stream{plainSet: i != 1, plainOrder: i != 2}
				f := e.write(v, collect(v))
				dec := stream{plainSet: i != 1, plainOrder: i != 2}
				must(len(f) == size && dec.read(f, y[:len(v)]) && slices.Equal(v, y[:len(v)]))
			}
		}
		t[6] += len(d)
		t[7] += s.uses
		t[8] += s.nodes
		t[9] += ds
		t[10] += do
		t[11] += s.end[0]
		t[12] += s.pos - s.end[2]
	}
	fmt.Printf("%s,%d,%d", name, id, len(x))
	for _, z := range t {
		fmt.Printf(",%d", z)
	}
	fmt.Println()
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
