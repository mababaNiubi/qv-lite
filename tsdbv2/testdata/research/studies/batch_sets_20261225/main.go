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
	prep()
	if os.Args[2] == "check" {
		check()
		return
	}
	must(os.Args[2] == "rectfinal" || os.Args[2] == "sample")
	fmt.Println("name,id,n,blocks,bytes,b3,g3,b4,g4,raw")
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
			compare(x, b)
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

var buf batch

func compare(x []uint64, ref []byte) (pp [2]pool) {
	a := buf.group(x)
	b := buf.frame(x, a, &pp)
	if !slices.Equal(b, ref) {
		panic(fmt.Sprintf("mismatch n=%d bytes=%d ref=%d", len(x), len(b), len(ref)))
	}
	return
}
func pooled(p *pool) int {
	if p.n < 32 {
		return 0
	}
	var s stream
	s.island(p.pos[:p.h], p.n, 0)
	if s.nodes == 0 || s.pos >= p.bits {
		return 0
	}
	var y [limit]uint64
	z := stream{reading: true, b: s.b}
	z.island(y[:p.h], p.n, 0)
	must(z.pos == s.pos && slices.Equal(p.pos[:p.h], y[:p.h]))
	return p.bits - s.pos
}
func measure(name string, id int, x []uint64, part string) {
	if len(x) == 0 {
		return
	}
	var t [7]int
	var y [limit]uint64
	for _, v := range blocks([][]uint64{x}) {
		b := writePath(v, collect(v))
		pp := compare(v, b)
		must(readPath(b, y[:len(v)]) && slices.Equal(v, y[:len(v)]))
		t[0]++
		t[1] += len(b)
		if b[1] == 0 {
			t[6]++
			continue
		}
		for i := range pp {
			t[2+2*i] += pp[i].bits
			t[3+2*i] += pooled(&pp[i])
		}
	}
	fmt.Printf("%s,%d,%d", name, id, len(x))
	for _, v := range t {
		fmt.Printf(",%d", v)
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
