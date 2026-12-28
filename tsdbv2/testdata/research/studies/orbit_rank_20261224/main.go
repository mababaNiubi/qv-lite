//go:build ignore

package main

import (
	"fmt"
	"math/big"
	"math/rand"
	"os"
	"runtime"
	"slices"
	"time"
)

func check() {
	var total int
	for n := 0; n <= 16; n++ {
		for w := uint64(0); w <= mask(n); w++ {
			h := 0
			for v := w; v != 0; v &= v - 1 {
				h++
			}
			z := rankSet([]uint64{w}, n, h)
			var s [1]uint64
			must(unrank(s[:], n, h, z) && s[0] == w)
			total++
		}
	}
	var o orbit
	var b []byte
	var modes [4]int
	r := rand.New(rand.NewSource(513))
	for n := 1; n <= limit; n++ {
		for j := 0; j < 8; j++ {
			x := make([]uint64, n)
			y := make([]uint64, n)
			for i := range x {
				if i > 0 {
					x[i] = x[i-1]
				}
				switch j {
				case 0:
					x[i] = r.Uint64()
				case 1:
					x[i] = 0xfff8000000000011
				case 2:
					x[i] = uint64(i%2) << 63
				case 3, 4, 5, 6:
					if r.Intn([]int{1, 1, 1, 3, 17, 250, 1024}[j]) == 0 {
						x[i] ^= 1 << 63
					}
				case 7:
					x[i] = []uint64{0, 1, 0, 0x7ff0000000000000, 0x7ff800000000005a}[(i/3)%5]
				}
			}
			p, t := o.detect(x)
			b = o.encode(b, x, p, t)
			modes[b[1]]++
			must(slices.Equal(b, o.encode(nil, x, p, t)))
			must(recoverOrbit(b, y) && slices.Equal(x, y))
			must(!recoverOrbit(b[:len(b)-1], y))
			b[8] ^= 2
			must(!recoverOrbit(b, y))
		}
	}
	fmt.Println("subsets,raw,global,local,bitmap")
	fmt.Printf("%d,%d,%d,%d,%d\n", total, modes[0], modes[1], modes[2], modes[3])
}
func main() {
	runtime.GOMAXPROCS(1)
	switch os.Args[2] {
	case "check":
		check()
		return
	case "bench":
		bench()
		return
	}
	fmt.Println("name,id,n,blocks,const,cycle,cyclepts,raw,total,dual,optional,cycleGain,win,template,index,ideal,global,local,bitmap")
	must(os.Args[2] == "train" || os.Args[2] == "rectfinal")
	panels()
	if os.Args[2] != "train" {
		external()
		controls()
		examples()
	}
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
func measure(name string, id int, x []uint64, part string) {
	if len(x) == 0 {
		return
	}
	var o orbit
	var w worker
	w.s.predict = true
	var b, d []byte
	var y [limit]uint64
	var z [16]int
	for _, v := range blocks([][]uint64{x}) {
		n := len(v)
		p, r := o.detect(v)
		b = o.encode(b, v, p, r)
		must(recoverOrbit(b, y[:n]) && slices.Equal(v, y[:n]))
		d, _ = w.fast(d, v, true)
		must(restoreBlock(d, y[:n]) && slices.Equal(v, y[:n]))
		z[0]++
		if b[1] == 0 {
			z[4]++
		} else if p == 1 {
			z[1]++
		} else {
			z[2]++
			z[3] += n
			z[8] += max(0, len(d)-len(b))
			if len(b) < len(d) {
				z[9]++
			}
			z[10] += 8 * p
			z[11] += len(b) - 12 - 8*p
			var choices big.Int
			choices.Binomial(int64(n-1), int64(r))
			choices.Sub(&choices, big.NewInt(1))
			z[12] += (choices.BitLen() + 7) / 8
			z[12+int(b[1])]++
		}
		z[5] += len(b)
		z[6] += len(d)
		z[7] += min(len(d), len(b))
	}
	fmt.Printf("%s,%d,%d", name, id, len(x))
	for _, a := range z {
		fmt.Printf(",%d", a)
	}
	fmt.Println()
}
func bench() {
	fmt.Println("name,round,mode,points,nspt,bytes")
	for _, name := range []string{"field", "bdg", "parking", "room-jitter"} {
		parts := blocks(read(os.Args[1], name, name != "field" && name != "bdg"))
		var o orbit
		var w worker
		w.s.predict = true
		var b, d []byte
		for round := range 3 {
			for j := range 3 {
				mode := (round + j) % 3
				n, size := 0, 0
				start := time.Now()
				for n < 2000000 {
					for _, v := range parts {
						n += len(v)
						if mode == 0 {
							d, _ = w.fast(d, v, true)
							size += len(d)
							continue
						}
						p, r := o.detect(v)
						if mode == 1 {
							b = o.encode(b, v, p, r)
							size += len(b)
							continue
						}
						d, _ = w.fast(d, v, true)
						if p > 1 {
							b = o.encode(b, v, p, r)
							size += min(len(b), len(d))
						} else {
							size += len(d)
						}
					}
				}
				fmt.Printf("%s,%d,%d,%d,%.3f,%d\n", name, round, mode, n, float64(time.Since(start).Nanoseconds())/float64(n), size)
			}
		}
	}
}
