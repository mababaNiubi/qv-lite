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
	fmt.Fprintln(os.Stderr, "catalog", len(book))
	if os.Args[2] == "check" {
		check()
		return
	}
	fmt.Println("name,id,n,blocks,unique,literal,A,B,C,rawC,litbits")
	if os.Args[2] == "shuffle" {
		for _, name := range []string{"field", "bdg"} {
			r := rand.New(rand.NewSource(277))
			for i, x := range read(os.Args[1], name, false) {
				for _, v := range blocks([][]uint64{x}) {
					r.Shuffle(len(v), func(a, b int) { v[a], v[b] = v[b], v[a] })
				}
				measure(name, i, x, "shuffle")
			}
		}
		return
	}
	panels()
	if os.Args[2] != "train" {
		external()
		controls()
	}
}
func measure(name string, id int, x []uint64, part string) {
	if len(x) == 0 {
		return
	}
	var totals [3]int
	u, r, k, raw, bits := 0, 0, 0, 0, 0
	for _, v := range blocks([][]uint64{x}) {
		k++
		src := slices.Clone(v)
		a, width := catalog(v)
		seen := map[uint64]bool{}
		for i, w := range v {
			if !seen[w] {
				seen[w] = true
				u++
				if a[i] == ^uint64(0) {
					r++
					bits += 64
				} else {
					bits += width
				}
			}
		}
		for m := range 3 {
			b := frame(src, m, a, width)
			must(slices.Equal(v, src))
			y := make([]uint64, len(v))
			must(decode(b, y) && slices.Equal(y, v))
			if m == 2 && b[1] == 3 {
				raw++
			}
			totals[m] += len(b)
			must(!decode(b[:len(b)-1], y))
			b[8] ^= 1
			must(!decode(b, y))
		}
	}
	fmt.Printf("%s,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d\n", name, id, len(x), k, u, r, totals[0], totals[1], totals[2], raw, bits)
}

func check() {
	r := rand.New(rand.NewSource(3297))
	for n := 1; n <= limit; n++ {
		v := make([]uint64, n)
		for i := range v {
			switch n % 4 {
			case 0:
				v[i] = r.Uint64()
			case 1:
				v[i] = []uint64{1, 0, 1 << 63, 0xfff8000000001111, 0x7ff0000000000000, 0x7ff0000000000172}[i%6]
			case 2:
				v[i] = value(uint64(r.Intn(100)))
			case 3:
				if i%19 == 0 {
					v[i] = r.Uint64()
				}
			}
		}
		a, width := catalog(v)
		x := slices.Clone(v)
		for m := range 3 {
			b := frame(x, m, a, width)
			y := make([]uint64, n)
			must(decode(b, y) && slices.Equal(y, v) && slices.Equal(v, x))
		}
	}
	fmt.Println("panel,n,bytes,enc_nspt,dec_nspt")
	for _, name := range []string{"field", "bdg"} {
		parts := blocks(read(os.Args[1], name, false))
		data := make([][]byte, len(parts))
		n, total := 0, 0
		start := time.Now()
		for j, x := range parts {
			a, width := catalog(x)
			data[j] = frame(x, 2, a, width)
			n += len(x)
			total += len(data[j])
		}
		enc := time.Since(start)
		out := make([]uint64, limit)
		start = time.Now()
		for j, x := range parts {
			must(decode(data[j], out[:len(x)]))
		}
		fmt.Printf("%s,%d,%d,%.2f,%.2f\n", name, n, total, float64(enc.Nanoseconds())/float64(n), float64(time.Since(start).Nanoseconds())/float64(n))
	}
}
