//go:build ignore

package main

import (
	"fmt"
	"os"
	"runtime"
	"slices"
	"time"
)

func main() {
	runtime.GOMAXPROCS(1)
	fmt.Println("name,n,domain,cuts,counts,order,bytes,round,dual,enc,dec")
	for _, name := range []string{"field", "bdg", "parking", "meter.csv"} {
		parts := blocks(read(os.Args[1], "field", false))
		if name == "meter.csv" {
			external()
			parts = meter
		} else if name != "field" {
			parts = blocks(read(os.Args[1], name, name == "parking"))
		}
		var w worker
		w.s.predict = true
		var b []byte
		var y [limit]uint64
		data := make([][]byte, len(parts))
		var z [4]int
		size, n := 0, 0
		for i, x := range parts {
			n += len(x)
			a := collect(x)
			data[i] = writePath(x, a)
			must(readPath(data[i], y[:len(x)]) && slices.Equal(x, y[:len(x)]))
			size += len(data[i])
			must(data[i][1] == 1)
			a = collect(x)
			var s stream
			s.path(&a, len(x))
			must(slices.Equal(s.b, data[i][10:len(data[i])-4]))
			z[0] += s.end[0]
			z[1] += s.end[1] - s.end[0]
			z[2] += s.end[2] - s.end[1]
			z[3] += s.pos - s.end[2]
		}
		for round := range 3 {
			var t [3]float64
			for j := range 3 {
				mode := (round + j) % 3
				start := time.Now()
				rows := 0
				for rows < 400000 || time.Since(start) < 100*time.Millisecond {
					for i, x := range parts {
						switch mode {
						case 0:
							b, _ = w.fast(b, x, true)
						case 1:
							must(len(writePath(x, collect(x))) == len(data[i]))
						case 2:
							must(readPath(data[i], y[:len(x)]))
						}
					}
					rows += n
				}
				t[mode] = float64(time.Since(start).Nanoseconds()) / float64(rows)
			}
			fmt.Printf("%s,%d,%d,%d,%d,%d,%d,%d,%.2f,%.2f,%.2f\n", name, n, z[0], z[1], z[2], z[3], size, round, t[0], t[1], t[2])
		}
	}
}

var meter [][]uint64

func measure(name string, id int, x []uint64, part string) {
	if name == "meter.csv" {
		meter = blocks([][]uint64{x})
	}
}
