//go:build ignore

package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"
)

func full(root, name string) {
	data, err := os.ReadFile(filepath.Join(root, name+".json"))
	if err != nil {
		panic(err)
	}
	var in struct{ Path string }
	if json.Unmarshal(data, &in) != nil {
		panic("path")
	}
	a, err := os.ReadFile(in.Path)
	if err != nil {
		panic(err)
	}
	lines := make([][]uint64, int(le.Uint32(a[4:])))
	p := 16
	for range lines {
		p += 2 + int(le.Uint16(a[p:]))
	}
	for ; p < len(a); p += 20 {
		i := le.Uint32(a[p+8:])
		lines[i] = append(lines[i], le.Uint64(a[p+12:]))
	}
	for _, k := range []int{1024, 4096} {
		var points, blocks, size, raw, side, hit, near, line int
		var en, de time.Duration
		for _, x := range lines {
			seen := map[uint64]int{}
			for j, w := range x {
				if prev, ok := seen[w]; ok {
					line++
					if j/k == prev/k {
						hit++
						if j-prev <= 16 {
							near++
						}
					}
				}
				seen[w] = j
			}
			for len(x) > 0 {
				v := x[:min(len(x), k)]
				x = x[len(v):]
				t := time.Now()
				b := encode(v, 2)
				en += time.Since(t)
				t = time.Now()
				y := decode(b)
				de += time.Since(t)
				if !slices.Equal(v, y) {
					panic("mismatch")
				}
				points += len(v)
				blocks++
				size += len(b)
				if b[1] == 0 {
					raw++
				} else {
					side += int(le.Uint16(b[6:]))
				}
			}
		}
		if uint64(points) != le.Uint64(a[8:]) {
			panic("rows")
		}
		fmt.Printf("%s,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d\n", name, k, points, blocks, size, raw, side, line, hit, near, en, de)
	}
}
func main() {
	fmt.Println("panel,size,points,blocks,bytes,raw,side,line,hit,near,encns,decns")
	var wg sync.WaitGroup
	for _, n := range []string{"field", "bdg"} {
		wg.Add(1)
		go func() { defer wg.Done(); full(os.Args[1], n) }()
	}
	wg.Wait()
}
