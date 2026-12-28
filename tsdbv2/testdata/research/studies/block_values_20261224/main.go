package main

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"time"
	"unsafe"
)

type input struct {
	Path   string
	Groups []struct{ IDs []int }
}

func check(v bool) {
	if !v {
		panic("check failed")
	}
}
func main() {
	root := os.Args[1]
	fmt.Fprintln(os.Stderr, "state bytes", unsafe.Sizeof(state{}))
	rng := rand.New(rand.NewSource(2412))
	for _, n := range []int{1, 16, 256, 1024, 4096} {
		for _, mode := range []int{1, 2} {
			for t := 0; t < 3; t++ {
				x := make([]uint64, n)
				for j := range x {
					switch t {
					case 0:
						x[j] = rng.Uint64()
					case 1:
						x[j] = []uint64{0, 1, 1 << 63, 0x7ff0000000000000, 0x7ff8000000000001, 0xfff0000000000000, 0x7fefffffffffffff, 0x3ff199999999999a}[j%8]
					case 2:
						if j%31 == 0 {
							x[j] = rng.Uint64()
						}
					}
				}
				b := encode(x, mode)
				check(slices.Equal(x, decode(b)))
				check(decode(b[:len(b)-1]) == nil)
				b[len(b)-1] ^= 1
				check(decode(b) == nil)
			}
		}
	}
	files, _ := filepath.Glob(filepath.Join(root, "*.json"))
	check(len(files) == 11)
	fmt.Println("panel,size,mode,group,points,blocks,bytes,rawblocks,side,encns,decns")
	for _, f := range files {
		data, err := os.ReadFile(f)
		check(err == nil)
		var in input
		check(json.Unmarshal(data, &in) == nil)
		tags := map[int][]uint64{}
		for _, g := range in.Groups {
			for _, i := range g.IDs {
				tags[i] = nil
			}
		}
		a, err := os.ReadFile(in.Path)
		check(err == nil && string(a[:4]) == "PAN1")
		p := 16
		for i := 0; i < int(le.Uint32(a[4:])); i++ {
			p += 2 + int(le.Uint16(a[p:]))
		}
		check(uint64(len(a)-p) == 20*le.Uint64(a[8:]))
		for ; p < len(a); p += 20 {
			i := int(le.Uint32(a[p+8:]))
			if v, ok := tags[i]; ok {
				tags[i] = append(v, le.Uint64(a[p+12:]))
			}
		}
		for _, k := range []int{256, 1024, 4096} {
			for _, mode := range []int{1, 2} {
				for j, g := range in.Groups {
					var points, blocks, size, raw, side int
					var en, de time.Duration
					for _, i := range g.IDs {
						for x := tags[i]; len(x) > 0; {
							v := x[:min(len(x), k)]
							x = x[len(v):]
							t := time.Now()
							b := encode(v, mode)
							en += time.Since(t)
							t = time.Now()
							y := decode(b)
							de += time.Since(t)
							check(slices.Equal(v, y))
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
					name := filepath.Base(f)
					fmt.Printf("%s,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d\n", name[:len(name)-5], k, mode, j, points, blocks, size, raw, side, en, de)
				}
			}
		}
		fmt.Fprintln(os.Stderr, filepath.Base(f))
	}
}
