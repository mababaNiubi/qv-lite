package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"time"
	"unsafe"
)

type input struct {
	Path   string
	Groups []struct{ IDs []int }
}

func must(ok bool) {
	if !ok {
		panic("check failed")
	}
}
func read(root, name string, full bool) [][]uint64 {
	var in input
	b, e := os.ReadFile(filepath.Join(root, name+".json"))
	must(e == nil && json.Unmarshal(b, &in) == nil)
	a, e := os.ReadFile(in.Path)
	must(e == nil && string(a[:4]) == "PAN1")
	n := int(le.Uint32(a[4:]))
	tags := make([][]uint64, n)
	chosen := make([]bool, n)
	if full {
		for i := range chosen {
			chosen[i] = true
		}
	} else {
		for _, g := range in.Groups {
			for _, i := range g.IDs {
				chosen[i] = true
			}
		}
	}
	p := 16
	for range n {
		p += 2 + int(le.Uint16(a[p:]))
	}
	must(len(a)-p == 20*int(le.Uint64(a[8:])))
	for ; p < len(a); p += 20 {
		i := le.Uint32(a[p+8:])
		if chosen[i] {
			tags[i] = append(tags[i], le.Uint64(a[p+12:]))
		}
	}
	return tags
}
func blocks(tags [][]uint64) [][]uint64 {
	var parts [][]uint64
	for _, line := range tags {
		for len(line) > 0 {
			n := min(len(line), limit)
			parts = append(parts, line[:n])
			line = line[n:]
		}
	}
	return parts
}
func main() {
	runtime.GOMAXPROCS(1)
	root := os.Args[1]
	full := os.Args[2] == "full"
	fmt.Fprintln(os.Stderr, "scratch", unsafe.Sizeof(scratch{}))
	fmt.Println("panel,rank,id,n,blocks,bytes,header,grid,mask,table,ans,low,repair,raw,wide,constant,ranked")
	var s scratch
	s.predict = len(os.Args) > 3
	var buf []byte
	var y [limit]uint64
	files, e := filepath.Glob(filepath.Join(root, "*.json"))
	must(e == nil && len(files) == 11)
	for _, f := range files {
		name := filepath.Base(f)
		name = name[:len(name)-5]
		if full && name != "field" && name != "bdg" {
			continue
		}
		tags := read(root, name, full)
		for _, rank := range []bool{false, true} {
			if s.predict && !rank {
				continue
			}
			for id, x := range tags {
				if len(x) == 0 {
					continue
				}
				var z cost
				var size, n, w, cnt, r int
				for _, v := range blocks([][]uint64{x}) {
					var a cost
					buf, a = s.encode(buf, v, rank)
					verify(buf, v, y[:len(v)])
					size += len(buf)
					n++
					z.Head += a.Head
					z.Grid += a.Grid
					z.Mask += a.Mask
					z.Table += a.Table
					z.ANS += a.ANS
					z.Low += a.Low
					z.Repair += a.Repair
					z.Raw += a.Raw
					if buf[1]&wide != 0 {
						w += len(v)
					}
					if buf[1] == constant {
						cnt += len(v)
					}
					if buf[1]&ranked != 0 {
						r += len(v)
					}
				}
				must(size == z.Head+z.Grid+z.Mask+z.Table+z.ANS+z.Low+z.Repair+z.Raw)
				fmt.Printf("%s,%t,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d\n", name, rank, id, len(x), n, size, z.Head, z.Grid, z.Mask, z.Table, z.ANS, z.Low, z.Repair, z.Raw, w, cnt, r)
			}
		}
		if name == "field" || name == "bdg" {
			parts := blocks(tags)
			runtime.GC()
			for _, rank := range []bool{false, true} {
				if s.predict && !rank {
					continue
				}
				rows, total := 0, 0
				start := time.Now()
				for pass := 0; pass == 0 || time.Since(start) < 500*time.Millisecond; pass++ {
					for _, x := range parts {
						buf, _ = s.encode(buf, x, rank)
						rows += len(x)
						total += len(buf)
					}
				}
				fmt.Fprintln(os.Stderr, name, rank, rows, total, float64(time.Since(start).Nanoseconds())/float64(rows))
			}
		}

	}
}
