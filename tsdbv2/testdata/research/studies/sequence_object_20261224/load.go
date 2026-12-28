//go:build ignore

package main

import (
	"encoding/json"

	"os"
	"path/filepath"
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
