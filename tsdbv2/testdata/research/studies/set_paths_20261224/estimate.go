//go:build ignore

package main

import (
	"fmt"
	"os"
)

func main() {
	must(os.Args[2] == "train")
	fmt.Println("name,id,n,header,domain,boundaries,counts,order,dual")
	panels()
}
func measure(name string, id int, x []uint64, part string) {
	if len(x) == 0 {
		return
	}
	var a, b, c, d float64
	var w worker
	w.s.predict = true
	h, old := 0, 0
	for _, v := range blocks([][]uint64{x}) {
		s := collect(v)
		t, u, f, p := s.prices(len(v))
		a += t
		b += u
		c += f
		d += p
		h += 14
		raw, _ := w.fast(nil, v, true)
		old += len(raw)
	}
	fmt.Printf("%s,%d,%d,%d,%.2f,%.2f,%.2f,%.2f,%d\n", name, id, len(x), h, a/8, b/8, c/8, d/8, old)
}
