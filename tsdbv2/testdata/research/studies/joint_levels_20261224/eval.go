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

func measure(name string, id int, x []uint64, part string) {
	if len(x) == 0 {
		return
	}
	var w worker
	w.s.predict = true
	var b []byte
	var y [limit]uint64
	n, base, dual, final, joint, win, worse, more, mask, payload, extra := 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0
	for _, v := range blocks([][]uint64{x}) {
		b, _ = w.s.encode(b, v, true)
		old := len(b)
		verify(b, v, y[:len(v)])
		b, _ = w.fast(b, v, true)
		prior := len(b)
		must(restoreBlock(b, y[:len(v)]) && slices.Equal(v, y[:len(v)]))
		var c cost
		b, c = w.merged(b, v, true)
		must(len(b) == c.Head+c.Grid+c.Mask+c.Table+c.ANS+c.Low+c.Repair+c.Raw)
		must(len(b) <= prior && len(b) <= old && decodeJoint(b, y[:len(v)]) && slices.Equal(v, y[:len(v)]))
		if b[1]&jointFlag != 0 {
			joint++
			win += len(v)
			mask += c.Mask
			payload += c.Low
			extra += c.Head + c.Grid + c.Repair
			must(!decodeJoint(b[:len(b)-1], y[:len(v)]))
			b[len(b)/2] ^= 1
			must(!decodeJoint(b, y[:len(v)]))
		}
		if len(b) > prior {
			worse++
			more += len(b) - prior
		}
		n++
		base += old
		dual += prior
		final += len(b)
	}
	fmt.Printf("%s,%s,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d\n", name, part, id, len(x), n, joint, win, base, dual, final, worse, more, mask, payload, extra)
}
func trials() {
	for mode, name := range []string{"alternating", "skew", "unequal", "ascending", "walk", "drifting", "random", "outlier", "switches", "dwell", "paired_hold", "partial_hold"} {
		r := rand.New(rand.NewSource(int64(123 + mode)))
		x := make([]uint64, 128*1024)
		k := 0
		for i := range x {
			switch mode {
			case 0:
				k = (i%2)*80 + i%10
			case 1:
				k = 0
				if i%4 == 0 {
					k = r.Intn(100)
				}
			case 2:
				k = r.Intn(111)
				if i%2 == 0 {
					k = r.Intn(3)
				}
			case 3:
				k = i % 101
			case 4:
				k = (k + 101 + r.Intn(9) - 4) % 101
			case 5:
				k = r.Intn(93)
			case 6:
				x[i] = r.Uint64()
				continue
			case 11:
				if r.Intn(5) < 3 {
					k = r.Intn(101)
				}
			case 10:
				if i%2 == 0 {
					k = r.Intn(101)
				}
			case 9:
				if r.Intn(2) == 0 {
					k = r.Intn(101)
				}
			case 8:
				k = 100 * (i % 2)
				if r.Intn(4) == 0 {
					k = r.Intn(101)
				}
			case 7:
				k = r.Intn(101)
				if i%256 == 0 {
					k = 154
				}
			}
			d := 139.8194
			if mode == 11 {
				d = 3141.59265
			}
			if mode == 5 {
				d += float64(i%1024) / 4096
			}
			x[i] = math.Float64bits(math.Round(float64(k)*d) / 1e4)
		}
		measure(name, mode, x, "stress")
	}
}
func main() {
	runtime.GOMAXPROCS(1)
	fmt.Println("name,part,id,n,blocks,joint,selected,base,dual,new,worse,more,mask,payload,extra")
	if os.Args[2] == "trial" || os.Args[2] == "guard" || os.Args[2] == "rectguard" || os.Args[2] == "fuseguard" {
		trials()
		for _, n := range []string{"field", "bdg"} {
			for i, x := range read(os.Args[1], n, false) {
				measure(n, i, x, "train")
			}
		}
	} else {
		panels()
		external()
		controls()
	}
}
