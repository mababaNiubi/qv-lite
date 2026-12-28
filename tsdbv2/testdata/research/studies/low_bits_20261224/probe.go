//go:build ignore

package main

import (
	"fmt"
	"math"
	"math/bits"
	"os"
)

type model [2]int

func (m *model) save(bit uint32) float64 {
	v := math.Log2(float64(m[bit]*2+1) / float64(m[0]+m[1]+1))
	m[bit]++
	return v
}

type stat struct {
	n, rows, low, sign, bottom, top, middle, seen, repeat, back, delta, rounded int
	kt, wide, history, signGain, bottomGain, topGain, middleGain                float64
}

func (c *stat) measure(x []uint64, s *scratch, b []byte, z cost) {
	c.n += len(x)
	if b[1] == 0 || b[1] == constant {
		return
	}
	c.rows += len(x)
	p := b[z.Head+z.Grid+z.Mask:][:z.Low]
	var simple [32]model
	var cond [32][32]model
	var hist [32][4]model
	var acc uint64
	var used uint
	var q, prev, prev2, previousDelta int32
	var last uint32
	values := make(map[int32]bool)
	deltas := make(map[int32]bool)
	for i, w := range s.widths[:len(x)] {
		var u uint32
		if w > 0 {
			r := uint(w - 1)
			for used < r {
				acc |= uint64(p[0]) << used
				p = p[1:]
				used += 8
			}
			u = (1 << r) | uint32(acc)&((1<<r)-1)
			acc >>= r
			used -= r
			c.low += int(r)
			for j := 0; j < int(r); j++ {
				bit := u >> j & 1
				c.kt += simple[j].save(bit)
				c.wide += cond[w][j].save(bit)
				ctx := ((last >> j) & 1) | (((uint32(q) >> j) & 1) << 1)
				if j == 0 {
					ctx = (last & 1)
					if previousDelta == 0 {
						ctx = 2
					}
				}
				gain := hist[j][ctx].save(bit)
				c.history += gain
				switch {
				case j == 0:
					c.sign++
					c.signGain += gain
				case j <= 3:
					c.bottom++
					c.bottomGain += gain
				case j >= int(r)-2:
					c.top++
					c.topGain += gain
				default:
					c.middle++
					c.middleGain += gain
				}
			}
		}
		d := int32(u>>1) ^ -int32(u&1)
		prev2, prev, q = prev, q, q+d
		if i > 0 && d != 0 {
			weight := max(0, bits.Len32(u)-1)
			if values[q] {
				c.seen += weight
			}
			if deltas[d] {
				c.repeat += weight
			}
			if q == prev2 {
				c.back += weight
			}
			if d == previousDelta {
				c.delta += weight
			}
			if s.q[i]%10 == 0 {
				c.rounded += weight
			}
		}
		values[q] = true
		deltas[d] = true
		previousDelta = d
		last = u
	}
	must(len(p) == 0)
}
func main() {
	fmt.Println("name,id,n,rows,low,sign,bottom,top,middle,seen,repeat,back,delta,rounded,kt,width,history,signGain,bottomGain,topGain,middleGain")
	for _, name := range []string{"field", "bdg"} {
		var s scratch
		s.predict = true
		var b []byte
		for id, x := range read(os.Args[1], name, false) {
			if len(x) == 0 {
				continue
			}
			var c stat
			for _, a := range blocks([][]uint64{x}) {
				var z cost
				b, z = s.encode(b, a, true)
				c.measure(a, &s, b, z)
			}
			fmt.Printf("%s,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%.3f,%.3f,%.3f,%.3f,%.3f,%.3f,%.3f\n", name, id, c.n, c.rows, c.low, c.sign, c.bottom, c.top, c.middle, c.seen, c.repeat, c.back, c.delta, c.rounded, c.kt, c.wide, c.history, c.signGain, c.bottomGain, c.topGain, c.middleGain)
		}
	}
}
