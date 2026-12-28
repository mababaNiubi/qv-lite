package main

import (
	"math"
	"math/rand"
	"testing"
)

func TestRound(t *testing.T) {
	var s scratch
	s.predict = true
	var b []byte
	r := rand.New(rand.NewSource(42))
	modes := map[byte]int{}
	for n := 1; n <= 1024; n++ {
		x := make([]uint64, n)
		y := make([]uint64, n)
		for typ := range 9 {
			for i := range x {
				v := r.Intn(20000) - 10000
				switch typ {
				case 0:
					x[i] = r.Uint64()
				case 1:
					x[i] = math.Float64bits(float64(v) / 10000)
				case 2:
					x[i] = math.Float64bits(float64(float32(float64(v) / 10)))
				case 3:
					x[i] = math.Float64bits(float64(v*100+i%3) / 10000)
				case 4:
					x[i] = []uint64{1 << 63, 0, 0x7ff8000000001234, 0x7ff0000000000000, 0xfff0000000000000, 1, 0x7fefffffffffffff}[i%7]
				case 5:
					x[i] = 1 << 63
				case 6:
					x[i] = math.Float64bits(float64(i) / 100)
					if i%29 == 0 {
						x[i] = r.Uint64()
					}
				case 8:
					x[i] = math.Float64bits(math.Round((float64(3000+v%1000)/300)*1e13) / 1e13)
				case 7:
					x[i] = math.Float64bits(float64(r.Intn(1<<30)) / 10000)
				}
			}
			for _, rank := range []bool{false, true} {
				var c cost
				b, c = s.encode(b, x, rank)
				modes[b[1]]++
				if len(b) != c.Head+c.Grid+c.Mask+c.Table+c.ANS+c.Low+c.Repair+c.Raw {
					t.Fatal("bill")
				}
				verify(b, x, y)
				if decode(b[:len(b)-1], y) {
					t.Fatal("truncation")
				}
				b[len(b)-1] ^= 1
				if decode(b, y) {
					t.Fatal("crc")
				}
			}
		}
	}
	t.Log(modes)
}
