package main

import (
	"encoding/binary"
	"fmt"
	"math"
)

func appendUv(dst []byte, x uint64) []byte { return binary.AppendUvarint(dst, x) }
func appendSv(dst []byte, x int64) []byte {
	z := uint64(x<<1) ^ uint64(x>>63)
	return binary.AppendUvarint(dst, z)
}
func readUv(b []byte, p int) (uint64, int, error) {
	if p >= len(b) {
		return 0, p, fmt.Errorf("eof uv")
	}
	v, n := binary.Uvarint(b[p:])
	if n <= 0 {
		return 0, 0, fmt.Errorf("bad uv at %d", p)
	}
	return v, n, nil
}
func readSv(b []byte, p int) (int64, int, error) {
	z, n, err := readUv(b, p)
	if err != nil {
		return 0, 0, err
	}
	x := int64(z >> 1)
	if z&1 != 0 {
		x = -x - 1
	}
	return x, n, nil
}
func uvLen(x uint64) int {
	n := 1
	for x >= 0x80 {
		x >>= 7
		n++
	}
	return n
}

// encodeTS follows the Python GC time-vector format:
// uv(n), mode byte (1 constant, 2 first-diff, 3 second-diff, 4 single),
// sv(first-base), then for n>=2 uv(g); mode data.
func encodeTS(ts []int64, base int64) []byte {
	n := len(ts)
	if n == 1 {
		out := appendUv(nil, 1)
		out = append(out, 4)
		out = appendSv(out, ts[0]-base)
		return out
	}
	var g int64
	for i := 1; i < n; i++ {
		d := ts[i] - ts[i-1]
		g = gcd64(g, d)
	}
	if g <= 0 {
		panic("zero ts gcd")
	}
	first := appendSv(nil, ts[0]-base)
	// candidate 1 constant
	constOK := true
	v := make([]int64, n-1)
	for i := 1; i < n; i++ {
		v[i-1] = (ts[i] - ts[i-1]) / g
		if v[i-1] != v[0] {
			constOK = false
		}
	}
	var best []byte
	if constOK {
		c := appendUv(nil, uint64(n)); c = append(c, 1); c = append(c, first...); c = appendUv(c, uint64(g)); best = c
	}
	// candidate 2 d1
	c := appendUv(nil, uint64(n)); c = append(c, 2); c = append(c, first...); c = appendUv(c, uint64(g))
	for _, x := range v {
		c = appendUv(c, uint64(x))
	}
	if best == nil || len(c) < len(best) {
		best = c
	}
	// candidate 3 d2
	c = appendUv(nil, uint64(n)); c = append(c, 3); c = append(c, first...); c = appendUv(c, uint64(g)); c = appendUv(c, uint64(v[0]))
	prev := v[0]
	for _, x := range v[1:] {
		c = appendSv(c, x-prev)
		prev = x
	}
	if len(c) < len(best) {
		best = c
	}
	return best
}

func gcd64(a, b int64) int64 {
	if a < 0 {
		a = -a
	}
	if b < 0 {
		b = -b
	}
	for b != 0 {
		a, b = b, a%b
	}
	return a
}

func decodeTS(blob []byte, base int64) ([]int64, error) {
	n64, nn, err := readUv(blob, 0)
	if err != nil { return nil, err }
	n := int(n64); p := nn
	if p >= len(blob) { return nil, fmt.Errorf("eof mode") }
	mode := blob[p]; p++
	firstRel, n, err := readSv(blob, p)
	if err != nil { return nil, err }
	p += n
	ts := make([]int64, 0, n64)
	ts = append(ts, base+firstRel)
	if n64 == 1 { return ts, nil }
	g64, n, err := readUv(blob, p)
	if err != nil { return nil, err }
	p += n
	g := int64(g64)
	switch mode {
	case 1:
		for uint64(len(ts)) < n64 { ts = append(ts, ts[len(ts)-1]+g) }
	case 2:
		for uint64(len(ts)) < n64 {
			x, n2, e := readUv(blob, p); if e != nil { return nil, e }; p += n2
			ts = append(ts, ts[len(ts)-1]+int64(x)*g)
		}
	case 3:
		v0, n2, e := readUv(blob, p); if e != nil { return nil, e }; p += n2
		prev := int64(v0)
		ts = append(ts, ts[len(ts)-1]+prev*g)
		for uint64(len(ts)) < n64 {
			d, n3, e := readSv(blob, p); if e != nil { return nil, e }; p += n3
			cur := prev + d
			ts = append(ts, ts[len(ts)-1]+cur*g)
			prev = cur
		}
	default:
		return nil, fmt.Errorf("bad ts mode %d", mode)
	}
	if p != len(blob) { return nil, fmt.Errorf("ts trailing bytes %d/%d", p, len(blob)) }
	return ts, nil
}

func minInt64(a, b int64) int64 { if a < b { return a }; return b }
func maxInt64(a, b int64) int64 { if a > b { return a }; return b }
var _ = math.MaxInt64
