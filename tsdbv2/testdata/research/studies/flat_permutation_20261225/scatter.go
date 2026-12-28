//go:build ignore

package main

import (
	"hash/crc32"
	"math/bits"
)

func (b *batch) scatter(w *writer, a support) {
	var stack [12]node
	t := 1
	stack[0] = node{0, len(a.freq), 0, len(a.order), 0}
	for t != 0 {
		t--
		q := stack[t]
		start, n, base, k := q.start, q.n, q.base, q.k
		src, dst := a.order, b.aux[:len(a.order)]
		if q.depth&1 != 0 {
			src, dst = dst, src
		}
		if n == 2 {
			w.put(uint64(src[start]-base), 1)
			continue
		}
		m := k >> 1
		h := b.index[base+m] - start
		dst = dst[start : start+n]
		cursors := [2]int{h, 0}
		for i, v := range src[start : start+n] {
			side := uint64(v-base-m) >> 63
			b.pos[cursors[1]] = uint64(i)
			dst[cursors[side]] = v
			cursors[side]++
		}
		if n <= 64 && (q.depth >= 3 || n < 32) {
			var rank uint64
			for j, v := range b.pos[:h] {
				rank += choose[v][j+1]
			}
			w.put(rank, bits.Len64(choose[n][h]-1))
		} else {
			b.groupRank(w, b.pos[:h], n, q.depth)
		}
		if k-m > 1 {
			stack[t] = node{base + m, k - m, start + h, n - h, q.depth + 1}
			t++
		}
		if m > 1 {
			stack[t] = node{base, m, start, h, q.depth + 1}
			t++
		}
	}
}
func (b *batch) frame2(x []uint64, a support) []byte {
	k, r := len(a.ids), len(a.order)
	w := writer{buf: b.out[10:]}
	b.members(&w, a.ids[:a.a])
	w.domain64(a.ids[a.a:], 64)
	w.set(a.cut, uint64(len(x)-1), 0)
	if k == 2 {
		w.put(uint64(a.order[0]), 1)
	} else if k > 2 {
		t := 0
		for i, f := range a.freq {
			b.index[i] = t
			t += f
			b.marks[i] = uint64(t - 1)
		}
		w.set(b.marks[:k-1], uint64(r-1), 0)
		b.scatter(&w, a)
	}
	buf := b.out[:10]
	buf[0] = 0xA3
	buf[1] = 1
	le.PutUint16(buf[2:], uint16(len(x)))
	le.PutUint16(buf[4:], uint16(k))
	le.PutUint16(buf[6:], uint16(a.a))
	le.PutUint16(buf[8:], uint16(r))
	cost := (w.pos + 7) / 8
	if cost >= len(x)*8 {
		buf[1] = 0
		for _, v := range x {
			buf = le.AppendUint64(buf, v)
		}
	} else {
		buf = buf[:10+cost]
	}
	return le.AppendUint32(buf, crc32.ChecksumIEEE(buf))
}
