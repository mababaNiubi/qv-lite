//go:build ignore

package main

// Arithmetic coder from compression_gap_20261223/go_cdvf, with fixed count storage.
type bitOut struct {
	buf  []byte
	cur  byte
	used uint8
}

func (b *bitOut) put(x uint32) {
	b.cur = (b.cur << 1) | byte(x&1)
	b.used++
	if b.used == 8 {
		b.buf = append(b.buf, b.cur)
		b.cur = 0
		b.used = 0
	}
}

func (b *bitOut) flush() []byte {
	if b.used > 0 {
		b.cur <<= (8 - b.used)
		b.buf = append(b.buf, b.cur)
		b.cur = 0
		b.used = 0
	}
	return b.buf
}

type bitIn struct {
	data []byte
	pos  int
	cur  byte
	left uint8
}

func (r *bitIn) get() uint32 {
	if r.left == 0 {
		if r.pos >= len(r.data) {
			return 0
		}
		r.cur = r.data[r.pos]
		r.pos++
		r.left = 8
	}
	x := uint32((r.cur >> 7) & 1)
	r.cur <<= 1
	r.left--
	return x
}

type arEnc struct {
	low, high uint64
	pending   uint32
	out       bitOut
}

func (a *arEnc) emit(bit uint32) {
	a.out.put(bit)
	for i := uint32(0); i < a.pending; i++ {
		a.out.put(1 - bit)
	}
	a.pending = 0
}

func (a *arEnc) encode(cum, freq, total uint32) {
	r := a.high - a.low + 1
	a.high = a.low + (r*uint64(cum+freq))/uint64(total) - 1
	a.low = a.low + (r*uint64(cum))/uint64(total)
	for {
		if a.high < 0x80000000 {
			a.emit(0)
		} else if a.low >= 0x80000000 {
			a.emit(1)
			a.low -= 0x80000000
			a.high -= 0x80000000
		} else if a.low >= 0x40000000 && a.high < 0xC0000000 {
			a.pending++
			a.low -= 0x40000000
			a.high -= 0x40000000
		} else {
			break
		}
		a.low = (a.low << 1) & 0xFFFFFFFF
		a.high = ((a.high << 1) | 1) & 0xFFFFFFFF
	}
}

func (a *arEnc) finish() []byte {
	a.pending++
	if a.low < 0x40000000 {
		a.emit(0)
	} else {
		a.emit(1)
	}
	return a.out.flush()
}

type arDec struct {
	low, high, code uint64
	in              bitIn
}

func newArDec(data []byte) *arDec {
	d := &arDec{high: 0xFFFFFFFF, in: bitIn{data: data}}
	for i := 0; i < 32; i++ {
		d.code = ((d.code << 1) | uint64(d.in.get())) & 0xFFFFFFFF
	}
	return d
}

func (d *arDec) at(t uint32) uint32 {
	return uint32(((d.code-d.low+1)*uint64(t) - 1) / (d.high - d.low + 1))
}
func (d *arDec) take(cum, f, t uint32) {
	r := d.high - d.low + 1
	d.high = d.low + r*uint64(cum+f)/uint64(t) - 1
	d.low += r * uint64(cum) / uint64(t)

	for {
		if d.high < 0x80000000 {
		} else if d.low >= 0x80000000 {
			d.low -= 0x80000000
			d.high -= 0x80000000
			d.code -= 0x80000000
		} else if d.low >= 0x40000000 && d.high < 0xC0000000 {
			d.low -= 0x40000000
			d.high -= 0x40000000
			d.code -= 0x40000000
		} else {
			break
		}
		d.low = (d.low << 1) & 0xFFFFFFFF
		d.high = ((d.high << 1) | 1) & 0xFFFFFFFF
		d.code = ((d.code << 1) | uint64(d.in.get())) & 0xFFFFFFFF
	}
}
