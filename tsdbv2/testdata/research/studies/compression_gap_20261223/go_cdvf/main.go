package main

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"
)

type dfp struct {
	sign  uint8
	zero  bool
	raw   bool
	L     int
	e     int
	digs  [17]uint8
}

func parseDFP(w uint64) *dfp {
	sg := uint8(w >> 63)
	aw := w &^ (uint64(1) << 63)
	f := math.Float64frombits(aw)
	if aw == 0 {
		return &dfp{sign: sg, zero: true}
	}
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return &dfp{sign: sg, raw: true}
	}
	s := strconv.FormatFloat(f, 'e', -1, 64)
	ei := strings.IndexByte(s, 'e')
	mant := s[:ei]
	ep, _ := strconv.Atoi(s[ei+1:])
	dl := make([]uint8, 0, 20)
	after := 0
	seen := false
	for i := 0; i < len(mant); i++ {
		c := mant[i]
		if c == '.' {
			seen = true
			continue
		}
		dl = append(dl, c-'0')
		if seen {
			after++
		}
	}
	exp10 := ep - after
	for len(dl) > 1 && dl[len(dl)-1] == 0 {
		dl = dl[:len(dl)-1]
		exp10++
	}
	L := len(dl)
	if L > 17 {
		return &dfp{sign: sg, raw: true}
	}
	var b strings.Builder
	for _, d := range dl {
		b.WriteByte('0' + d)
	}
	b.WriteByte('e')
	b.WriteString(strconv.Itoa(exp10))
	pv, err := strconv.ParseFloat(b.String(), 64)
	if err != nil {
		return &dfp{sign: sg, raw: true}
	}
	if sg == 1 {
		pv = -pv
	}
	if math.Float64bits(pv) != w {
		return &dfp{sign: sg, raw: true}
	}
	d := &dfp{sign: sg, L: L, e: exp10 + L - 1}
	copy(d.digs[:], dl)
	return d
}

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

func (d *arDec) decode(m *model) int {
	r := d.high - d.low + 1
	val := ((d.code - d.low + 1) * uint64(m.total) - 1) / r
	cum := uint64(0)
	sym := 0
	for ; sym < len(m.counts); sym++ {
		f := uint64(m.counts[sym])
		if val < cum+f {
			break
		}
		cum += f
	}
	f := uint64(m.counts[sym])
	d.high = d.low + (r*(cum+f))/uint64(m.total) - 1
	d.low = d.low + (r*cum)/uint64(m.total)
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
	m.add(sym)
	return sym
}

type model struct {
	counts []uint16
	total  uint32
}

func newModel(k int) *model {
	c := make([]uint16, k)
	for i := range c {
		c[i] = 1
	}
	return &model{counts: c, total: uint32(k)}
}

func (m *model) add(sym int) {
	m.counts[sym] += 2
	m.total += 2
	if m.total > 32768 {
		var t uint32
		for i := range m.counts {
			m.counts[i] = uint16(max(1, (int(m.counts[i])+1)/2))
			t += uint32(m.counts[i])
		}
		m.total = t
	}
}

func (m *model) enc(ac *arEnc, sym int) {
	cum := uint32(0)
	for i := 0; i < sym; i++ {
		cum += uint32(m.counts[i])
	}
	ac.encode(cum, uint32(m.counts[sym]), m.total)
	m.add(sym)
}

type reader struct {
	nt  int
	rows int
	bits [][]uint64
	cnt []int
}

func readPanBits(path string) *reader {
	f, err := os.Open(path)
	if err != nil {
		panic(err)
	}
	defer f.Close()
	br := bufio.NewReaderSize(f, 1<<20)
	var hdr [16]byte
	if _, err := io.ReadFull(br, hdr[:]); err != nil {
		panic(err)
	}
	nt := int(binary.LittleEndian.Uint32(hdr[4:8]))
	rows := int(binary.LittleEndian.Uint64(hdr[8:16]))
	for i := 0; i < nt; i++ {
		var l [2]byte
		io.ReadFull(br, l[:])
		n := int(binary.LittleEndian.Uint16(l[:]))
		io.CopyN(io.Discard, br, int64(n))
	}
	r := &reader{nt: nt, rows: rows, bits: make([][]uint64, nt), cnt: make([]int, nt)}
	var rb [20]byte
	for i := 0; i < rows; i++ {
		io.ReadFull(br, rb[:])
		sid := int(binary.LittleEndian.Uint32(rb[8:12]))
		w := binary.LittleEndian.Uint64(rb[12:20])
		r.bits[sid] = append(r.bits[sid], w)
		r.cnt[sid]++
	}
	return r
}

func putUvarint(dst []byte, x uint64) []byte {
	for x >= 128 {
		dst = append(dst, byte(x)|0x80)
		x >>= 7
	}
	dst = append(dst, byte(x))
	return dst
}

func digitsContext(j, cprev, p1j, p1prev, p1next, p2j, L int) uint64 {
	cc := (((cprev*11+p1j)*11+p1prev)*11 + p2j)
	cd := ((cc*18 + L)*11 + p1next)
	return (uint64(j) << 32) | uint64(cd)
}

func getModel[K any](m map[uint64]*K, key uint64, newFn func() *K) *K {
	v, ok := m[key]
	if !ok {
		v = newFn()
		m[key] = v
	}
	return v
}

func encode(r *reader) ([]byte, map[uint64]*dfp, *arEnc) {
	t0 := time.Now()
	cache := make(map[uint64]*dfp)
	// determine exp range
	emin, emax := math.MaxInt32, math.MinInt32
	for s := 0; s < r.nt; s++ {
		for _, w := range r.bits[s] {
			d, ok := cache[w]
			if !ok {
				d = parseDFP(w)
				cache[w] = d
			}
			if d.raw {
				panic("raw")
			}
			if d.L > 0 {
				if d.e < emin { emin = d.e }
				if d.e > emax { emax = d.e }
			}
		}
	}
	if emin > emax {
		emin, emax = 0, 0
	}
	EK := emax - emin + 1
	hdr := make([]byte, 0, 64)
	for s := 0; s < r.nt; s++ {
		hdr = putUvarint(hdr, uint64(r.cnt[s]))
	}
	hdr = binary.LittleEndian.AppendUint32(hdr, uint32(emin))
	hdr = binary.LittleEndian.AppendUint32(hdr, uint32(emax))
	ac := &arEnc{high: 0xFFFFFFFF}
	mL := map[int]*model{}
	mE := map[int]*model{}
	mD := map[uint64]*model{}
	mS := newModel(2)
	nrows := 0
	digitsTotal := 0
	for s := 0; s < r.nt; s++ {
		var prev1, prev2 *dfp
		for _, w := range r.bits[s] {
			d := cache[w]
			acEncodeModel(ac, mS, int(d.sign))
			prevL := -1
			if prev1 != nil { prevL = prev1.L }
			lm := getModelish(mL, prevL+1, 18)
			lm.enc(ac, d.L)
			prevE := emin - 1
			if prev1 != nil { prevE = prev1.e }
			em := getModelish(mE, prevE-emin+1, EK)
			em.enc(ac, d.e-emin)
			if d.L > 0 {
				for j := 0; j < d.L; j++ {
					cprev := 10
					if j > 0 { cprev = int(d.digs[j-1]) }
					p1j, p1prev, p1next, p2j := 10, 10, 10, 10
					if prev1 != nil {
						if j < prev1.L { p1j = int(prev1.digs[j]) }
						if j > 0 && j-1 < prev1.L { p1prev = int(prev1.digs[j-1]) }
						if j+1 < prev1.L { p1next = int(prev1.digs[j+1]) }
					}
					if prev2 != nil && j < prev2.L { p2j = int(prev2.digs[j]) }
					key := digitsContext(j, cprev, p1j, p1prev, p1next, p2j, d.L)
					dm := mD[key]
					if dm == nil { dm = newModel(10); mD[key] = dm }
					dm.enc(ac, int(d.digs[j]))
					digitsTotal++
				}
			}
			prev2 = prev1
			prev1 = d
			nrows++
		}
	}
	payload := ac.finish()
	out := append(hdr, payload...)
	fmt.Printf("ENCODE rows=%d bytes=%d hdr=%d payload=%d modelsD=%d digits=%d emin=%d emax=%d sec=%.1f\n", nrows, len(out), len(hdr), len(payload), len(mD), digitsTotal, emin, emax, time.Since(t0).Seconds())
	return out, cache, ac
}

func acEncodeModel(ac *arEnc, m *model, sym int) { m.enc(ac, sym) }

func getModelish(m map[int]*model, key, k int) *model {
	v, ok := m[key]
	if !ok {
		v = newModel(k)
		m[key] = v
	}
	return v
}

func decodeVerify(path string, r *reader, data []byte, cache map[uint64]*dfp) {
	t0 := time.Now()
	pos := 0
	readUV := func() int {
		x := uint64(0); sh := uint(0)
		for {
			b := data[pos]; pos++
			x |= uint64(b&127) << sh
			if b < 128 { break }
			sh += 7
		}
		return int(x)
	}
	cnt := make([]int, r.nt)
	for i := range cnt { cnt[i] = readUV() }
	emin := int(int32(binary.LittleEndian.Uint32(data[pos:pos+4]))); pos += 4
	emax := int(int32(binary.LittleEndian.Uint32(data[pos:pos+4]))); pos += 4
	EK := emax - emin + 1
	ad := newArDec(data[pos:])
	mL := map[int]*model{}
	mE := map[int]*model{}
	mD := map[uint64]*model{}
	mS := newModel(2)
	ok, mism := true, 0
	rowi := 0
	for s := 0; s < r.nt; s++ {
		var prev1, prev2 *dfp
		for k := 0; k < cnt[s]; k++ {
			sg := ad.decode(mS)
			prevL := -1
			if prev1 != nil { prevL = prev1.L }
			lm := getModelish(mL, prevL+1, 18)
			L := ad.decode(lm)
			prevE := emin - 1
			if prev1 != nil { prevE = prev1.e }
			em := getModelish(mE, prevE-emin+1, EK)
			e := ad.decode(em) + emin
			d := &dfp{sign: uint8(sg), L: L, e: e}
			if L > 0 {
				for j := 0; j < L; j++ {
					cprev := 10
					if j > 0 { cprev = int(d.digs[j-1]) }
					p1j, p1prev, p1next, p2j := 10, 10, 10, 10
					if prev1 != nil {
						if j < prev1.L { p1j = int(prev1.digs[j]) }
						if j > 0 && j-1 < prev1.L { p1prev = int(prev1.digs[j-1]) }
						if j+1 < prev1.L { p1next = int(prev1.digs[j+1]) }
					}
					if prev2 != nil && j < prev2.L { p2j = int(prev2.digs[j]) }
					key := digitsContext(j, cprev, p1j, p1prev, p1next, p2j, L)
					dm := mD[key]
					if dm == nil { dm = newModel(10); mD[key] = dm }
					d.digs[j] = uint8(ad.decode(dm))
				}
			} else { d.zero = true }
			var wb uint64
			if L == 0 {
				if sg == 1 { wb = 1 << 63 }
			} else {
				var b strings.Builder
				for j := 0; j < L; j++ { b.WriteByte('0' + d.digs[j]) }
				b.WriteByte('e'); b.WriteString(strconv.Itoa(e - L + 1))
				pv, _ := strconv.ParseFloat(b.String(), 64)
				if sg == 1 { pv = -pv }
				wb = math.Float64bits(pv)
			}
			if wb != r.bits[s][k] { ok = false; mism++ }
			prev2 = prev1
			prev1 = d
			rowi++
		}
	}
	fmt.Printf("DECODE ok=%v mism=%d rows=%d bytes=%d sec=%.1f pos=%d\n", ok, mism, rowi, len(data), time.Since(t0).Seconds(), pos)
}

func main() {
	if len(os.Args) < 2 { fmt.Println("usage: go_cdvf <pan1>"); return }
	path := os.Args[1]
	r := readPanBits(path)
	fmt.Printf("READ nt=%d rows=%d\n", r.nt, r.rows)
	data, cache, _ := encode(r)
	if len(os.Args) > 2 && os.Args[2] == "decode" {
		decodeVerify(path, r, data, cache)
	}
	// keep sort import used
	_ = sort.Ints
}
