package main

import (
	"encoding/binary"
	"hash/crc32"
	"math"
	"strconv"
)

var le = binary.LittleEndian

type state struct {
	kind, sign, last model
	hit              [2]model
	digit            [32]model
	ring             [16]uint64
	prior            int
}

func initial() (s state) {
	s.kind = newModel(18) // exponent -7..8, zero, raw
	s.sign = newModel(2)
	s.last = newModel(32) // least significant decimal power -23..8
	for j := range s.hit {
		s.hit[j] = newModel(17)
	}
	for j := range s.digit {
		s.digit[j] = newModel(10)
	}
	return
}
func decimal(w uint64, buf []byte) (int, []byte) {
	v := math.Abs(math.Float64frombits(w))
	if v == 0 {
		return 16, nil
	}
	if math.IsInf(v, 0) || math.IsNaN(v) {
		return 17, nil
	}
	a := strconv.AppendFloat(buf[:0], v, 'e', -1, 64)
	j := len(a) - 1
	for a[j] != 'e' {
		j--
	}
	e, _ := strconv.Atoi(string(a[j+1:]))
	if e < -7 || e > 8 {
		return 17, nil
	}
	a = a[:j]
	if j > 1 {
		copy(a[1:], a[2:])
		a = a[:j-1]
	}
	return e + 7, a
}
func checksum(b []byte) uint32 {
	return crc32.Update(crc32.ChecksumIEEE(b[:8]), crc32.IEEETable, b[12:])
}
func encode(x []uint64, mode int) []byte {
	s := initial()
	ac := arEnc{high: 0xffffffff}
	var side []byte
	var tmp [32]byte
	for j, w := range x {
		if mode == 2 {
			h := 0
			for i := 1; i <= min(j, 16); i++ {
				if s.ring[(j-i)&15] == w {
					h = i
					break
				}
			}
			s.hit[s.prior].enc(&ac, h)
			s.ring[j&15] = w
			s.prior = 0
			if h > 0 {
				s.prior = 1
				continue
			}
		}
		k, a := decimal(w, tmp[:])
		s.kind.enc(&ac, k)
		if k == 17 {
			side = le.AppendUint64(side, w)
			continue
		}
		s.sign.enc(&ac, int(w>>63))
		if k == 16 {
			continue
		}
		p := k + 16
		s.last.enc(&ac, p-len(a)+1)
		for i, v := range a {
			s.digit[p-i].enc(&ac, int(v-'0'))
		}
	}
	payload := ac.finish()
	if len(payload)+len(side) >= 8*len(x) {
		mode = 0
		payload = nil
		side = nil
		for _, w := range x {
			side = le.AppendUint64(side, w)
		}
	}
	b := make([]byte, 12, 12+len(payload)+len(side))
	b[0] = 1
	b[1] = byte(mode)
	le.PutUint16(b[2:], uint16(len(x)))
	le.PutUint16(b[4:], uint16(len(payload)))
	le.PutUint16(b[6:], uint16(len(side)))
	b = append(b, payload...)
	b = append(b, side...)
	le.PutUint32(b[8:], checksum(b))
	return b
}
func decode(b []byte) []uint64 {
	if len(b) < 12 || b[0] != 1 || b[1] > 2 || checksum(b) != le.Uint32(b[8:]) {
		return nil
	}
	n, m, l := int(le.Uint16(b[2:])), int(le.Uint16(b[4:])), int(le.Uint16(b[6:]))
	if n < 1 || n > 4096 || 12+m+l != len(b) || l%8 != 0 {
		return nil
	}
	x := make([]uint64, n)
	side := b[12+m:]
	if b[1] == 0 {
		if m != 0 || l != 8*n {
			return nil
		}
		for i := range x {
			x[i] = le.Uint64(side[i*8:])
		}
		return x
	}
	s := initial()
	ac := newArDec(b[12 : 12+m])
	var tmp [32]byte
	for j := range x {
		if b[1] == 2 {
			h := ac.decode(&s.hit[s.prior])
			s.prior = 0
			if h > j {
				return nil
			}
			if h > 0 {
				x[j] = x[j-h]
				s.prior = 1
				continue
			}
		}
		k := ac.decode(&s.kind)
		if k == 17 {
			if len(side) < 8 {
				return nil
			}
			x[j] = le.Uint64(side)
			side = side[8:]
			continue
		}
		sign := uint64(ac.decode(&s.sign)) << 63
		if k == 16 {
			x[j] = sign
			continue
		}
		p, q := k+16, ac.decode(&s.last)
		if q > p || p-q > 16 {
			return nil
		}
		a := tmp[:0]
		for i := p; i >= q; i-- {
			a = append(a, '0'+byte(ac.decode(&s.digit[i])))
		}
		a = strconv.AppendInt(append(a, 'e'), int64(q-23), 10)
		v, err := strconv.ParseFloat(string(a), 64)
		if err != nil {
			return nil
		}
		x[j] = math.Float64bits(v) | sign
	}
	if len(side) > 0 {
		return nil
	}
	return x
}
