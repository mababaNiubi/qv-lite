package main

import (
	"encoding/binary"
	"math"
)

// A delta group's existing bytes have five different meanings. The experiment
// moves them between streams; it never changes a residual, seed or repair.
const (
	roleHeader = iota
	roleBody
	roleGap
	roleHigh
	roleRepair
	roleCount
)

type valueRoles [roleCount][]byte

// The readers alias one another when separating a packet. The writers alias
// one another when restoring it. Both directions use the same group grammar.
func moveDeltaRoles(rows int, src [roleCount]*byteReader, dst [roleCount]*[]byte) error {
	if rows < 1 || rows > maxRows {
		return errBlock
	}
	take := func(role, size int) []byte {
		part := src[role].take(size)
		*dst[role] = append(*dst[role], part...)
		return part
	}
	variable := func(role int) uint64 {
		r := src[role]
		start := r.b
		v := r.uvarint()
		*dst[role] = append(*dst[role], start[:len(start)-len(r.b)]...)
		return v
	}
	prefix := take(roleHeader, 3)
	if len(prefix) != 3 || temporalMode(prefix[0]) != temporalDelta {
		return errBlock
	}
	for at := 0; at < rows; at += temporalRows {
		n := min(temporalRows, rows-at)
		flag := take(roleHeader, 1)
		if flag == nil {
			return errBlock
		}
		switch flag[0] {
		case 0:
			take(roleBody, 8*n)
		case 1:
			repairs := variable(roleHeader)
			variable(roleHeader) // seed
			w := take(roleHeader, 1)
			extras := variable(roleHeader)
			if w == nil || w[0] > 8 || extras > uint64(n-1) || repairs > uint64(n) {
				return errBlock
			}
			take(roleBody, (n-1)*int(w[0]))
			for range extras {
				variable(roleGap)
			}
			for range extras {
				variable(roleHigh)
			}
			for range 2 * repairs {
				variable(roleRepair)
			}
		default:
			return errBlock
		}
	}
	for _, r := range src {
		if r.err != nil || len(r.b) != 0 {
			return errBlock
		}
	}
	return nil
}

func (lanes *valueRoles) split(raw []byte, rows int) error {
	r := byteReader{b: raw}
	var src [roleCount]*byteReader
	var dst [roleCount]*[]byte
	for i := range lanes {
		lanes[i] = lanes[i][:0]
		src[i], dst[i] = &r, &lanes[i]
	}
	return moveDeltaRoles(rows, src, dst)
}

func (lanes *valueRoles) restore(rows int, out []byte) ([]byte, error) {
	var src [roleCount]*byteReader
	var readers [roleCount]byteReader
	var dst [roleCount]*[]byte
	for i := range lanes {
		readers[i].b = lanes[i]
		src[i], dst[i] = &readers[i], &out
	}
	err := moveDeltaRoles(rows, src, dst)
	return out, err
}

// Only four lengths are needed. The enclosing packet already has a length.
func (lanes *valueRoles) pack(dst []byte) []byte {
	for _, part := range lanes[:roleCount-1] {
		dst = binary.AppendUvarint(dst, uint64(len(part)))
	}
	for _, part := range lanes {
		dst = append(dst, part...)
	}
	return dst
}

func unpackValueRoles(b []byte) (valueRoles, error) {
	r := byteReader{b: b}
	var sizes [roleCount - 1]uint64
	for i := range sizes {
		sizes[i] = r.uvarint()
	}
	var lanes valueRoles
	for i, size := range sizes {
		if size > uint64(len(r.b)) || r.err != nil {
			return lanes, errBlock
		}
		lanes[i] = r.take(int(size))
	}
	lanes[roleCount-1] = r.b
	return lanes, nil
}

// Ideal number of bits at the observed single-byte frequencies, before paying
// for a model. This estimate is diagnostic only and is never a size result.
func empiricalByteBits(b []byte) float64 {
	if len(b) == 0 {
		return 0
	}
	var counts [256]int
	for _, symbol := range b {
		counts[symbol]++
	}
	n := float64(len(b))
	bits := n * math.Log2(n)
	for _, count := range counts {
		if count > 1 {
			k := float64(count)
			bits -= k * math.Log2(k)
		}
	}
	return bits
}
