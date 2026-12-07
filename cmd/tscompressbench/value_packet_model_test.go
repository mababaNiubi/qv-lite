package main

import (
	"encoding/binary"
	"math"
	"math/bits"
)

type packetByteModel struct {
	count [256]int
	kinds int
}

var ktHalf, _ = math.Lgamma(.5)
var ktPrior, _ = math.Lgamma(128)

// Small counts recur across many symbols. Cache this fixed mathematical term,
// independent of the data, without approximating the code length.
var ktSmall = func() (cost [257]float64) {
	for i := range cost {
		v, _ := math.Lgamma(float64(i) + .5)
		cost[i] = v - ktHalf
	}
	return cost
}()

func (m *packetByteModel) add(b []byte) {
	for _, x := range b {
		if m.count[x] == 0 {
			m.kinds++
		}
		m.count[x]++
	}
}

// Integrated zero-order code length with a half count for each possible byte
// (Krichevsky–Trofimov). Separate streams must each pay for their own model.
func (m *packetByteModel) ktBits(n int) float64 {
	if n == 0 {
		return 0
	}
	v, _ := math.Lgamma(float64(n) + 128)
	v -= ktPrior
	for _, k := range m.count {
		if k < len(ktSmall) {
			v -= ktSmall[k]
		} else {
			term, _ := math.Lgamma(float64(k) + .5)
			v -= term - ktHalf
		}
	}
	return v / math.Ln2
}

func packetVarBytes(n int) int { return max(1, (bits.Len(uint(n))+6)/7) }

func chooseRoleModels(lanes *valueRoles, raw []byte) (packetByteModel, [roleCount]packetByteModel, bool) {
	var pooled packetByteModel
	var models [roleCount]packetByteModel
	var separate float64
	for i, lane := range lanes {
		models[i].add(lane)
		for b, n := range models[i].count {
			pooled.count[b] += n
		}
		separate += models[i].ktBits(len(lane))
		if len(lane) > 0 {
			separate += 8
		} // each nonempty piece needs a mode byte
		if i < roleCount-1 {
			separate += float64(8 * packetVarBytes(len(lane)))
		} // estimate the directory before compression
	}
	for _, n := range pooled.count {
		if n > 0 {
			pooled.kinds++
		}
	}
	return pooled, models, separate < pooled.ktBits(len(raw))
}

// Look for exact four-byte matches. Charge a reference for three unsigned
// varints (literal run, distance, extra length), then credit the measured bit
// value of the bytes replaced. This is an estimate, not Zstd's sequence price.
// The single-slot search and 256-byte cap bound diagnostic work per position.
func (m *packetByteModel) preferCopies(b []byte) bool {
	if len(b) < 4 || m.kinds < 2 {
		return false
	}
	var weights [256]float64
	for symbol, count := range m.count {
		if count > 0 {
			weights[symbol] = math.Log2(float64(len(b)) / float64(count))
		}
	}
	var last [1024]int32
	const frameBits = 8 * (4 + 2 + 3 + 4) // magic, minimum frame header, block header, checksum
	var saving float64
	literalStart := 0
	for i := 0; i+4 <= len(b); {
		word := binary.LittleEndian.Uint32(b[i:])
		slot := (word * 2654435761) >> 22
		prev := int(last[slot]) - 1
		last[slot] = int32(i + 1)
		if prev < 0 || binary.LittleEndian.Uint32(b[prev:]) != word {
			i++
			continue
		}
		n := 4
		for limit := min(256, len(b)-i); n < limit && b[prev+n] == b[i+n]; n++ {
		}
		value := float64(-8 * (packetVarBytes(i-literalStart) + packetVarBytes(i-prev) + packetVarBytes(n-4)))
		for _, x := range b[i : i+n] {
			value += weights[x]
		}
		if value <= 0 {
			i++
			continue
		}
		saving += value
		if saving > frameBits {
			return true
		}
		i += n
		literalStart = i
	}
	return false
}

func (c *valuePacketCodec) modelPiece(dst, raw []byte, model *packetByteModel) ([]byte, error) {
	if model.preferCopies(raw) {
		c.work = c.literal.EncodeAll(raw, c.work[:0])
		return appendShorterPacket(dst, raw, c.work, packetZstd), nil
	}
	return c.entropyPiece(dst, raw)
}
