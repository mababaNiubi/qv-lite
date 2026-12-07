package main

import (
	"encoding/binary"
	"math"
	"math/bits"
	"slices"
)

type modelMode byte

const (
	modelDelta modelMode = iota
	modelIndex
	modelClock
	modelAR
	modelLift
	modelClockLift
	modelPhase
	modelClockPhase
)

const modelTile = 512
const modelLimit = 1 << 42
const modelScale = 1000

type modelParameters struct {
	mode        modelMode
	left, right int64
	weight      int64
	period      int64
	phase       [16]int64
}

func modelCoordinate(times []int64, mode modelMode, i int) int64 {
	if mode == modelIndex {
		return int64(i)
	}
	return times[i]
}

func modelMagnitude(x int64) uint64 {
	if x < 0 {
		return -uint64(x)
	}
	return uint64(x)
}

// Inputs to the line have bounded values and at most one short window of
// extrapolation. Use a wide product for clocks with fine timestamp units.
func modelLine(times []int64, p modelParameters, i int) int64 {
	left := modelCoordinate(times, p.mode, 4)
	right := modelCoordinate(times, p.mode, len(times)-5)
	offset := modelCoordinate(times, p.mode, i) - left
	delta := p.right - p.left
	hi, lo := bits.Mul64(modelMagnitude(delta), modelMagnitude(offset))
	q, _ := bits.Div64(hi, lo, uint64(right-left))
	if (delta < 0) != (offset < 0) {
		return p.left - int64(q)
	}
	return p.left + int64(q)
}

func modelLineUsable(times []int64, mode modelMode) bool {
	if len(times) < 24 {
		return false
	}
	left := modelCoordinate(times, mode, 4)
	right := modelCoordinate(times, mode, len(times)-5)
	last := modelCoordinate(times, mode, len(times)-1)
	first := modelCoordinate(times, mode, 0)
	return right > left && left-first <= right-left && last-right <= right-left
}

func modelMedian(window []uint64) int64 {
	var scratch [9]int64
	for i, v := range window {
		scratch[i] = int64(v)
	}
	slices.Sort(scratch[:len(window)])
	return scratch[len(window)/2]
}

func modelBaseline(times []int64, p modelParameters, i int) int64 {
	switch p.mode {
	case modelIndex, modelClock, modelAR, modelClockLift, modelClockPhase:
		return modelLine(times, p, i)
	default:
		return 0
	}
}

func modelHasPhase(mode modelMode) bool {
	return mode == modelPhase || mode == modelClockPhase
}

func (p modelParameters) at(times []int64, i int) int64 {
	v := modelBaseline(times, p, i)
	if modelHasPhase(p.mode) {
		part := (times[i] - times[0]) % p.period
		position := part * int64(len(p.phase))
		slot := int(position / p.period)
		a, b := p.phase[slot], p.phase[(slot+1)%len(p.phase)]
		frac := position % p.period
		hi, lo := bits.Mul64(modelMagnitude(b-a), uint64(frac))
		q, _ := bits.Div64(hi, lo, uint64(p.period))
		if b < a {
			return v + a - int64(q)
		}
		return v + a + int64(q)
	}
	return v
}

// Examine nearby lag candidates from the observed values. A duration is
// derived from observed timestamps, never from generator parameters.
func fitModelPhase(times []int64, p *modelParameters, values []uint64) bool {
	n := len(values)
	maxLag := min(112, n/3)
	if maxLag < 8 {
		return false
	}
	q := func(i int) int64 { return int64(values[i]) - modelBaseline(times, *p, i) }
	var bestLag int
	neighbor := uint64(0)
	for i := maxLag; i < n; i += 7 {
		neighbor += modelMagnitude(q(i) - q(i-1))
	}
	best := neighbor * 3 / 4
	for lag := 8; lag <= maxLag; lag++ {
		err := uint64(0)
		for i := maxLag; i < n; i += 7 {
			err += modelMagnitude(q(i) - q(i-lag))
			if err >= best {
				break
			}
		}
		if err < best {
			best, bestLag = err, lag
		}
	}
	if bestLag == 0 {
		return false
	}
	var durations [9]int64
	for i := range durations {
		at := bestLag + i*(n-1-bestLag)/(len(durations)-1)
		durations[i] = times[at] - times[at-bestLag]
	}
	slices.Sort(durations[:])
	p.period = durations[len(durations)/2]
	if p.period == 0 || p.period > (times[n-1]-times[0])/2 {
		return false
	}
	var sum [16]int64
	var count [16]int64
	for i := range values {
		part := (times[i] - times[0]) % p.period
		// Assign around the nearest phase point for interpolation.
		slot := (part*16 + p.period/2) / p.period % 16
		sum[slot] += q(i)
		count[slot]++
	}
	for i, hits := range count {
		if hits == 0 {
			return false
		}
		p.phase[i] = sum[i] / hits
	}
	return true
}

func fitModel(times []int64, values []uint64, mode modelMode) modelParameters {
	p := modelParameters{mode: mode}
	if mode == modelIndex || mode == modelClock || mode == modelAR || mode == modelClockLift || mode == modelClockPhase {
		if !modelLineUsable(times, mode) {
			return modelParameters{mode: modelDelta}
		}
		p.left = modelMedian(values[:9])
		p.right = modelMedian(values[len(values)-9:])
	}
	if modelHasPhase(mode) && !fitModelPhase(times, &p, values) {
		return modelParameters{mode: modelDelta}
	}
	if mode == modelAR {
		var best uint64 = math.MaxUint64
		for _, weight := range []int64{0, 2, 3, 4, -2} {
			var cost uint64
			for i := 1; i < len(values); i += 5 {
				prev := int64(values[i-1]) - p.at(times, i-1)
				curr := int64(values[i]) - p.at(times, i)
				cost += uint64(bits.Len64(modelMagnitude(curr - prev*weight/4)))
			}
			if cost < best {
				best, p.weight = cost, weight
			}
		}
	}
	return p
}

// Reversible 5/3 lifting within this tile. Boundaries repeat the nearest
// available even sample or detail. The coarse sequence uses delta coding.
func modelLiftForward(dst, src []uint64) {
	m := (len(src) + 1) / 2
	hi := dst[m:]
	for i := range hi {
		left, right := int64(src[2*i]), int64(src[min(2*i+2, 2*(m-1))])
		hi[i] = uint64(int64(src[2*i+1]) - ((left + right) >> 1))
	}
	for i := 0; i < m; i++ {
		dst[i] = src[2*i] + uint64(modelLiftUpdate(hi, i))
	}
	for i := m - 1; i > 0; i-- {
		dst[i] -= dst[i-1]
	}
}

func modelLiftUpdate(details []uint64, i int) int64 {
	if len(details) == 0 {
		return 0
	}
	a := details[min(max(0, i-1), len(details)-1)]
	b := details[min(i, len(details)-1)]
	return (int64(a) + int64(b) + 2) >> 2
}

func modelLiftInverse(dst, src []uint64) {
	m := (len(src) + 1) / 2
	hi := src[m:]
	prev := uint64(0)
	for i := 0; i < m; i++ {
		prev += src[i]
		dst[2*i] = prev - uint64(modelLiftUpdate(hi, i))
	}
	for i := range hi {
		left, right := int64(dst[2*i]), int64(dst[min(2*i+2, 2*(m-1))])
		dst[2*i+1] = hi[i] + uint64((left+right)>>1)
	}
}

func appendModelParameters(dst []byte, p modelParameters) []byte {
	dst = append(dst, byte(p.mode))
	switch p.mode {
	case modelDelta, modelLift, modelPhase:
	default:
		dst = binary.AppendVarint(dst, p.left)
		dst = binary.AppendVarint(dst, p.right-p.left)
	}
	if p.mode == modelAR {
		dst = append(dst, byte(int8(p.weight)))
	}
	if modelHasPhase(p.mode) {
		dst = binary.AppendUvarint(dst, uint64(p.period))
		for _, v := range p.phase {
			dst = binary.AppendVarint(dst, v)
		}
	}
	return dst
}

func readModelVarint(r *byteReader) int64 {
	v, n := binary.Varint(r.b)
	if n <= 0 {
		r.err = errBlock
		return 0
	}
	r.take(n)
	return v
}

func readModelParameters(r *byteReader, times []int64) modelParameters {
	p := modelParameters{mode: modelMode(r.octet())}
	switch p.mode {
	case modelDelta, modelLift, modelPhase:
	case modelIndex, modelClock, modelAR, modelClockLift, modelClockPhase:
		p.left = readModelVarint(r)
		d := readModelVarint(r)
		p.right = p.left + d
		if !modelLineUsable(times, p.mode) || modelMagnitude(p.left) >= modelLimit ||
			modelMagnitude(p.right) >= modelLimit || modelMagnitude(d) >= 2*modelLimit {
			r.err = errBlock
		}
	default:
		r.err = errBlock
	}
	if p.mode == modelAR {
		p.weight = int64(int8(r.octet()))
		if p.weight < -2 || p.weight > 4 {
			r.err = errBlock
		}
	}
	if modelHasPhase(p.mode) {
		p.period = int64(r.uvarint())
		if p.period <= 0 || p.period > (times[len(times)-1]-times[0])/2 {
			r.err = errBlock
		}
		for i := range p.phase {
			p.phase[i] = readModelVarint(r)
			if modelMagnitude(p.phase[i]) > 8*modelLimit {
				r.err = errBlock
			}
		}
	}
	return p
}
