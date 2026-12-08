package columncodec

import (
	"encoding/binary"
	"math"
)

// A short test of contiguous values rejects active float tiles before the
// full scan. The actual encoder independently checks every change.
func fewSampledChanges(values []uint64) bool {
	count := 0
	width := min(24, len(values)-1)
	limit := width * 3 / 16
	for window := range 3 {
		start := 1 + window*(len(values)-1-width)/2
		for i := start; i < start+width; i++ {
			if values[i] != values[i-1] {
				count++
				if count > limit {
					return false
				}
			}
		}
	}
	return true
}

// Only enlarge an integer tile if the full block has small increments.
// A reset or a jump keeps the smaller boundaries for local fallback.
func smallCounterBlock(values []uint64) bool {
	width := min(24, len(values)-1)
	for window := range 3 {
		start := 1 + window*(len(values)-1-width)/2
		for i := start; i < start+width; i++ {
			if values[i]-values[i-1] > 3 {
				return false
			}
		}
	}
	for i := 1; i < len(values); i++ {
		if values[i]-values[i-1] > 3 {
			return false
		}
	}
	return true
}

const (
	mixedDelta byte = iota
	allUp
	allDown
	unitSigns
)

// Store a temperature-like sequence as starting ticks, places where it
// changes, and the change amounts. Runs of repeated readings are implicit.
func (e *Encoder) appendTickChanges(dst []byte, values []uint64, places uint8, alreadyScaled bool) ([]byte, bool) {
	if len(values) < 32 || !fewSampledChanges(values) {
		return dst, false
	}
	var scale float64
	first := values[0]
	if !alreadyScaled {
		scale = math.Pow10(int(places))
		q, correction, ok := tickFor(first, scale)
		if !ok || correction != 0 {
			return dst, false
		}
		first = q
	}
	e.patches = e.patches[:0]
	word, last := values[0], first
	up, down := 0, 0
	for i := 1; i < len(values); i++ {
		if values[i] == word {
			continue
		}
		if (len(e.patches)+1)*16 > len(values) {
			return dst, false
		}
		q := values[i]
		if !alreadyScaled {
			tick, correction, ok := tickFor(q, scale)
			if !ok || correction != 0 {
				return dst, false
			}
			q = tick
		}
		delta := q - last
		if delta == 1 {
			up++
		} else if delta == ^uint64(0) {
			down++
		}
		e.patches = append(e.patches, patch{row: i, value: zigzag(delta)})
		word, last = values[i], q
	}
	count := len(e.patches)
	switch {
	case count == 0:
		return dst, false
	case up == count:
		return appendTickEvents(dst, places, first, e.patches, allUp), true
	case down == count:
		return appendTickEvents(dst, places, first, e.patches, allDown), true
	case up+down == count:
		return appendTickEvents(dst, places, first, e.patches, unitSigns), true
	default:
		return appendTickEvents(dst, places, first, e.patches, mixedDelta), true
	}
}

func appendTickEvents(dst []byte, places uint8, first uint64, events []patch, mode byte) []byte {
	dst = append(dst, byte(tickChanges), places)
	dst = binary.AppendUvarint(dst, zigzag(first))
	dst = binary.AppendUvarint(dst, uint64(len(events))<<2|uint64(mode))
	last := 0
	for _, event := range events {
		dst = binary.AppendUvarint(dst, uint64(event.row-last))
		last = event.row
	}
	switch mode {
	case mixedDelta:
		for _, event := range events {
			dst = binary.AppendUvarint(dst, event.value)
		}
	case unitSigns:
		signs := len(dst)
		dst = append(dst, make([]byte, (len(events)+7)/8)...)
		for i, event := range events {
			dst[signs+i/8] |= byte(event.value&1) << (i % 8)
		}
	}
	return dst
}

func readTickChanges(r *reader, dst []uint64) {
	places := r.byte()
	q, field := unzigzag(r.uvarint()), r.uvarint()
	n, mode := field>>2, byte(field&3)
	if r.bad || places > 19 || n == 0 || n >= uint64(len(dst)) {
		r.bad = true
		return
	}
	// Locate every change first. The trailing amounts are stored together so
	// Zstd sees consecutive repeat distances and consecutive signs.
	var rows [maxTileRows / 16]uint16
	if n > uint64(len(rows)) || n*16 > uint64(len(dst)) {
		r.bad = true
		return
	}
	last := 0
	for i := 0; i < int(n); i++ {
		gap := r.count(len(dst) - 1 - last)
		if r.bad || gap == 0 {
			r.bad = true
			return
		}
		last += gap
		rows[i] = uint16(last)
	}
	var signs []byte
	if mode == unitSigns {
		signs = r.take((int(n) + 7) / 8)
		if r.bad || !validBitmap(signs, int(n)) {
			r.bad = true
			return
		}
	}
	scale, start := math.Pow10(int(places)), 0
	for i, row := range rows[:int(n)] {
		word := math.Float64bits(float64(int64(q)) / scale)
		for j := start; j < int(row); j++ {
			dst[j] = word
		}
		start = int(row)
		switch mode {
		case allUp:
			q++
		case allDown:
			q--
		case unitSigns:
			if signs[i/8]&(1<<(i%8)) == 0 {
				q++
			} else {
				q--
			}
		default:
			delta := r.uvarint()
			if r.bad || delta == 0 {
				r.bad = true
				return
			}
			q += unzigzag(delta)
		}
	}
	word := math.Float64bits(float64(int64(q)) / scale)
	for i := start; i < len(dst); i++ {
		dst[i] = word
	}
}

// Small counter increments have a regular location in the input sequence.
// Preserve those locations with one or two bits per increment.
func appendSmallSteps(dst []byte, values []uint64) ([]byte, bool) {
	if len(values) < 32 {
		return dst, false
	}
	n := len(values) - 1
	initial := values[1] - values[0]
	if initial > 3 {
		return dst, false
	}
	at := len(dst)
	dst = append(dst, byte(smallSteps), 1)
	dst = binary.AppendUvarint(dst, zigzag(values[0]))
	start, width := len(dst), (n+7)/8
	dst = append(dst, make([]byte, width)...)
	twoPlanes, varied := false, false
	for i := 0; i < n; i++ {
		change := values[i+1] - values[i]
		if change > 3 {
			return dst[:at], false
		}
		varied = varied || change != initial
		dst[start+i/8] |= byte(change&1) << (i % 8)
		if change >= 2 {
			if !twoPlanes {
				dst = append(dst, make([]byte, width)...)
				twoPlanes = true
			}
			dst[start+width+i/8] |= 1 << (i % 8)
		}
	}
	if !varied {
		return dst[:at], false
	}
	if twoPlanes {
		dst[at+1] = 2
	}
	return dst, true
}

func readSmallSteps(r *reader, dst []uint64) {
	planes, value := r.byte(), unzigzag(r.uvarint())
	if !r.bad && planes == 0 {
		for i := range dst {
			dst[i] = value
		}
		return
	}
	if r.bad || (planes != 1 && planes != 2) || len(dst) < 2 {
		r.bad = true
		return
	}
	n := len(dst) - 1
	width := (n + 7) / 8
	data := r.take(int(planes) * width)
	if r.bad || !validBitmap(data[:width], n) || (planes == 2 && !validBitmap(data[width:], n)) {
		r.bad = true
		return
	}
	dst[0] = value
	for i := 0; i < n; i++ {
		value += uint64(data[i/8]>>(i%8)) & 1
		if planes == 2 {
			value += (uint64(data[width+i/8]>>(i%8)) & 1) << 1
		}
		dst[i+1] = value
	}
}
