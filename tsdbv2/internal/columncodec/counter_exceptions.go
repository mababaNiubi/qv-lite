package columncodec

import "encoding/binary"

// counterExceptionPlan prices the actual positions and signed increments.
// The one-byte-per-increment comparison is a cheap first-stage guard.
// Complete file size and CPU are measured separately in the BlockFile probe.
func counterExceptionPlan(values []uint64) (planes, count int) {
	n := len(values) - 1
	if n < 31 {
		return 0, 0
	}
	planeBytes := (n + 7) / 8
	exceptionLimit := n / 4
	var bytes, counts, last [2]int
	for i := 1; i <= n; i++ {
		delta := values[i] - values[i-1]
		if delta <= 1 {
			continue
		}
		signedBytes := varintSize(zigzag(delta))
		bytes[0] += varintSize(uint64(i-last[0])) + signedBytes
		last[0], counts[0] = i, counts[0]+1
		if delta > 3 {
			bytes[1] += varintSize(uint64(i-last[1])) + signedBytes
			last[1], counts[1] = i, counts[1]+1
			if counts[1] > exceptionLimit {
				// Every two-bit exception is also a one-bit exception.
				return 0, 0
			}
			if bytes[1]+2*planeBytes >= n && bytes[0]+planeBytes >= n {
				// Both lower bounds have already reached the byte budget.
				return 0, 0
			}
		}
	}

	best := n
	for i, exceptions := range counts {
		if exceptions == 0 || exceptions > exceptionLimit {
			continue
		}
		size := 1 + (i+1)*planeBytes + varintSize(uint64(exceptions)) + bytes[i]
		if size < best {
			planes, count, best = i+1, exceptions, size
		}
	}
	return planes, count
}

func appendSmallStepExceptions(dst []byte, values []uint64) ([]byte, bool) {
	planes, count := counterExceptionPlan(values)
	if planes == 0 {
		return dst, false
	}
	width := (len(values) - 1 + 7) / 8
	dst = append(dst, byte(smallStepExceptions), byte(planes))
	dst = binary.AppendUvarint(dst, zigzag(values[0]))
	start := len(dst)
	dst = append(dst, make([]byte, planes*width)...)
	dst = binary.AppendUvarint(dst, uint64(count))
	limit, previous := uint64(1<<planes), 0
	for i := 1; i < len(values); i++ {
		delta := values[i] - values[i-1]
		if delta >= limit {
			dst = binary.AppendUvarint(dst, uint64(i-previous))
			dst = binary.AppendUvarint(dst, zigzag(delta))
			previous = i
			continue
		}
		j := i - 1
		dst[start+j/8] |= byte(delta&1) << (j % 8)
		if planes == 2 {
			dst[start+width+j/8] |= byte(delta>>1) << (j % 8)
		}
	}
	return dst, true
}

func readSmallStepExceptions(r *reader, dst []uint64) {
	planes, first := int(r.byte()), unzigzag(r.uvarint())
	if r.bad || (planes != 1 && planes != 2) || len(dst) < 2 {
		r.bad = true
		return
	}
	n := len(dst) - 1
	width := (n + 7) / 8
	packed := r.take(planes * width)
	if r.bad || !validBitmap(packed[:width], n) || (planes == 2 && !validBitmap(packed[width:], n)) {
		r.bad = true
		return
	}
	for i := range n {
		delta := uint64(packed[i/8]>>(i%8)) & 1
		if planes == 2 {
			delta |= (uint64(packed[width+i/8]>>(i%8)) & 1) << 1
		}
		dst[i+1] = delta
	}
	previous, count := 0, r.count(n)
	if count == 0 {
		r.bad = true
		return
	}
	for range count {
		gap := r.count(n - previous)
		delta := unzigzag(r.uvarint())
		row := previous + gap
		if r.bad || gap == 0 || delta < uint64(1<<planes) || dst[row] != 0 {
			r.bad = true
			return
		}
		dst[row], previous = delta, row
	}
	dst[0] = first
	for i := 1; i < len(dst); i++ {
		dst[i] += dst[i-1]
	}
}
