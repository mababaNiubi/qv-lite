package columncodec

import "encoding/binary"

const maxStates = 32

func appendText(dst []byte, values []string, allowDictionary bool) []byte {
	if len(values) == 0 {
		return dst
	}
	if allowDictionary {
		if result, ok := appendTextStates(dst, values); ok {
			return result
		}
	}
	dst = append(dst, byte(textRaw))
	for _, value := range values {
		dst = appendString(dst, value)
	}
	return dst
}

func appendTextStates(dst []byte, values []string) ([]byte, bool) {
	if ids, dict, runs, ok := stateTable(values); ok {
		rawBytes, dictBytes := 0, 2
		for _, value := range values {
			rawBytes += len(value) + varintSize(uint64(len(value)))
		}
		for _, value := range dict {
			dictBytes += len(value) + varintSize(uint64(len(value)))
		}
		encodedRuns := runBytes(ids, runs)
		if dictBytes+min(len(ids), encodedRuns) < rawBytes {
			tag := textIDs
			if encodedRuns < len(ids) {
				tag = textRuns
			}
			dst = append(dst, byte(tag), byte(len(dict)))
			for _, value := range dict {
				dst = appendString(dst, value)
			}
			return appendIDs(dst, ids, runs, tag == textRuns), true
		}
	}
	return dst, false
}

func appendString(dst []byte, value string) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(value)))
	return append(dst, value...)
}

func varintSize(value uint64) int {
	n := 1
	for value >= 128 {
		n++
		value >>= 7
	}
	return n
}

func readText(r *reader, dst []string) {
	readString := func() string {
		n := r.count(len(r.data))
		return string(r.take(n))
	}
	tag := mode(r.byte())
	switch tag {
	case textRaw:
		for i := range dst {
			dst[i] = readString()
		}
	case textIDs, textRuns:
		var dict [maxStates]string
		n := int(r.byte())
		if n == 0 || n > maxStates {
			r.bad = true
			return
		}
		for i := range n {
			dict[i] = readString()
		}
		readIDs(r, dst, dict[:n], tag == textRuns)
	default:
		r.bad = true
	}
}

func stateTable[T comparable](values []T) (ids []byte, dict []T, runs int, ok bool) {
	index := make(map[T]byte, maxStates)
	ids = make([]byte, len(values))
	for i, value := range values {
		id, exists := index[value]
		if !exists {
			if len(dict) == maxStates {
				return nil, nil, 0, false
			}
			id = byte(len(dict))
			index[value] = id
			dict = append(dict, value)
		}
		if i == 0 || id != ids[i-1] {
			runs++
		}
		ids[i] = id
	}
	return ids, dict, runs, true
}

func runBytes(ids []byte, runs int) int {
	// Each run adds one ID and at least one byte of length.
	size := varintSize(uint64(runs)) + runs
	for start := 0; start < len(ids); {
		end := start + 1
		for end < len(ids) && ids[end] == ids[start] {
			end++
		}
		size += varintSize(uint64(end - start))
		start = end
	}
	return size
}

func appendIDs(dst, ids []byte, runs int, useRuns bool) []byte {
	if !useRuns {
		return append(dst, ids...)
	}
	dst = binary.AppendUvarint(dst, uint64(runs))
	for i, id := range ids {
		if i == 0 || id != ids[i-1] {
			dst = append(dst, id)
		}
	}
	return appendRunLengths(dst, ids)
}

func appendRunLengths[T comparable](dst []byte, values []T) []byte {
	for start := 0; start < len(values); {
		end := start + 1
		for end < len(values) && values[end] == values[start] {
			end++
		}
		dst = binary.AppendUvarint(dst, uint64(end-start))
		start = end
	}
	return dst
}

func readIDs[T any](r *reader, dst, dict []T, runs bool) {
	count := len(dst)
	if runs {
		count = r.count(count)
		if count == 0 {
			r.bad = true
			return
		}
	}
	out := 0
	for _, id := range r.take(count) {
		length := 1
		if runs {
			length = r.count(len(dst) - out)
		}
		if r.bad || int(id) >= len(dict) || length < 1 {
			r.bad = true
			return
		}
		for i := range length {
			dst[out+i] = dict[id]
		}
		out += length
	}
	r.bad = r.bad || out != len(dst)
}

// The caller has already handled constants. Both boolean states are present,
// so a byte per ID always costs more than a bitmap. Run IDs alternate and
// the dictionary can be written in the same first-seen order without hashing.
func appendBoolStates(dst []byte, values []uint64) []byte {
	const runHeader = 2 + 8*2 // Mode, table length and two uint64 entries.
	bitmapSize := 1 + (len(values)+7)/8
	// Two runs, one byte for their count, and at least two bytes per run.
	if bitmapSize <= runHeader+1+2*2 {
		return appendBoolBitmap(dst, values)
	}
	start, runs, size := 0, 0, runHeader
	for i := 1; i < len(values); i++ {
		if values[i] != values[start] {
			runs++
			size += 1 + varintSize(uint64(i-start))
			if size+1 >= bitmapSize {
				return appendBoolBitmap(dst, values)
			}
			start = i
		}
	}
	runs++
	size += 1 + varintSize(uint64(len(values)-start)) + varintSize(uint64(runs))
	if size >= bitmapSize {
		return appendBoolBitmap(dst, values)
	}
	dst = append(dst, byte(stateRuns), 2)
	dst = binary.LittleEndian.AppendUint64(dst, values[0])
	dst = binary.LittleEndian.AppendUint64(dst, values[0]^1)
	dst = binary.AppendUvarint(dst, uint64(runs))
	for i := range runs {
		dst = append(dst, byte(i&1))
	}
	return appendRunLengths(dst, values)
}

func appendBoolBitmap(dst []byte, values []uint64) []byte {
	dst = append(dst, byte(boolBits))
	offset := len(dst)
	dst = append(dst, make([]byte, (len(values)+7)/8)...)
	for i, value := range values {
		dst[offset+i/8] |= byte(value) << (i % 8)
	}
	return dst
}

func wordStates(dst []byte, values []uint64) ([]byte, bool) {
	// Sample with a small scan before building a full dictionary.
	sample := values[:min(64, len(values))]
	var seen [8]uint64
	n := 0
	for _, word := range sample {
		i := 0
		for i < n && word != seen[i] {
			i++
		}
		if i == n {
			if n == len(seen) {
				return dst, false
			}
			seen[n] = word
			n++
		}
	}
	ids, dict, runs, ok := stateTable(values)
	if !ok {
		return dst, false
	}
	header := 2 + 8*len(dict)
	idBytes, encodedRuns := len(ids), runBytes(ids, runs)
	if (len(dict) > 8 && runs*4 > len(values)) || (header+min(idBytes, encodedRuns))*2 >= len(values)*8 {
		return dst, false
	}
	tag := stateIDs
	if encodedRuns < idBytes {
		tag = stateRuns
	}
	dst = append(dst, byte(tag), byte(len(dict)))
	for _, value := range dict {
		dst = binary.LittleEndian.AppendUint64(dst, value)
	}
	return appendIDs(dst, ids, runs, tag == stateRuns), true
}

func readWordStates(r *reader, dst []uint64, tag mode) {
	var dict [maxStates]uint64
	n := int(r.byte())
	if n == 0 || n > maxStates {
		r.bad = true
		return
	}
	for i := range n {
		dict[i] = r.word()
	}
	readIDs(r, dst, dict[:n], tag == stateRuns)
}
