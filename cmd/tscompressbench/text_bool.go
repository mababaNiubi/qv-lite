package main

import "encoding/binary"

func (e *twoStage) encodeBools(words []uint64) stageOne {
	bytes := (len(words) + 7) / 8
	e.control = append(e.control, byte(words[0]))
	for start := 0; start < len(words) && len(e.control) < bytes; {
		end := start + 1
		for end < len(words) && words[end] == words[start] {
			end++
		}
		e.control = binary.AppendUvarint(e.control, uint64(end-start))
		start = end
		if start == len(words) && len(e.control) < bytes {
			return boolRuns
		}
	}
	e.control = e.control[:0]
	e.main = grow(e.main, bytes)
	clear(e.main)
	for i, v := range words {
		e.main[i/8] |= byte(v << (i % 8))
	}
	return boolBits
}

func decodeBools(words []uint64, codec stageOne, control, main *byteReader) bool {
	switch codec {
	case boolBits:
		data := main.take((len(words) + 7) / 8)
		if data == nil {
			return false
		}
		for i := range words {
			words[i] = uint64(data[i/8]>>(i%8)) & 1
		}
	case boolRuns:
		v := control.octet()
		if v > 1 {
			return false
		}
		for start := 0; start < len(words); {
			n := control.uvarint()
			if n == 0 || n > uint64(len(words)-start) {
				return false
			}
			end := start + int(n)
			fillAffine(words[start:end], uint64(v), 0)
			start = end
			v ^= 1
		}
	default:
		return false
	}
	return true
}

func commonPrefix(a, b string) int {
	i, n := 0, min(len(a), len(b))
	for i < n && a[i] == b[i] {
		i++
	}
	return i
}

func (e *twoStage) encodeStrings(c column) stageOne {
	// Null text rows have no payload. Canonicalize them to empty bytes.
	text := c.text
	if c.valid != nil {
		e.textEntries = grow(e.textEntries, len(text))
		for i, s := range text {
			if !c.isValid(i) {
				s = ""
			}
			e.textEntries[i] = s
		}
		text = e.textEntries
	}
	dict := e.textDict
	clear(dict)
	stride := max(1, len(text)/50)
	prefixBytes, probes := 0, 0
	for i := 1; i < len(text); i += stride {
		probes++
		dict[text[i]] = 0
		prefixBytes += commonPrefix(text[i-1], text[i])
	}
	if probes > 0 && len(dict)*3 <= probes*2 && e.tryStringDictionary(text) {
		return stringDictionary
	}
	codec := stringLengths
	if prefixBytes > probes*4 {
		codec = stringPrefix
	}
	previous := ""
	for _, s := range text {
		if codec == stringPrefix {
			prefix := commonPrefix(previous, s)
			e.control = binary.AppendUvarint(e.control, uint64(prefix))
			previous, s = s, s[prefix:]
		}
		e.control = binary.AppendUvarint(e.control, uint64(len(s)))
		e.main = append(e.main, s...)
	}
	return codec
}

func (e *twoStage) tryStringDictionary(text []string) bool {
	dict := e.textDict
	clear(dict)
	for _, s := range text {
		id, ok := dict[s]
		if !ok {
			if len(dict) == 256 {
				e.control, e.main = e.control[:0], e.main[:0]
				return false
			}
			id = byte(len(dict))
			dict[s] = id
			e.control = binary.AppendUvarint(e.control, uint64(len(s)))
			e.control = append(e.control, s...)
		}
		e.main = append(e.main, id)
	}
	if len(dict) <= 16 && !e.byteIDs {
		packIDs(e.main)
		e.main = e.main[:(len(text)+1)/2]
	}
	return true
}

func (e *twoStage) decodeStrings(codec stageOne, control, main *byteReader) bool {
	text := e.output.text
	if codec == stringDictionary {
		var dictionary [256]string
		count := 0
		for len(control.b) > 0 && control.err == nil && count < len(dictionary) {
			n := control.uvarint()
			if n > uint64(len(control.b)) {
				return false
			}
			dictionary[count] = string(control.take(int(n)))
			count++
		}
		size := len(text)
		packed := count <= 16 && len(main.b) != size
		if packed {
			size = (size + 1) / 2
		}
		ids := main.take(size)
		if ids == nil {
			return false
		}
		for i := range text {
			id := dictionaryID(ids, i, packed)
			if id >= count {
				return false
			}
			text[i] = dictionary[id]
		}
		return true
	}
	if codec != stringLengths && codec != stringPrefix {
		return false
	}
	previous, raw := "", string(main.b)
	offset := 0
	for i := range text {
		prefix := uint64(0)
		if codec == stringPrefix {
			prefix = control.uvarint()
		}
		n := control.uvarint()
		if prefix > uint64(len(previous)) || n > uint64(len(raw)-offset) || control.err != nil {
			return false
		}
		end := offset + int(n)
		suffix := raw[offset:end]
		offset = end
		text[i] = previous[:int(prefix)] + suffix
		previous = text[i]
	}
	main.take(offset)
	return true
}
