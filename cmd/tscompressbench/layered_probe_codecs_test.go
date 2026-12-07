package main

import (
	"encoding/binary"
	"math/bits"
)

func layeredCurrent(kind columnType, rows int, precision int) floatProbeCodec {
	b := newBaseline(kind, "zstd", rows, precision)
	return floatProbeCodec{name: "current", encode: func(f fixture) ([]byte, error) {
		b.value.Reset()
		for _, value := range f.boxed {
			if !b.value.Write(value) {
				return nil, errBlock
			}
		}
		return b.value.Bytes()
	}, decode: func(payload []byte, rows int) (column, error) {
		b.output = b.output.resize(rows)
		return b.decodeColumn(payload)
	}}
}

func layeredSlice(f fixture, start, end int) fixture {
	f.boxed = f.boxed[start:end]
	f.valid = nil
	if f.kind == stringColumn {
		f.text = f.text[start:end]
	} else {
		f.words = f.words[start:end]
	}
	return f
}

// Each codec receives the same bitmap and contiguous runs. A predictor starts
// over after a missing row, and all-null blocks carry only the bitmap.
func layeredWithNulls(codec floatProbeCodec, kind columnType) floatProbeCodec {
	var out []byte
	var decoded column
	return floatProbeCodec{name: codec.name, encode: func(f fixture) ([]byte, error) {
		out = append(out[:0], f.valid...)
		for start := 0; start < f.rows(); {
			if !f.isValid(start) {
				start++
				continue
			}
			end := start + 1
			for end < f.rows() && f.isValid(end) {
				end++
			}
			payload, err := codec.encode(layeredSlice(f, start, end))
			if err != nil {
				return nil, err
			}
			out = binary.AppendUvarint(out, uint64(len(payload)))
			out = append(out, payload...)
			start = end
		}
		return out, nil
	}, decode: func(b []byte, rows int) (column, error) {
		if rows < 1 || rows > maxRows {
			return column{}, errBlock
		}
		r := byteReader{b: b}
		decoded.kind = kind
		decoded = decoded.resize(rows)
		decoded.valid = r.take((rows + 7) / 8)
		if r.err != nil || (rows%8 != 0 && decoded.valid[len(decoded.valid)-1]>>uint(rows%8) != 0) {
			return column{}, errBlock
		}
		for start := 0; start < rows; {
			if !decoded.isValid(start) {
				start++
				continue
			}
			end := start + 1
			for end < rows && decoded.isValid(end) {
				end++
			}
			size := r.uvarint()
			if size == 0 || size > uint64(len(r.b)) {
				return column{}, errBlock
			}
			part, err := codec.decode(r.take(int(size)), end-start)
			if err != nil {
				return column{}, err
			}
			if kind == stringColumn {
				copy(decoded.text[start:end], part.text)
			} else {
				copy(decoded.words[start:end], part.words)
			}
			start = end
		}
		if r.err != nil || len(r.b) != 0 {
			return column{}, errBlock
		}
		return decoded, nil
	}}
}

type layeredState struct {
	word uint64
	text string
}

// Compare identical dictionaries with one-byte row IDs or with IDs and lengths
// in two contiguous streams. High cardinality falls back to the current codec.
func newLayeredStates(name string, kind columnType, runs bool, current floatProbeCodec) floatProbeCodec {
	lookup := make(map[layeredState]byte, 256)
	var dict []layeredState
	var out, ids, lengths []byte
	var decoded column
	return floatProbeCodec{name: name, encode: func(f fixture) ([]byte, error) {
		clear(lookup)
		dict, ids, lengths = dict[:0], ids[:0], lengths[:0]
		count, previous := 0, byte(0)
		for i := 0; i < f.rows(); i++ {
			var key layeredState
			if kind == stringColumn {
				key.text = f.text[i]
			} else {
				key.word = f.words[i]
			}
			id, ok := lookup[key]
			if !ok {
				if len(dict) == 256 {
					b, err := current.encode(f)
					return append(append(out[:0], 0), b...), err
				}
				id = byte(len(dict))
				lookup[key] = id
				dict = append(dict, key)
			}
			if runs && count > 0 && previous == id {
				count++
				continue
			}
			if runs && count != 0 {
				lengths = binary.AppendUvarint(lengths, uint64(count))
			}
			ids = append(ids, id)
			previous, count = id, 1
		}
		out = binary.AppendUvarint(out[:0], uint64(len(dict)))
		for _, key := range dict {
			if kind == stringColumn {
				out = binary.AppendUvarint(out, uint64(len(key.text)))
				out = append(out, key.text...)
			} else {
				out = binary.AppendUvarint(out, key.word)
			}
		}
		if runs {
			lengths = binary.AppendUvarint(lengths, uint64(count))
			out = binary.AppendUvarint(out, uint64(len(ids)))
		}
		out = append(out, ids...)
		return append(out, lengths...), nil
	}, decode: func(b []byte, rows int) (column, error) {
		r := byteReader{b: b}
		size := r.uvarint()
		if r.err != nil || rows < 1 || rows > maxRows || size > 256 || size > uint64(rows) {
			return column{}, errBlock
		}
		if size == 0 {
			return current.decode(r.b, rows)
		}
		var dictionary [256]layeredState
		for i := range int(size) {
			if kind == stringColumn {
				n := r.uvarint()
				if n > uint64(len(r.b)) {
					return column{}, errBlock
				}
				dictionary[i].text = string(r.take(int(n)))
			} else {
				dictionary[i].word = r.uvarint()
				if kind == boolColumn && dictionary[i].word > 1 {
					return column{}, errBlock
				}
			}
		}
		count := uint64(rows)
		if runs {
			count = r.uvarint()
		}
		if count == 0 || count > uint64(rows) {
			return column{}, errBlock
		}
		ids := r.take(int(count))
		at := 0
		decoded.kind = kind
		decoded = decoded.resize(rows)
		for _, id := range ids {
			n := uint64(1)
			if runs {
				n = r.uvarint()
			}
			if uint64(id) >= size || n == 0 || n > uint64(rows-at) {
				return column{}, errBlock
			}
			for range int(n) {
				if kind == stringColumn {
					decoded.text[at] = dictionary[id].text
				} else {
					decoded.words[at] = dictionary[id].word
				}
				at++
			}
		}
		if at != rows || len(r.b) != 0 || r.err != nil {
			return column{}, errBlock
		}
		return decoded, nil
	}}
}

func chooseLayeredRoute(words []uint64, decimals uint8) byte {
	repeats, exact, wide, rows := 0, 0, 0, 0
	scale := decimalScales[decimals]
	for window := range 2 {
		size := min(24, len(words))
		start := window * (len(words) - size)
		for i := start; i < start+size; i++ {
			word := words[i]
			if _, ok := scaledWord(word, scale); ok {
				exact++
			}
			if i > 0 {
				change := word ^ words[i-1]
				if change == 0 {
					repeats++
				}
				if bits.Len64(change) >= 54 {
					wide++
				}
			}
			rows++
		}
	}
	switch {
	case len(words) < 16 || repeats*8 >= rows*7:
		return 0 // current
	case exact*8 >= rows*7:
		return 1 // near the instrument's tick, preserve its exceptions
	case exact == 0 && wide*2 >= rows:
		return 3 // likely incompressible, use the raw codec
	default:
		return 2 // XDMI front and tail, including its no-cut mode
	}
}

// Route selection happens before encoding and records a tag and payload length
// per tile. The particular samples and cutoffs are experimental.
func newLayeredRouter(tileRows int, decimals uint8, codecs [4]floatProbeCodec) floatProbeCodec {
	var out []byte
	var decoded column
	return floatProbeCodec{name: "layered-auto", encode: func(f fixture) ([]byte, error) {
		out = out[:0]
		for start := 0; start < f.rows(); start += tileRows {
			part := layeredSlice(f, start, min(start+tileRows, f.rows()))
			mode := chooseLayeredRoute(part.words, decimals)
			payload, err := codecs[mode].encode(part)
			if err != nil {
				return nil, err
			}
			out = append(out, mode)
			out = binary.AppendUvarint(out, uint64(len(payload)))
			out = append(out, payload...)
		}
		return out, nil
	}, decode: func(b []byte, rows int) (column, error) {
		if rows < 1 || rows > maxRows {
			return column{}, errBlock
		}
		r := byteReader{b: b}
		decoded.kind = floatColumn
		decoded = decoded.resize(rows)
		for start := 0; start < rows; start += tileRows {
			mode, n := r.octet(), r.uvarint()
			if int(mode) >= len(codecs) || n == 0 || n > uint64(len(r.b)) {
				return column{}, errBlock
			}
			tile := decoded.words[start:min(start+tileRows, rows)]
			part, err := codecs[mode].decode(r.take(int(n)), len(tile))
			if err != nil {
				return column{}, err
			}
			copy(tile, part.words)
		}
		if r.err != nil || len(r.b) != 0 {
			return column{}, errBlock
		}
		return decoded, nil
	}}
}
