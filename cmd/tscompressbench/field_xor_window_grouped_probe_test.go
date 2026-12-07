package main

import (
	"math/bits"
	"slices"
)

type xorWindowSegment struct {
	control, body []byte
	size          int
}

// Reuse the same XOR choices, references, and byte windows. Only move the
// control bytes out of the body and keep identical windows adjacent. This
// probe repacks one tile so loss or gain cannot come from a different stage
// one byte budget.
func rearrangeXORWindows(dst []byte, r *byteReader, rows int, group bool) []byte {
	seed := r.take(8)
	var segments [fieldLayoutTileRows / xorWindowRows]xorWindowSegment
	var order [fieldLayoutTileRows / xorWindowRows]int
	count := 0
	for first := 1; first < rows; first += xorWindowRows {
		n := min(xorWindowRows, rows-first)
		before := r.b
		tag := r.octet()
		width := int(tag & 15)
		if width > 8 {
			r.err = errBlock
			return dst
		}
		if tag&xorWindowUseRef != 0 {
			var references int
			for _, b := range r.take((n + 7) / 8) {
				references += bits.OnesCount8(b)
			}
			r.take(references)
		}
		if r.err != nil {
			return dst
		}
		seg := xorWindowSegment{control: before[:len(before)-len(r.b)], size: n * width}
		if group {
			seg.body = r.take(seg.size)
			if r.err != nil {
				return dst
			}
		}
		segments[count], order[count] = seg, count
		count++
	}
	if r.err != nil {
		return dst
	}
	// Stable order keeps adjacent records with the same offset and width.
	slices.SortStableFunc(order[:count], func(a, b int) int {
		return int(segments[a].control[0]&0x7f) - int(segments[b].control[0]&0x7f)
	})
	dst = append(dst, seed...)
	if group {
		for _, seg := range segments[:count] {
			dst = append(dst, seg.control...)
		}
		for _, index := range order[:count] {
			dst = append(dst, segments[index].body...)
		}
		return dst
	}
	for _, index := range order[:count] {
		segments[index].body = r.take(segments[index].size)
	}
	for _, seg := range segments[:count] {
		dst = append(dst, seg.control...)
		dst = append(dst, seg.body...)
	}
	return dst
}

func fieldXORGroupedWindows() floatProbeCodec {
	var out, scratch []byte
	decoded := column{kind: floatColumn}
	return floatProbeCodec{name: "history-grouped-byte-window", encode: func(f fixture) ([]byte, error) {
		out = out[:0]
		for first := 0; first < len(f.words); first += fieldLayoutTileRows {
			words := f.words[first:min(first+fieldLayoutTileRows, len(f.words))]
			scratch = appendXORWindows(scratch[:0], words, true)
			r := byteReader{b: scratch}
			out = rearrangeXORWindows(out, &r, len(words), true)
			if r.err != nil || len(r.b) != 0 {
				return nil, errBlock
			}
		}
		return out, nil
	}, decode: func(b []byte, rows int) (column, error) {
		if rows < 1 || rows > maxRows {
			return column{}, errBlock
		}
		decoded = decoded.resize(rows)
		r := byteReader{b: b}
		for first := 0; first < rows; first += fieldLayoutTileRows {
			words := decoded.words[first:min(first+fieldLayoutTileRows, rows)]
			scratch = rearrangeXORWindows(scratch[:0], &r, len(words), false)
			if r.err != nil {
				return column{}, errBlock
			}
			tile := byteReader{b: scratch}
			readXORWindows(&tile, words)
			if tile.err != nil || len(tile.b) != 0 {
				return column{}, errBlock
			}
		}
		if len(r.b) != 0 {
			return column{}, errBlock
		}
		return decoded, nil
	}}
}
