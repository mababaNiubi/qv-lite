package tsdbv2

import (
	"encoding/binary"
	"math"
)

const (
	cellNull byte = iota
	cellInt
	cellUInt
	cellFloat
	cellBool
	cellString
	cellStruct
)

// A packed cell is owned by an ingest block or memtable. When parsing,
// text borrows the immutable input; for a structure it is the field list.
type cell struct {
	kind byte
	word uint64
	text string
}

func packedCellSize(c cell) int {
	switch c.kind {
	case cellInt, cellUInt, cellFloat:
		return 9
	case cellBool:
		return 2
	case cellString, cellStruct:
		return 1 + len(c.text)
	default:
		return 1
	}
}

func appendCell(dst []byte, c cell) []byte {
	dst = append(dst, c.kind)
	switch c.kind {
	case cellInt, cellUInt, cellFloat:
		return binary.LittleEndian.AppendUint64(dst, c.word)
	case cellBool:
		return append(dst, byte(c.word))
	case cellString, cellStruct:
		return append(dst, c.text...)
	}
	return dst
}

func parseCell(src string) (cell, error) {
	if len(src) == 0 {
		return cell{}, errCorrupt
	}
	c := cell{kind: src[0]}
	data := src[1:]
	switch c.kind {
	case cellInt, cellUInt, cellFloat:
		if len(data) != 8 {
			return cell{}, errCorrupt
		}
		c.word = binary.LittleEndian.Uint64([]byte(data))
		if c.kind == cellFloat && (math.IsInf(math.Float64frombits(c.word), 0) || math.IsNaN(math.Float64frombits(c.word))) {
			return cell{}, errCorrupt
		}
	case cellBool:
		if len(data) != 1 || data[0] > 1 {
			return cell{}, errCorrupt
		}
		c.word = uint64(data[0])
	case cellString:
		if len(data) > MaxTextBytes {
			return cell{}, errCorrupt
		}
		c.text = data
	case cellStruct:
		if len(src) > MaxStructureBytes {
			return cell{}, errCorrupt
		}
		c.text = data
	case cellNull:
		if len(data) != 0 {
			return cell{}, errCorrupt
		}
	default:
		return cell{}, errCorrupt
	}
	return c, nil
}

func appendFieldCell(dst []byte, id uint32, c cell) []byte {
	dst = binary.AppendUvarint(dst, uint64(id))
	dst = binary.AppendUvarint(dst, uint64(packedCellSize(c)))
	return appendCell(dst, c)
}

// IDs are strictly increasing within each object. Omitted IDs encode missing
// fields. An explicit null and an empty object both have their own cell tag.
func walkFields(body string, visit func(uint32, cell) error) error {
	var last uint64
	for len(body) > 0 {
		id, n := binary.Uvarint([]byte(body[:min(len(body), binary.MaxVarintLen64)]))
		if n <= 0 || id <= last || id > math.MaxUint32 {
			return errCorrupt
		}
		body = body[n:]
		size, n := binary.Uvarint([]byte(body[:min(len(body), binary.MaxVarintLen64)]))
		if n <= 0 || size == 0 || size > uint64(len(body)-n) {
			return errCorrupt
		}
		body = body[n:]
		c, err := parseCell(body[:size])
		if err != nil {
			return err
		}
		if err := visit(uint32(id), c); err != nil {
			return err
		}
		body = body[size:]
		last = id
	}
	return nil
}
