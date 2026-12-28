package columncodec

import (
	"encoding/binary"
	"fmt"
)

// DecodeDenseWords 把稠密数值列解码到调用方提供的缓冲。dst 的长度须与
// 行数一致。解码出错时，dst 可能已被部分写入，内容无效。
func DecodeDenseWords(data []byte, kind Kind, dst []uint64) error {
	return DecodeDenseWindow(data, kind, dst, 0, len(dst))
}

// DecodeDenseWindow validates the entire column. Only dst[lo:hi] is defined
// on success. Predictive modes may use the rest of dst as scratch.
func DecodeDenseWindow(data []byte, kind Kind, dst []uint64, lo, hi int) error {
	if lo < 0 || hi < lo || hi > len(dst) {
		return ErrFormat
	}
	if kind < Float64 || kind > Bool || len(data) < len(magic) || len(data) > maxBlockBytes || string(data[:len(magic)]) != magic {
		return ErrFormat
	}
	r := reader{data: data[len(magic):]}
	if Kind(r.byte()) != kind || r.byte() != 0 {
		return ErrFormat
	}
	rows, tileRows := r.count(MaxRows), r.count(maxTileRows)
	if r.bad || rows != len(dst) || tileRows < 1 {
		return ErrFormat
	}
	for first := 0; first < rows; first += tileRows {
		tile := dst[first:min(first+tileRows, rows)]
		a, b := min(len(tile), max(0, lo-first)), min(len(tile), max(0, hi-first))
		if a == 0 && b == len(tile) || kind == Bool || len(r.data) == 0 {
			readWords(&r, kind, tile, true)
		} else {
			readWindow(&r, kind, tile, a, b)
		}
		if r.bad {
			return fmt.Errorf("%w at tile starting at row %d", ErrFormat, first)
		}
	}
	if len(r.data) != 0 {
		return ErrFormat
	}
	return nil
}

// ValidateDenseHeader 校验稠密数值列 QVC\x01 头部与首瓦片模式标记，供合并长段直搬原样字节时使用。
func ValidateDenseHeader(data []byte, kind Kind, expectedRows int) error {
	if kind < Float64 || kind > Bool || len(data) < len(magic) || len(data) > maxBlockBytes || string(data[:len(magic)]) != magic {
		return ErrFormat
	}
	r := reader{data: data[len(magic):]}
	if Kind(r.byte()) != kind || r.byte() != 0 {
		return ErrFormat
	}
	rows, tileRows := r.count(MaxRows), r.count(maxTileRows)
	if r.bad || rows != expectedRows || tileRows < 1 || len(r.data) == 0 {
		return ErrFormat
	}
	if mode(r.data[0]) > frameTicks {
		return ErrFormat
	}
	return nil
}

// Consume the full payload even when no row in this tile is requested.
// Boolean words need full validation and don't take this path.
func readWindow(r *reader, kind Kind, tile []uint64, lo, hi int) {
	switch mode(r.data[0]) {
	case rawWords:
		r.byte()
		data := r.take(8 * len(tile))
		if !r.bad {
			for i := lo; i < hi; i++ {
				tile[i] = binary.LittleEndian.Uint64(data[i*8:])
			}
		}
		return
	case constant:
		r.byte()
		word := r.word()
		for i := lo; i < hi; i++ {
			tile[i] = word
		}
		return
	case frameTicks:
		if kind == Float64 {
			r.byte()
			readFrameWindow(r, tile, lo, hi)
			return
		}
	case tickRepairs:
		if kind == Float64 {
			r.byte()
			readRepairWindow(r, tile, lo, hi)
			return
		}
	}
	readWords(r, kind, tile, true)
}
