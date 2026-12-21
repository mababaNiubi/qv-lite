package columncodec

import "fmt"

// DecodeDenseWords 把稠密数值列解码到调用方提供的缓冲。dst 的长度须与
// 行数一致。解码出错时，dst 可能已被部分写入，内容无效。
func DecodeDenseWords(data []byte, kind Kind, dst []uint64) error {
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
		readWords(&r, kind, dst[first:min(first+tileRows, rows)], true)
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
