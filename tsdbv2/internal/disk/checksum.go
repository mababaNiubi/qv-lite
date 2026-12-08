package disk

import "hash/crc32"

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// CRC32C 计算存储记录使用的 Castagnoli 校验值。
func CRC32C(data []byte) uint32 { return crc32.Checksum(data, castagnoli) }

// ExtendCRC32C 在已有校验值后追加下一段字节，供流式回放校验使用。
func ExtendCRC32C(sum uint32, data []byte) uint32 {
	return crc32.Update(sum, castagnoli, data)
}
