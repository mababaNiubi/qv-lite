package engine

import (
	"encoding/binary"
	"os"
	"path/filepath"
)

// 只在 TABLES 分配的新目录内创建元数据。重开时缺任意一项都必须报错，
// 不能用空目录或残留的 WAL 猜测一张表是否刚刚创建。
func initTableFiles(dir string, id uint32) error {
	if err := os.Mkdir(filepath.Join(dir, "data"), 0755); err != nil {
		return err
	}
	header := binary.LittleEndian.AppendUint32([]byte(sharedSeriesMagic), id)
	header = binary.LittleEndian.AppendUint32(header, crc32c(header))
	if err := os.WriteFile(filepath.Join(dir, "SERIES"), header, 0644); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, "MANIFEST"), nil, 0644)
}
