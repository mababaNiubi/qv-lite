package engine

import (
	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/disk"
	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp"
	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/wal"
)

// MaxStructureBytes 限制单个规范化结构点打包后的最大字节数。
const MaxStructureBytes = qvp.MaxStructureBytes

var (
	errCorrupt = disk.ErrCorrupt

	// ErrUnsupportedPartVersion 表示遇到当前二进制不认识的数据区正文版本。
	ErrUnsupportedPartVersion = qvp.ErrUnsupportedPartVersion
	// ErrWALSequence 表示未落盘日志出现跳号、重复或检查点越界。
	ErrWALSequence = wal.ErrWALSequence
	// ErrUnsupportedWALFormat 表示日志魔数、版本或帧类型不受支持。
	ErrUnsupportedWALFormat = wal.ErrUnsupportedWALFormat
)

// crc32c 计算存储格式统一使用的 Castagnoli 校验值。
func crc32c(b []byte) uint32 { return disk.CRC32C(b) }

// scratchRows 复用于 WAL 帧解码时的临时列缓冲，由单次恢复流程独占。
type scratchRows struct {
	sid []uint32
	TS  []int64
	val []float64
}
