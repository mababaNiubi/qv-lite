package engine

import "github.com/mababaNiubi/qv-lite/tsdbv2/internal/disk"

func crc32c(b []byte) uint32 { return disk.CRC32C(b) }

var errCorrupt = disk.ErrCorrupt

const maxScale = 7

var pow10 = [8]float64{1, 10, 100, 1e3, 1e4, 1e5, 1e6, 1e7}
