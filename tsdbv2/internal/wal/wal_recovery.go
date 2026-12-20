package wal

import (
	"errors"
	"strconv"
	"strings"
)

// ErrWALSequence 表示未提交 WAL 帧历史存在缺号或重复。
var ErrWALSequence = errors.New("tsdbv2: discontinuous WAL history")

// ErrUnsupportedWALFormat 表示遇到校验合法但当前读取器不支持的 WAL 版本或帧类型。
var ErrUnsupportedWALFormat = errors.New("tsdbv2: unsupported WAL format")

func IsSegmentName(name string) bool {
	if len(name) != 24 || !strings.HasSuffix(name, ".wal") {
		return false
	}
	seq, err := strconv.ParseUint(name[:20], 10, 64)
	return err == nil && name == SegmentName(seq)
}
