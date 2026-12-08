package disk

import "errors"

// ErrCorrupt 表示存储内容损坏或不完整。
var ErrCorrupt = errors.New("tsdbv2: corrupt or truncated data")
