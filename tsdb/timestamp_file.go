package tsdb

import (
	"os"
	"path/filepath"
	"strconv"
)

// createTimestampFile reserves a unique file name even when a registered clock
// is frozen or moves backwards. minTimestamp preserves file ordering on reopen.
func createTimestampFile(dir, suffix string, minTimestamp int64) (*os.File, int64, error) {
	timestamp := max(Now().UnixNano(), minTimestamp)
	for {
		path := filepath.Join(dir, strconv.FormatInt(timestamp, 10)+suffix)
		file, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND|os.O_CREATE|os.O_EXCL, 0644)
		if os.IsExist(err) {
			timestamp++
			continue
		}
		return file, timestamp, err
	}
}
