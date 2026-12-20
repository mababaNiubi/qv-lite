// Package disk 提供存储文件共用的磁盘操作。
package disk

import (
	"os"
	"runtime"
)

// SyncDir 确认目录项已落盘。Windows 的同步由数据文件句柄完成。
func SyncDir(path string) error {
	// Windows 持久追加通过数据文件句柄的 FlushFileBuffers 完成，无需 sync 目录句柄。
	if runtime.GOOS == "windows" {
		return nil
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}
