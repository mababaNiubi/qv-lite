package engine

import (
	"errors"
	"io"
	"os"
	"path/filepath"
)

var ErrTableInUse = errors.New("tsdbv2: table is already open")

// acquireTable 对表目录的 SERIES 文件加进程独占锁。
// SERIES 文件永不替换，该锁句柄会持续保留到所有归档和元数据句柄关闭完毕。
func acquireTable(dir string) (io.Closer, error) {
	path := filepath.Join(dir, "SERIES")
	f, err := os.OpenFile(path, os.O_RDWR, 0)

	if err != nil {
		return nil, err
	}
	owner, err := lockExclusiveFile(f)
	if err != nil {
		_ = f.Close()
		return nil, &os.PathError{Op: "lock", Path: path, Err: err}
	}
	return owner, nil
}
