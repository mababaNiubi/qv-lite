//go:build !windows && !darwin && !dragonfly && !freebsd && !illumos && !linux && !netbsd && !openbsd

package engine

import (
	"io"
	"os"
	"sync"
)

const interprocessTableLock = false

// 在缺少原生写锁的平台上仅做进程内互斥；跨进程并发写需要原生文件锁支持。
var localTables = struct {
	sync.Mutex
	owners map[*localTable]os.FileInfo
}{owners: make(map[*localTable]os.FileInfo)}

type localTable struct{ file *os.File }

func lockExclusiveFile(f *os.File) (io.Closer, error) {
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	localTables.Lock()
	defer localTables.Unlock()
	for _, owned := range localTables.owners {
		if os.SameFile(info, owned) {
			return nil, ErrTableInUse
		}
	}
	owner := &localTable{f}
	localTables.owners[owner] = info
	return owner, nil
}

func (o *localTable) Close() error {
	localTables.Lock()
	defer localTables.Unlock()
	delete(localTables.owners, o)
	return o.file.Close()
}
