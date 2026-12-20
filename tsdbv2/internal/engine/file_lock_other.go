//go:build !windows && !darwin && !dragonfly && !freebsd && !illumos && !linux && !netbsd && !openbsd

package engine

import (
	"io"
	"os"
	"sync"
)

const interprocessTableLock = false

// On ports without a native writer lock here, protect concurrent DBs in
// this process. Cross-process writers require a platform with a native lock.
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
