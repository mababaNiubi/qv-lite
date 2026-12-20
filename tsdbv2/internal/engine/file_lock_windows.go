package engine

import (
	"io"
	"os"
	"syscall"
)

var lockFile = syscall.NewLazyDLL("kernel32.dll").NewProc("LockFile")

const interprocessTableLock = true

func lockExclusiveFile(f *os.File) (io.Closer, error) {
	// LockFile takes a nonblocking exclusive byte-range lock. Put its byte
	// beyond the catalog data so readers and appenders can use their own handles.
	ok, _, err := lockFile.Call(f.Fd(), 0xfffffffe, 0x7fffffff, 1, 0)
	if ok == 0 {
		const lockViolation = syscall.Errno(33)
		if err == lockViolation {
			return nil, ErrTableInUse
		}
		return nil, err
	}
	return f, nil
}
