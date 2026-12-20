package engine

import (
	"io"
	"os"
	"syscall"
)

var lockFile = syscall.NewLazyDLL("kernel32.dll").NewProc("LockFile")

const interprocessTableLock = true

func lockExclusiveFile(f *os.File) (io.Closer, error) {
	// LockFile 为非阻塞独占字节范围锁；锁在远超文件正文的偏移上，避免影响自身句柄读写与追加。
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
