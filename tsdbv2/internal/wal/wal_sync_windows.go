//go:build windows

package wal

import (
	"os"
	"syscall"
)

var reopenWAL = syscall.NewLazyDLL("kernel32.dll").NewProc("ReOpenFile")

// ReOpenFile 为同一文件创建独立的 Windows 内核文件对象；
// 普通 DuplicateHandle 仍会在同一个写对象上串行化 I/O，无法并发刷盘。
func openWALSyncHandle(writer *os.File) (*os.File, error) {
	raw, err := writer.SyscallConn()
	if err != nil {
		return nil, err
	}
	var handle syscall.Handle
	var openErr error
	err = raw.Control(func(fd uintptr) {
		const share = syscall.FILE_SHARE_READ | syscall.FILE_SHARE_WRITE | syscall.FILE_SHARE_DELETE
		h, _, e := reopenWAL.Call(fd, syscall.GENERIC_WRITE, share, 0)
		handle = syscall.Handle(h)
		if handle == syscall.InvalidHandle {
			openErr = os.NewSyscallError("ReOpenFile", e)
		}
	})
	if err != nil {
		return nil, err
	}
	if openErr != nil {
		return nil, openErr
	}
	return os.NewFile(uintptr(handle), writer.Name()), nil
}

func syncActiveWAL(writer *os.File) error {
	f, err := openWALSyncHandle(writer)
	if err != nil {
		// 若文件系统拒绝创建第二个句柄，退回直接同步写句柄本身（其结果仍具权威性）。
		return writer.Sync()
	}
	err = f.Sync()
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	return err
}
