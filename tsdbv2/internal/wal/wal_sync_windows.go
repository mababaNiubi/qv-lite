//go:build windows

package wal

import (
	"os"
	"syscall"
)

var reopenWAL = syscall.NewLazyDLL("kernel32.dll").NewProc("ReOpenFile")

// ReOpenFile creates a distinct Windows file object for the same file.
// A duplicated handle would still serialize I/O on the writer's object.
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
		// A filesystem that refuses another handle can still flush the
		// writer. Its Sync result is authoritative in that case.
		return writer.Sync()
	}
	err = f.Sync()
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	return err
}
