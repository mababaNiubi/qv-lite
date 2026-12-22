package main

import (
	"errors"
	"io/fs"
	"path/filepath"
	"strings"
	"syscall"
	"unsafe"
)

var kernel = syscall.NewLazyDLL("kernel32.dll")
var getStandard = kernel.NewProc("GetFileInformationByHandleEx")
var getCycles = kernel.NewProc("QueryProcessCycleTime")
var getIO = kernel.NewProc("GetProcessIoCounters")

type disk struct {
	Bytes, Allocated, Data, WAL, Other, Temp, DataAllocated, WALAllocated, Files int64
}
type standardInfo struct {
	Allocated, End    int64
	Links             uint32
	Delete, Directory byte
	Pad               [2]byte
}

func fileSize(path string) (standardInfo, error) {
	var info standardInfo
	p, err := syscall.UTF16PtrFromString(path)
	if err != nil {
		return info, err
	}
	h, err := syscall.CreateFile(p, 0x80, syscall.FILE_SHARE_READ|syscall.FILE_SHARE_WRITE|syscall.FILE_SHARE_DELETE, nil, syscall.OPEN_EXISTING, 0, 0)
	if err != nil {
		return info, err
	}
	defer syscall.CloseHandle(h)
	ok, _, e := getStandard.Call(uintptr(h), 1, uintptr(unsafe.Pointer(&info)), unsafe.Sizeof(info))
	if ok == 0 {
		return info, e
	}
	return info, nil
}
func footprint(root string) disk {
	var d disk
	err := filepath.WalkDir(root, func(path string, item fs.DirEntry, e error) error {
		if errors.Is(e, fs.ErrNotExist) {
			return nil
		}
		if e != nil {
			return e
		}
		if item.IsDir() {
			return nil
		}
		v, e := fileSize(path)
		if errors.Is(e, fs.ErrNotExist) {
			return nil
		}
		if e != nil {
			return e
		}
		d.Bytes += v.End
		d.Allocated += v.Allocated
		d.Files++
		switch strings.ToLower(filepath.Ext(path)) {
		case ".qvp":
			d.Data += v.End
			d.DataAllocated += v.Allocated
		case ".wal":
			d.WAL += v.End
			d.WALAllocated += v.Allocated
		case ".tmp":
			d.Temp += v.End
		default:
			d.Other += v.End
		}
		return nil
	})
	check(err)
	if d.Bytes != d.Data+d.WAL+d.Other+d.Temp {
		panic("unaccounted bytes")
	}
	return d
}
func cycles() uint64 {
	var v uint64
	h, e := syscall.GetCurrentProcess()
	check(e)
	ok, _, e := getCycles.Call(uintptr(h), uintptr(unsafe.Pointer(&v)))
	if ok == 0 {
		panic(e)
	}
	return v
}
func processWrites() uint64 {
	var counters [6]uint64
	h, e := syscall.GetCurrentProcess()
	check(e)
	ok, _, e := getIO.Call(uintptr(h), uintptr(unsafe.Pointer(&counters[0])))
	if ok == 0 {
		panic(e)
	}
	return counters[4]
}

type diskFile struct {
	Path              string
	Length, Allocated int64
}

func inventory(root string) []diskFile {
	var files []diskFile
	check(filepath.WalkDir(root, func(path string, item fs.DirEntry, err error) error {
		if err != nil || item.IsDir() {
			return err
		}
		s, err := fileSize(path)
		if err != nil {
			return err
		}
		name, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		files = append(files, diskFile{filepath.ToSlash(name), s.End, s.Allocated})
		return nil
	}))
	return files
}
