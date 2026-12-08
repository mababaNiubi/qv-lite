//go:build !windows

package wal

import "os"

func syncActiveWAL(writer *os.File) error { return writer.Sync() }
