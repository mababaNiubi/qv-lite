//go:build !windows

package engine

import "os"

func syncActiveWAL(writer *os.File) error { return writer.Sync() }
