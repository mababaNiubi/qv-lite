//go:build !windows

package tsdbv2

import "os"

func syncActiveWAL(writer *os.File) error { return writer.Sync() }
