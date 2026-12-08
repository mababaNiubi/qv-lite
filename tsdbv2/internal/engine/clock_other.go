//go:build !windows

package engine

import (
	"time"
)

func monotonicNanos() int64 { return time.Now().UnixNano() }

func sinceNanos(earlier int64) time.Duration { return time.Since(time.Unix(0, earlier)) }
