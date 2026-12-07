//go:build !windows

package main

import (
	"testing"
	"time"
)

const cooperativeTimingUnit = "elapsed-ns/row"

var cooperativeTimerStart = time.Now()

func cooperativeCounter(testing.TB) uint64 {
	return uint64(time.Since(cooperativeTimerStart))
}
