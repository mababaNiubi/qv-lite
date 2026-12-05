//go:build !windows

package tsdbv2

import (
	"os"
	"strconv"
	"strings"
	"time"
)

// Where the process counters are not read, CPU time falls back to wall
// time and I/O to /proc/self/io when it exists.

var cpuStartWall = time.Now()

type procTimes struct{ user, kernel time.Duration }

func processTimes() procTimes {
	return procTimes{user: time.Since(cpuStartWall)}
}

type ioCounts struct {
	readOps, writeOps, otherOps       uint64
	readBytes, writeBytes, otherBytes uint64
}

func ioCounters() ioCounts {
	var c ioCounts
	data, err := os.ReadFile("/proc/self/io")
	if err != nil {
		return c
	}
	for _, line := range strings.Split(string(data), "\n") {
		fields := strings.Fields(line)
		if len(fields) != 2 {
			continue
		}
		v, _ := strconv.ParseUint(fields[1], 10, 64)
		switch fields[0] {
		case "syscr":
			c.readOps = v
		case "syscw":
			c.writeOps = v
		case "read_bytes":
			c.readBytes = v
		case "write_bytes":
			c.writeBytes = v
		}
	}
	return c
}

func procCycles() uint64 { return 0 }

func threadTimes() procTimes { return procTimes{} }
