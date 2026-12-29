package engine

import (
	"os"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"testing"
	"time"
)

// TestFlushAlloc isolates one dense memtable commit from the writes that
// filled it. QV2_AB enables it; QV2_PROFILE_DIR keeps the profiles.
func TestFlushAlloc(t *testing.T) {
	if os.Getenv("QV2_AB") == "" {
		t.Skip("set QV2_AB=1 to run")
	}
	// Leave room for series bookkeeping below the default 32 MiB seal.
	const rows = (32<<20)/16 - 152
	const lateAt = rows / 2
	const batch = 2048
	db, err := openTestTable(t.TempDir(), Options{FlushInterval: -1, FloatPrecision: 2, ingestBlockRows: batch})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	dir := os.Getenv("QV2_PROFILE_DIR")
	if dir == "" {
		dir = t.TempDir()
	} else if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}

	buf := make([]Point, 0, batch)
	write := func(late bool) {
		buf = buf[:0]
		for i := 0; i < rows; i++ {
			ts := abBase + int64(i)*int64(time.Millisecond)
			if late && i == lateAt {
				// Place this row between two existing millisecond timestamps.
				ts -= int64(500*time.Millisecond) - 1
			}
			buf = append(buf, Point{Tag: "dense", Timestamp: ts, Value: float64(i)})
			if len(buf) == cap(buf) || i == rows-1 {
				if err := db.WriteBatch(buf); err != nil {
					t.Fatal(err)
				}
				buf = buf[:0]
			}
		}
		if err := db.waitIngest(); err != nil {
			t.Fatal(err)
		}
	}
	profile := func(name string) {
		// Publish allocation samples from the preceding phase before taking
		// each snapshot. The precise flush total comes from ReadMemStats.
		runtime.GC()
		f, err := os.Create(filepath.Join(dir, name+".pprof"))
		if err != nil {
			t.Fatal(err)
		}
		err = pprof.Lookup("allocs").WriteTo(f, 0)
		cerr := f.Close()
		if err != nil {
			t.Fatal(err)
		}
		if cerr != nil {
			t.Fatal(cerr)
		}
	}
	for _, c := range []struct {
		name             string
		late, alloc, cpu bool
	}{
		{name: "ordered_first"},
		{name: "late_first", late: true},
		{name: "late", late: true, alloc: true},
		{name: "late_profiled", late: true, alloc: true, cpu: true},
		{name: "ordered_profiled", alloc: true, cpu: true},
	} {
		before := db.Stats()
		var start, filled, m0, m1 runtime.MemStats
		runtime.ReadMemStats(&start)
		write(c.late)
		runtime.ReadMemStats(&filled)
		if db.write.active.Rows != rows || db.Stats().Commits != before.Commits {
			t.Fatalf("%s: expected all %d rows in one unsealed memtable, got %d", c.name, rows, db.write.active.Rows)
		}

		if c.alloc {
			profile(c.name + "_alloc_before")
		}
		var cf *os.File
		if c.cpu {
			cf, err = os.Create(filepath.Join(dir, c.name+"_cpu.pprof"))
			if err != nil {
				t.Fatal(err)
			}
			if err := pprof.StartCPUProfile(cf); err != nil {
				cf.Close()
				t.Fatal(err)
			}
		}
		runtime.ReadMemStats(&m0)
		t0, c0 := monotonicNanos(), cpuNanos()
		err = db.Flush()
		cpu, wall := cpuNanos()-c0, monotonicNanos()-t0
		runtime.ReadMemStats(&m1)
		if c.cpu {
			pprof.StopCPUProfile()
			if err := cf.Close(); err != nil {
				t.Fatal(err)
			}
		}
		if err != nil {
			t.Fatal(err)
		}
		if c.alloc {
			profile(c.name + "_alloc")
		}

		after := db.Stats()
		if after.Commits != before.Commits+1 || after.PartsWritten != before.PartsWritten+1 || after.Merges != before.Merges {
			t.Fatalf("%s: expected one commit, one part and no merge, before %+v, after %+v", c.name, before, after)
		}
		bytes := m1.TotalAlloc - m0.TotalAlloc
		t.Logf("commit of %d rows, %-16s wall %6.1f ms, process CPU %6.1f ms, %6.2f MB in %d objects (%.2f bytes per row); %d parts after it; ingest %.2f MB",
			rows, c.name, float64(wall)/1e6, float64(cpu)/1e6, float64(bytes)/1e6, m1.Mallocs-m0.Mallocs,
			float64(bytes)/rows, after.PartsWritten, float64(filled.TotalAlloc-start.TotalAlloc)/1e6)
	}
	t.Logf("profiles in %s", dir)
}
