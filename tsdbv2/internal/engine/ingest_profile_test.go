package engine

import "testing"

func openProfiled(dir string, opts Options) (*Table, error) {
	opts.profile = new(ingestProfile)
	return openTestTable(dir, opts)
}

func TestWorkerProfilingIsOptIn(t *testing.T) {
	for _, tc := range []struct {
		name string
		open func(string, Options) (*Table, error)
	}{{"default", openTestTable}, {"profiled", openProfiled}} {
		t.Run(tc.name, func(t *testing.T) {
			db, err := tc.open(t.TempDir(), Options{FlushInterval: -1})
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			if err := db.Write("g", 1, 1); err != nil {
				t.Fatal(err)
			}
			if got, ok, err := db.QueryLatest("g"); err != nil || !ok || got != (Sample{1, 1}) {
				t.Fatalf("read after write: %v, %t, %v", got, ok, err)
			}
			p := db.ingest.profile
			if (p != nil) != (tc.name == "profiled") {
				t.Fatal("unexpected worker profiling mode")
			}
			if p != nil && threadCycles() != 0 && (p.cpuCycles.Load() == 0 || p.loopCycles.Load() == 0) {
				t.Fatal("profiled worker did not record its cycles")
			}
		})
	}
}
