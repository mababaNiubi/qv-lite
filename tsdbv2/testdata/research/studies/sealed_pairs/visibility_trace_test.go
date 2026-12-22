package tsdbv2

func init() {
	beginPairTrace = func(db *DB) func() any {
		t := &visibilityTrace{
			start:     monotonicNanos(),
			published: make([][2]int64, 0, 4096),
			barriers:  map[string][][4]int64{"four": make([][4]int64, 0, 256), "latest": make([][4]int64, 0, 1000)},
		}
		activeVisibilityTrace = t
		reads := make(map[string][][6]int64)
		capturePairReads = func(four, latest []timedPairRead) {
			for family, events := range map[string][]timedPairRead{"four": four, "latest": latest} {
				if len(events) != len(t.barriers[family]) {
					panic("incomplete visibility timeline")
				}
				for i, q := range events {
					b := t.barriers[family][i]
					start := q.start - t.start
					reads[family] = append(reads[family], [6]int64{start, start + q.elapsed, b[0], b[1], b[2], b[3]})
				}
			}
		}
		return func() any {
			// Flush and Sync have retired all admitted blocks at this point.
			activeVisibilityTrace, capturePairReads = nil, nil
			var waits [][2]int64
			db.ftiming.mu.Lock()
			defer db.ftiming.mu.Unlock()
			if db.ftiming.waits.n > len(db.ftiming.waits.a) {
				panic("incomplete seal wait timeline")
			}
			for _, s := range db.ftiming.waits.spans() {
				waits = append(waits, [2]int64{s.start - t.start, s.start + s.dur - t.start})
			}
			return struct {
				Published, SealWaits [][2]int64
				Reads                map[string][][6]int64
			}{t.published, waits, reads}
		}
	}
}
