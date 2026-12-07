package tsdbv2

// Checkpoint and API timestamps share the same monotonic clock. The flush
// worker's existing timing ring gives exact commit ends and seal waits.
func init() {
	beginPairTrace = func(db *DB) func() any {
		var beforeMerge []int64
		observe := db.CommitHook
		db.CommitHook = func(step CommitStep) error {
			if step == StepWALTruncated {
				beforeMerge = append(beforeMerge, monotonicNanos())
			}
			return observe(step)
		}
		waits := map[string][][2]int64{}
		pairBarrier = func(family string, start, end int64) {
			waits[family] = append(waits[family], [2]int64{start, end})
		}
		var reads map[string][]timedPairRead
		capturePairReads = func(four, latest []timedPairRead) {
			reads = map[string][]timedPairRead{"four": four, "latest": latest}
		}
		return func() any {
			pairBarrier, capturePairReads = nil, nil
			var result struct {
				// Each row contains API start/end and embedded wait start/end.
				Reads                   map[string][][4]int64
				SealWaits, OnlineMerges [][2]int64
			}
			db.ftiming.mu.Lock()
			defer db.ftiming.mu.Unlock()
			commits := db.ftiming.commits.spans()
			if len(commits) != len(beforeMerge) || db.ftiming.waits.n > len(db.ftiming.waits.a) {
				panic("incomplete flush timeline")
			}
			base := commits[0].start
			for _, s := range db.ftiming.waits.spans() {
				result.SealWaits = append(result.SealWaits, [2]int64{s.start - base, s.start + s.dur - base})
			}
			for i := 4; i < len(commits); i += 4 {
				s := commits[i]
				result.OnlineMerges = append(result.OnlineMerges, [2]int64{beforeMerge[i] - base, s.start + s.dur - base})
			}
			result.Reads = make(map[string][][4]int64)
			for family, events := range reads {
				if len(events) != len(waits[family]) {
					panic("incomplete query timeline")
				}
				for i, q := range events {
					w := waits[family][i]
					end := q.start + q.elapsed
					if q.start > w[0] || w[0] > w[1] || w[1] > end {
						panic("barrier outside query")
					}
					result.Reads[family] = append(result.Reads[family], [4]int64{q.start - base, end - base, w[0] - base, w[1] - base})
				}
			}
			return result
		}
	}
}
