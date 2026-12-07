package tsdbv2

import (
	"slices"
	"testing"
)

type timedPairRead struct{ start, elapsed int64 }

var capturePairReads func(four, latest []timedPairRead)

type pairReadSummary struct {
	Requests, DuringAdmission, Over10ms int
	TotalNS, P50NS, P99NS, MaxNS        int64
}

// An epoch admits seven more rounds while the reader issues requests on
// known history and distinct latest-series keys. Synchronize only between
// epochs. Pure writes are timed separately. Count actual admission overlap.
func writeWithPairReads(t *testing.T, db *DB, tags []string) map[string]pairReadSummary {
	t.Helper()
	if err := writeProbeRounds(db, tags, 0, len(tags), 0, 8, 512); err != nil {
		t.Fatal(err)
	}
	type writeEnd struct {
		at  int64
		err error
	}
	var four, latest []timedPairRead
	var fourOverlap, latestOverlap int
	for epoch := range 8 {
		first := 8 + epoch*7
		started, done := make(chan struct{}), make(chan writeEnd, 1)
		go func() {
			close(started)
			err := writeProbeRounds(db, tags, 0, len(tags), first, first+7, 512)
			done <- writeEnd{monotonicNanos(), err}
		}()
		<-started
		for i := range 125 {
			if i%4 == 0 {
				k := epoch*32 + i/4
				id, round := (k*8191+31)%len(tags), (k*7)%(first-3)
				start := monotonicNanos()
				rows, err := db.Query(tags[id], probeSample(id, round).Tms, probeSample(id, round+3).Tms)
				four = append(four, timedPairRead{start, monotonicNanos() - start})
				if err != nil || len(rows) != 4 {
					t.Fatalf("four id %d, %d rows: %v", id, len(rows), err)
				}
				for j, row := range rows {
					checkProfileRow(t, row, probeSample(id, round+j))
				}
			}
			id := ((epoch*125+i)*7919 + 13) % len(tags)
			start := monotonicNanos()
			row, ok, err := db.QueryLatest(tags[id])
			latest = append(latest, timedPairRead{start, monotonicNanos() - start})
			round := int((row.Tms - probeSample(id, 0).Tms) / 1000000)
			if err != nil || !ok || round < first-1 || round >= first+7 {
				t.Fatalf("latest id %d, round %d, visible %v: %v", id, round, ok, err)
			}
			checkProfileRow(t, row, probeSample(id, round))
		}
		end := <-done
		if end.err != nil {
			t.Fatal(end.err)
		}
		for _, q := range four[epoch*32:] {
			if q.start < end.at {
				fourOverlap++
			}
		}
		for _, q := range latest[epoch*125:] {
			if q.start < end.at {
				latestOverlap++
			}
		}
	}
	if capturePairReads != nil {
		capturePairReads(four, latest)
	}
	return map[string]pairReadSummary{"four": summarizePairReads(four, fourOverlap), "latest": summarizePairReads(latest, latestOverlap)}
}

func summarizePairReads(reads []timedPairRead, overlap int) pairReadSummary {
	r := pairReadSummary{Requests: len(reads), DuringAdmission: overlap}
	ns := make([]int64, len(reads))
	for i, q := range reads {
		ns[i] = q.elapsed
		r.TotalNS += q.elapsed
		if q.elapsed > 10_000_000 {
			r.Over10ms++
		}
	}
	slices.Sort(ns)
	r.P50NS, r.P99NS, r.MaxNS = ns[(len(ns)-1)/2], ns[(99*len(ns)+99)/100-1], ns[len(ns)-1]
	return r
}
