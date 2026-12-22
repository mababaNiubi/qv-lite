package tsdbv2

import (
	"encoding/binary"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"
)

type clockFrameEvidence struct {
	PID                                   uint64
	Frame, Raw, Stored, AtDefault, AtFast int
	Fast                                  bool
}

// Audit why the frozen writer chose a representation. Check the explanation
// against the writer's actual mode for every distinct stored clock.
func auditClockChoice(t *testing.T, group []byte, reasons map[string]int) {
	g, err := openRowGroup(group)
	if err != nil {
		t.Fatal(err)
	}
	seen := map[*byte]bool{}
	var ts []int64
	for g.remaining > 0 {
		run, err := g.next()
		if err != nil {
			t.Fatal(err)
		}
		if seen[&run.times[0]] {
			continue
		}
		seen[&run.times[0]] = true
		ts, _, err = decodeTimeBlock(run.times, g.base, run.rows, ts[:0])
		if err != nil {
			t.Fatal(err)
		}
		reason := "short"
		if len(ts) > 2*clockProbes {
			step := stepCandidate(ts)
			reason = "no_majority"
			if step > 0 {
				last, cost := 0, uvBytes(uint64(step))
				for i := 1; i < len(ts); i++ {
					delta := ts[i] - ts[i-1]
					if delta != step {
						cost += uvBytes(uint64(i-last)) + svBytes(delta-step)
						last = i
					}
				}
				switch {
				case last == 0:
					reason = "constant"
				case cost > len(ts):
					reason = "budget"
				case cost+1+uvBytes(uint64(len(ts)))+svBytes(ts[0]-g.base) >= len(run.times):
					reason = "no_byte_gain"
				default:
					reason = "exceptions"
				}
			}
		}
		actual, _ := appendClock(nil, ts, g.base)
		if (actual[0] == exceptionClock) != (reason == "exceptions") {
			t.Fatal("choice mismatch", reason)
		}
		reasons[reason]++
	}
}

// Recompress closed, already measured payloads at both levels with the same
// production encoders. The run driver supplies disposable copies of the DBs.
func TestClockFrameEvidence(t *testing.T) {
	root := os.Getenv("QV_CLOCK_EXPLAIN")
	if root == "" {
		t.Skip("explain.py")
	}
	obs := map[string][]clockFrameEvidence{}
	reasons := map[string]int{}
	for _, variant := range []string{"stock", "step"} {
		db, err := Open(filepath.Join(root, variant), Options{PartitionInterval: 31 * 24 * time.Hour, FlushInterval: -1})
		if err != nil {
			t.Fatal(err)
		}
		s := db.acquire()
		for _, p := range s.parts {
			var buf readBuf
			fast := false
			group := 0
			for i := range len(p.foff) {
				raw, err := p.frame(i, &buf)
				if err != nil {
					t.Fatal(err)
				}
				stored := int(binary.LittleEndian.Uint32(buf.comp[4:]))
				if variant == "stock" {
					for group < p.dir.n && p.dir.frame[group] == int32(i) {
						ref := p.dir.group(group)
						auditClockChoice(t, raw[ref.off:ref.off+ref.rawLen], reasons)
						group++
					}
				}
				normal := min(len(raw), len(db.parts.compress(raw, nil, false)))
				quick := min(len(raw), len(db.parts.compress(raw, nil, true)))
				if (!fast && normal != stored) || (fast && quick != stored) {
					t.Fatal("did not reproduce stored payload", variant, p.pid, i)
				}
				obs[variant] = append(obs[variant], clockFrameEvidence{p.pid, i, len(raw), stored, normal, quick, fast})
				fast = len(raw) >= 4<<10 && len(raw)-stored < len(raw)/16
			}
		}
		db.release(s)
		if err = db.Close(); err != nil {
			t.Fatal(err)
		}
	}
	b, err := json.Marshal(obs)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(root, "frames.json"), b, 0644); err != nil {
		t.Fatal(err)
	}
	b, err = json.Marshal(reasons)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(root, "choices.json"), b, 0644); err != nil {
		t.Fatal(err)
	}
}
