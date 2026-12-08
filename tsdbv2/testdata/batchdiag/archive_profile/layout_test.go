package tsdbv2

import (
	"encoding/binary"
	"os"
	"slices"
	"testing"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/columncodec"
)

type profileLayout struct {
	Parts, Frames, Groups, Runs, Rows                                                     int
	ArchiveBytes, Envelopes, FrameHeaders, FramePayload, Directory                        int64
	RawFrames, GroupHeaders, RunTable, TimeVectors, TimeReferences, QVCHeaders, ValueBody int
	ShortRuns, ShortRunTable, ShortQVCHeaders                                             int
	OneGapVectors, OneGapVectorBytes                                                      int
	Features                                                                              columncodec.ResearchFeatureCounts
}

type profileClock struct {
	ts    []int64
	bytes int
}

// Count stored clocks that omit precisely one tick from the longest observed
// short clock of this group. Count each shared vector once; no model is fitted.
func (m *profileLayout) countOneGap(clocks []profileClock) {
	var base []int64
	for _, c := range clocks {
		if len(c.ts) > len(base) {
			base = c.ts
		}
	}
	for _, c := range clocks {
		if len(c.ts)+1 != len(base) {
			continue
		}
		i := 0
		for i < len(c.ts) && c.ts[i] == base[i] {
			i++
		}
		if slices.Equal(c.ts[i:], base[i+1:]) {
			m.OneGapVectors++
			m.OneGapVectorBytes += c.bytes
		}
	}
}

func (m *profileLayout) group(t *testing.T, raw []byte, seed uint64) {
	g, err := openRowGroup(raw)
	if err != nil {
		t.Fatal(err)
	}
	m.Groups++
	m.GroupHeaders += len(raw) - len(g.table) - len(g.vectors) - len(g.values)
	m.RunTable += len(g.table)
	m.TimeVectors += len(g.vectors)
	var scratch scratchRows
	var clocks []profileClock
	seen := map[*byte]bool{}
	for g.remaining > 0 {
		tableBefore := len(g.table)
		run, err := g.next()
		if err != nil {
			t.Fatal(err)
		}
		m.Runs++
		m.Rows += run.rows
		m.TimeReferences += len(run.times)
		v := run.values
		if len(v) < 8 || string(v[:4]) != "QVC\x01" || v[5] != 0 {
			t.Fatal("expected dense QVC")
		}
		rows, n := binary.Uvarint(v[6:])
		if n <= 0 || rows != uint64(run.rows) {
			t.Fatal("invalid QVC rows")
		}
		_, k := binary.Uvarint(v[6+n:])
		if k <= 0 {
			t.Fatal("invalid QVC tile size")
		}
		header := 6 + n + k
		m.QVCHeaders += header
		m.ValueBody += len(v) - header
		if err := scratch.decodePartRun(g.base, run); err != nil {
			t.Fatal(err)
		}
		if run.rows <= 34 {
			m.ShortRuns++
			m.ShortRunTable += tableBefore - len(g.table)
			m.ShortQVCHeaders += header
			key := &run.times[0]
			if !seen[key] {
				seen[key] = true
				clocks = append(clocks, profileClock{slices.Clone(scratch.ts), len(run.times)})
			}
		}
		m.Features.Audit(scratch.ts, scratch.val, seed^uint64(run.sid)*0x9e3779b97f4a7c15)
	}
	m.countOneGap(clocks)
}

func inspectFinal(t *testing.T, db *DB, details bool) profileLayout {
	var m profileLayout
	s := db.acquire()
	defer db.release(s)
	ids := map[uint64]bool{}
	for _, p := range s.parts {
		st, err := os.Stat(p.path)
		if err != nil {
			t.Fatal(err)
		}
		if ids[p.pid] || st.Size() != archiveHeaderSize+p.size {
			t.Fatal("partition contains another extent", p.path)
		}
		ids[p.pid] = true
		m.Parts++
		m.ArchiveBytes += st.Size()
		m.Envelopes += archiveHeaderSize + partHeaderSize + partFooterSize
		m.Directory += p.size - p.dirOff - partFooterSize
		m.Frames += len(p.foff)
		m.FrameHeaders += int64(partFrameHeader * len(p.foff))
		m.FramePayload += p.dirOff - partHeaderSize - int64(partFrameHeader*len(p.foff))
		if !details {
			continue
		}
		var buf readBuf
		var raw []byte
		frame := int32(-1)
		for i := range p.dir.n {
			ref := p.dir.group(i)
			if ref.frame != frame {
				raw, err = p.frame(int(ref.frame), &buf)
				if err != nil {
					t.Fatal(err)
				}
				m.RawFrames += len(raw)
				frame = ref.frame
			}
			m.group(t, raw[ref.off:ref.off+ref.rawLen], p.pid^uint64(i)*0xd6e8feb86659fd93)
		}
	}
	if m.ArchiveBytes != m.Envelopes+m.Directory+m.FrameHeaders+m.FramePayload ||
		m.RawFrames != m.GroupHeaders+m.RunTable+m.TimeVectors+m.QVCHeaders+m.ValueBody {
		t.Fatal("unaccounted layout bytes", m)
	}
	return m
}
