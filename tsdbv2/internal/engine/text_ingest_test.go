package engine

import (
	"bytes"
	"errors"
	"slices"
	"strings"
	"testing"
	"unsafe"

	"github.com/mababaNiubi/qv-lite/internal/columncodec"
	"github.com/mababaNiubi/variant"
)

func TestTextBatchOwnershipAndReplay(t *testing.T) {
	db, err := openSharedTable(t.TempDir(), Options{}, 1, columncodec.String, &Database{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.closeFiles()
	oversize := strings.Repeat("x", MaxTextBytes+1)
	if err := db.enqueueText([]ValuePoint{{"valid", 1, variant.NewString("ok")}, {"bad", 2, variant.NewString(oversize)}}, 0); !errors.Is(err, ErrTextTooLong) {
		t.Fatalf("oversize text returned %v", err)
	}
	if db.cat.count() != 0 || db.ingest.active != nil {
		t.Fatal("invalid batch allocated a series or a queue slot")
	}
	want := []string{"", oversize[:MaxTextBytes], "运行\x00中"}
	p := make([]ValuePoint, len(want))
	for i, v := range want {
		p[i] = ValuePoint{"pump", int64(i), variant.NewString(v)}
	}
	if err := db.enqueueText(p, 0); err != nil {
		t.Fatal(err)
	}
	b := db.ingest.active
	if unsafe.StringData(b.texts[1]) == unsafe.StringData(want[1]) {
		t.Fatal("queued value retained caller's backing storage")
	}
	m := db.write.active
	m.block++
	touched := db.appendTextBatch(m, b.pts, b.texts, nil)
	if len(m.textSnapshot()) != 0 {
		t.Fatal("unlogged string visible")
	}
	m.publishAll(touched)
	old := m.textSnapshot()
	oldRows, _, _, _, _ := m.lookup(0, true)
	if !slices.Equal(old, want) || oldRows[1].word != 1 {
		t.Fatalf("unexpected publication: %d strings, row index %d", len(old), oldRows[1].word)
	}
	// Reuse the queue, and grow the active table's string-reference array.
	// An earlier lookup and the saved text snapshot still correspond.
	firstFrame := bytes.Clone(db.write.walBuf[4:])
	db.recycleLocked(b)
	m.block++
	s := db.cat.resolve("pump")
	extra := make([]string, 100)
	rows := make([]ingestPoint, len(extra))
	for i := range rows {
		extra[i] = "changed"
		rows[i] = ingestPoint{s: s, ts: int64(3 + i)}
	}
	touched = db.appendTextBatch(m, rows, extra, nil)
	m.publishAll(touched)
	if !slices.Equal(old, want) || old[oldRows[1].word] != want[1] {
		t.Fatal("old text view changed after publication")
	}
	if m.bytes < int64(len(want[1])+len(want[2])+len(extra)*len("changed"))+int64(cap(m.wtexts))*stringHeaderBytes+16*int64(len(want)+len(extra)) {
		t.Fatal("memtable undercounted retained payload or indices")
	}
	reopened := &DB{
		shared: &sharedTable{kind: columncodec.String, cutoff: 1, byID: map[uint32]*series{0: s}},
		write:  tableWrite{active: newMemtable()},
	}
	if err := reopened.replayTextFrame(firstFrame); err != nil {
		t.Fatal(err)
	}
	clear(firstFrame)
	if !slices.Equal(reopened.write.active.textSnapshot(), want[1:]) {
		t.Fatal("recovered strings changed when journal released its buffer")
	}
}
