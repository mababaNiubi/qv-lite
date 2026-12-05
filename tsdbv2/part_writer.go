package tsdbv2

import (
	"bufio"
	"encoding/binary"
	"os"
	"strings"
)

type partWriter struct {
	store    *partStore
	pool     *compressPool
	pid, id  uint64
	path     string
	f        *os.File
	w        *bufio.Writer
	pos      int64
	raw      []byte // current frame, before compression
	comp     []byte
	compLens []int32
	frames   int
	g        groupBuilder
	rows     uint64
	dir      partDir
	written  int64 // bytes handed to the file
	err      error
}

func (pw *partWriter) write(p []byte) {
	if pw.err != nil {
		return
	}
	n, err := pw.w.Write(p)
	pw.pos += int64(n)
	pw.written += int64(n)
	pw.err = err
}

func (pw *partWriter) groupRoom() int {
	if pw.g.rows >= defaultGroupRows || pw.g.rawLen() >= defaultGroupRaw {
		pw.closeGroup()
	}
	return defaultGroupRows - pw.g.rows
}

// addMemRows transposes just the rows that will go into the next group.
// addRun on the group consumes both columns before either is reused.
func (pw *partWriter) addMemRows(sid uint32, rows []row, buf *flushScratch) error {
	for len(rows) > 0 {
		n := min(len(rows), pw.groupRoom())
		ts, val := buf.ts[:n], buf.val[:n]
		for i, r := range rows[:n] {
			ts[i], val[i] = r.ts, r.val
		}
		if err := pw.g.addRun(sid, ts, val); err != nil {
			return err
		}
		rows = rows[n:]
	}
	return nil
}

// addRun appends a run, splitting it over as many row groups as needed.
func (pw *partWriter) addRun(sid uint32, ts []int64, val []float64) error {
	for len(ts) > 0 {
		n := min(len(ts), pw.groupRoom())
		if err := pw.g.addRun(sid, ts[:n], val[:n]); err != nil {
			return err
		}
		ts, val = ts[n:], val[n:]
	}
	return nil
}

// closeGroup appends the row group to the current frame, opening a new
// frame first when it would not fit.
func (pw *partWriter) closeGroup() {
	g := &pw.g
	if g.runs == 0 {
		return
	}
	if len(pw.raw) > 0 && len(pw.raw)+g.rawLen() > defaultFrameRaw {
		pw.emitFrame()
	}
	rows := g.rows
	sidLo, sidHi, tsLo, tsHi := g.sidLo, g.sidHi, g.tsLo, g.tsHi
	off, n := g.appendTo(&pw.raw)
	pw.dir.add(sidLo, sidHi, tsLo, tsHi, rows, pw.frames, off, n)
	pw.rows += uint64(rows)
}

func (pw *partWriter) emitFrame() {
	if len(pw.raw) == 0 {
		return
	}
	pw.frames++ // directory entries use submission order, even while earlier jobs are in flight
	if pw.pool != nil {
		pw.raw = pw.pool.submit(pw, pw.raw)
		return
	}
	pw.comp = pw.store.compress(pw.raw, pw.comp[:0])
	pw.writeFrame(pw.raw, pw.comp)
	pw.raw = pw.raw[:0]
}

func (pw *partWriter) writeFrame(raw, comp []byte) {
	var hdr [partFrameHeader]byte
	binary.LittleEndian.PutUint32(hdr[0:], uint32(len(raw)))
	binary.LittleEndian.PutUint32(hdr[4:], uint32(len(comp)))
	binary.LittleEndian.PutUint32(hdr[8:], crc32c(raw))
	hdr[12] = pw.store.frameCodec()
	pw.compLens = append(pw.compLens, int32(len(comp)))
	pw.write(hdr[:])
	pw.write(comp)
}

// finish writes the directory, the footer and the real header, then closes
// the temporary file. The caller renames it in a separate step of the
// commit protocol.
func (pw *partWriter) finish() error {
	pw.closeGroup()
	if len(pw.raw) > 0 {
		pw.emitFrame()
	}
	if pw.pool != nil {
		pw.pool.drain()
	}
	if pw.err == nil {
		dir := encodeDirectory(&pw.dir, pw.compLens)
		layout := partLayout{rows: pw.rows, frames: uint32(pw.frames),
			dirOff: pw.pos, dirLen: uint32(len(dir)), dirCRC: crc32c(dir)}
		pw.write(dir)
		pw.write(layout.footer())
		if pw.err == nil {
			pw.err = pw.w.Flush()
		}
		if pw.err == nil {
			header := layout.header(partRef{id: pw.id, pid: pw.pid}, pw.store.frameCodec(), &pw.dir)
			_, pw.err = pw.f.WriteAt(header, 0)
		}
	}
	if pw.err == nil && pw.store.durable {
		pw.err = pw.f.Sync()
	}
	if cerr := pw.f.Close(); pw.err == nil {
		pw.err = cerr
	}
	pw.f = nil
	if pw.err != nil {
		os.Remove(pw.path)
	}
	return pw.err
}

// abort drops an unfinished part, as a crash would.
func (pw *partWriter) abort() {
	if pw.pool != nil {
		pw.pool.drain()
	}
	if pw.f != nil {
		pw.f.Close()
		pw.f = nil
	}
	os.Remove(pw.path)
}

// seal renames the finished file into place and opens it for reading.
func (pw *partWriter) seal() (*part, error) {
	final := strings.TrimSuffix(pw.path, ".tmp")
	if err := os.Rename(pw.path, final); err != nil {
		return nil, err
	}
	return pw.store.open(partRef{id: pw.id, pid: pw.pid})
}
