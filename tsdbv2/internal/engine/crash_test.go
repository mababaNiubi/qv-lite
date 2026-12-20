package engine

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp"
	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp/archive"
)

var errCrash = errors.New("injected crash")

// crashHook is a CommitHook that fails the commit at the armed step. Step
// zero is disarmed; real steps start at one.
type crashHook struct{ step atomic.Int32 }

func (h *crashHook) call(s CommitStep) error {
	if CommitStep(h.step.Load()) == s {
		return errCrash
	}
	return nil
}

const (
	crashSeries = 300
	crashRows1  = 10 // committed before the crash
	crashRows2  = 20 // written and visible before the crash
	crashRows3  = 25 // written after the first recovery
)

// layout lists the database directory's files by kind, relative to the root.
func layout(dir string) (tmp, parts, wals, other []string) {
	filepath.Walk(dir, func(path string, info os.FileInfo, err error) error {
		if err != nil || info.IsDir() {
			return nil
		}
		rel, _ := filepath.Rel(dir, path)
		switch {
		case strings.HasSuffix(rel, ".tmp"):
			tmp = append(tmp, rel)
		case strings.HasSuffix(rel, ".qvp") || strings.HasSuffix(rel, ".part"):
			parts = append(parts, rel)
		case strings.HasSuffix(rel, ".wal"):
			wals = append(wals, rel)
		default:
			other = append(other, rel)
		}
		return nil
	})
	return
}

// checkIntact asserts what a recovered database must satisfy: every tag
// reads back exactly its first rows model rows, no temporary file is left
// and every part file on disk is registered in the manifest.
func checkIntact(t *testing.T, db *Table, dir string, tags []string, model [][]Sample, rows int, stage string) {
	t.Helper()
	for i, tag := range tags {
		got, err := db.Query(tag, 0, 1<<62)
		if err != nil {
			t.Fatalf("%s: tag %d: %v", stage, i, err)
		}
		if !slices.Equal(got, model[i][:rows]) {
			t.Fatalf("%s: tag %d: got %d rows, want %d; got[0:3] %v want[0:3] %v",
				stage, i, len(got), rows, got[:min(3, len(got))], model[i][:3])
		}
	}
	tmp, parts, _, _ := layout(dir)
	if len(tmp) != 0 {
		t.Errorf("%s: temporary files left: %v", stage, tmp)
	}
	want := make(map[string]bool)
	snap := db.acquire()
	defer db.release(snap)
	for _, p := range snap.parts {
		rel, err := filepath.Rel(dir, p.path)
		if err != nil {
			t.Fatal(err)
		}
		want[rel] = true
		var header [qvp.HeaderSize]byte
		if _, err := p.f.ReadAt(header[:], 0); err != nil || binary.LittleEndian.Uint64(header[16:]) != p.id || binary.LittleEndian.Uint64(header[8:]) != p.pid {
			t.Fatalf("%s: missing registered extent %d/%d: %v", stage, p.pid, p.id, err)
		}
	}
	for _, path := range parts {
		if !want[path] {
			t.Errorf("%s: orphan file %s", stage, path)
		}
		delete(want, path)
	}
	if len(want) != 0 {
		t.Errorf("%s: missing registered files %v", stage, want)
	}
}

// crashPhase1 commits the first rows.
func crashPhase1(t *testing.T, db *Table, tags []string, model [][]Sample) {
	t.Helper()
	writePolledRange(t, db, tags, model, 0, crashRows1, 64)
	if err := db.Flush(); err != nil {
		t.Fatalf("first commit: %v", err)
	}
}

// crashPhase2 writes the second memtable, the one the crash catches.
func crashPhase2(t *testing.T, db *Table, tags []string, model [][]Sample) {
	t.Helper()
	writePolledRange(t, db, tags, model, crashRows1, crashRows2, 64)
	// A query drains the staging buffer, so these rows are in the WAL.
	if _, err := db.Query(tags[0], 0, 1<<62); err != nil {
		t.Fatal(err)
	}
}

// crashSequence is the workload every crash test runs: one commit, then a
// second memtable that is written and durable when the crash comes.
func crashSequence(t *testing.T, db *Table, tags []string, model [][]Sample) {
	t.Helper()
	crashPhase1(t, db, tags, model)
	crashPhase2(t, db, tags, model)
}

var crashOptions = Options{FlushInterval: -1, FloatPrecision: 2}

// TestCrashAtEveryCommitStep injects a failure at each step of the commit
// protocol and checks the recovered database: every acknowledged row is
// there exactly once, and nothing unreadable is left on disk.
func TestCrashAtEveryCommitStep(t *testing.T) {
	tags, model := buildModel(crashSeries, crashRows3)
	for step := StepSealed; step <= StepWALTruncated; step++ {
		t.Run(fmt.Sprintf("step%d", int(step)), func(t *testing.T) {
			dir := t.TempDir()
			db, err := openTestTable(dir, crashOptions)
			if err != nil {
				t.Fatal(err)
			}
			hook := &crashHook{}
			db.CommitHook = hook.call
			crashSequence(t, db, tags, model)
			hook.step.Store(int32(step))
			if err := db.Flush(); !errors.Is(err, errCrash) {
				t.Fatalf("flush at step %d: got %v, want the injected crash", int(step), err)
			}
			db.abandon() // the process dies here

			db, err = openTestTable(dir, crashOptions)
			if err != nil {
				t.Fatalf("reopen after crash at step %d: %v", int(step), err)
			}
			t.Cleanup(func() { _ = db.Close() })
			checkIntact(t, db, dir, tags, model, crashRows2, fmt.Sprintf("recovered from step %d", int(step)))

			// The recovered database keeps working: more rows, a commit, a
			// clean close and another reopen.
			writePolledRange(t, db, tags, model, crashRows2, crashRows3, 64)
			if err := db.Flush(); err != nil {
				t.Fatalf("commit after recovery: %v", err)
			}
			if err := db.Close(); err != nil {
				t.Fatalf("close after recovery: %v", err)
			}
			db, err = openTestTable(dir, crashOptions)
			if err != nil {
				t.Fatalf("reopen after clean close: %v", err)
			}
			t.Cleanup(func() { _ = db.Close() })
			checkIntact(t, db, dir, tags, model, crashRows3, "second reopen")
		})
	}
}

// TestCrashChildProcess runs the same injection in a child process that
// really exits inside the commit, so that user-space buffers and file
// handles are lost the way a crash loses them.
func TestCrashChildProcess(t *testing.T) {
	if os.Getenv("QV2_CRASH_CHILD") != "" {
		crashChild(t)
		return
	}
	tags, model := buildModel(crashSeries, crashRows3)
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	for step := StepSealed; step <= StepWALTruncated; step++ {
		t.Run(fmt.Sprintf("step%d", int(step)), func(t *testing.T) {
			dir := t.TempDir()
			cmd := exec.Command(exe, "-test.run=^TestCrashChildProcess$", "-test.timeout=2m")
			cmd.Env = append(os.Environ(),
				"QV2_CRASH_CHILD="+strconv.Itoa(int(step)), "QV2_CRASH_DIR="+dir)
			out, err := cmd.CombinedOutput()
			if cmd.ProcessState == nil || cmd.ProcessState.ExitCode() != 3 {
				t.Fatalf("child at step %d: %v, output:\n%s", int(step), err, out)
			}
			db, err := openTestTable(dir, crashOptions)
			if err != nil {
				t.Fatalf("reopen after a real exit at step %d: %v\nchild output:\n%s", int(step), err, out)
			}
			t.Cleanup(func() { _ = db.Close() })
			checkIntact(t, db, dir, tags, model, crashRows2, fmt.Sprintf("recovered from a real exit at step %d", int(step)))
		})
	}
}

// crashChild is the child's body. Exit code 3 means the injected exit
// happened; anything else means the child failed before it.
func crashChild(t *testing.T) {
	step, _ := strconv.Atoi(os.Getenv("QV2_CRASH_CHILD"))
	db, err := openTestTable(os.Getenv("QV2_CRASH_DIR"), crashOptions)
	if err != nil {
		fmt.Fprintln(os.Stderr, "child open:", err)
		os.Exit(2)
	}
	tags, model := buildModel(crashSeries, crashRows3)
	// The hook exits the process at the armed step. It stays disarmed
	// until both phases are written, so the first commit succeeds and the
	// exit happens in the second.
	var armed atomic.Int32
	db.CommitHook = func(s CommitStep) error {
		if int32(s) == armed.Load() {
			os.Exit(3)
		}
		return nil
	}
	crashSequence(t, db, tags, model)
	armed.Store(int32(step))
	db.Flush()
	fmt.Fprintln(os.Stderr, "child: the commit finished without reaching the step")
	os.Exit(4)
}

// TestRecoveryToleratesTornFiles leaves the debris a crash or a bad sector
// can produce and checks that recovery discards it without losing data.
func TestRecoveryToleratesTornFiles(t *testing.T) {
	tags, model := buildModel(50, 30)
	dir := t.TempDir()
	db, err := openTestTable(dir, crashOptions)
	if err != nil {
		t.Fatal(err)
	}
	writePolled(t, db, tags, model, 64)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	_, parts, wals, _ := layout(dir)
	if len(wals) != 1 || len(parts) != 1 {
		t.Fatalf("expected one WAL segment and one part, got %v and %v", wals, parts)
	}
	// An interrupted header, shorter than even a SERIES record header.
	const garbageLen = 7
	garbage := bytes.Repeat([]byte{0xA5}, garbageLen)
	appendGarbage := func(name string) {
		f, err := os.OpenFile(name, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o644)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.Write(garbage); err != nil {
			t.Fatal(err)
		}
		f.Close()
	}
	torn := []string{filepath.Join(dir, parts[0]), filepath.Join(dir, wals[0]), filepath.Join(testTableDir(dir), "MANIFEST"), filepath.Join(testTableDir(dir), "SERIES")}
	sizeBefore := map[string]int64{}
	for _, name := range torn {
		appendGarbage(name)
		st, _ := os.Stat(name)
		sizeBefore[name] = st.Size()
	}
	partDir := filepath.Dir(filepath.Join(dir, parts[0]))
	appendGarbage(filepath.Join(partDir, ".qv-extent-999999.tmp"))
	appendGarbage(filepath.Join(partDir, archive.Name(0, 999999)))

	db, err = openTestTable(dir, crashOptions)
	if err != nil {
		t.Fatalf("reopen with torn files: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	checkIntact(t, db, dir, tags, model, 30, "recovered with torn files")
	for name, size := range sizeBefore {
		st, err := os.Stat(name)
		if err != nil {
			t.Fatal(err)
		}
		if st.Size() != size-garbageLen {
			t.Errorf("%s: %d bytes after recovery, want %d (the garbage cut off)", filepath.Base(name), st.Size(), size-garbageLen)
		}
	}
}

// TestCorruptionIsDetected flips one bit in a committed part. A damaged
// frame must surface as an error on the tags it holds, never as wrong
// rows. A damaged directory isolates exactly the extent that owns it.
func TestCorruptionIsDetected(t *testing.T) {
	tags, model := buildModel(50, 30)
	damage := func(t *testing.T, where string) (dir string) {
		t.Helper()
		dir = t.TempDir()
		db, err := openTestTable(dir, crashOptions)
		if err != nil {
			t.Fatal(err)
		}
		writePolled(t, db, tags, model, 64)
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		_, parts, _, _ := layout(dir)
		path := filepath.Join(dir, parts[0])
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		at := archiveHeaderSize + qvp.HeaderSize + qvp.FrameHeaderSize + 5 // inside the compressed payload of frame 0
		if where == "directory" {
			at = archiveHeaderSize + int(binary.LittleEndian.Uint64(data[archiveHeaderSize+56:])) + 2
		}
		if at >= len(data) {
			t.Fatalf("offset %d outside the %d byte part", at, len(data))
		}
		data[at] ^= 0x01
		if err := os.WriteFile(path, data, 0o644); err != nil {
			t.Fatal(err)
		}
		return dir
	}

	// Every byte of the frame area, one bit flipped at a time. A flip must
	// either be reported or leave the data exactly as written; it must
	// never change what a query returns.
	t.Run("single-bit scan", func(t *testing.T) {
		dir := t.TempDir()
		db, err := openTestTable(dir, crashOptions)
		if err != nil {
			t.Fatal(err)
		}
		writePolled(t, db, tags, model, 64)
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		_, parts, _, _ := layout(dir)
		path := filepath.Join(dir, parts[0])
		orig, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		dirOff := archiveHeaderSize + int(binary.LittleEndian.Uint64(orig[archiveHeaderSize+56:]))
		reported, harmless, silent := 0, 0, []int{}
		for at := archiveHeaderSize + qvp.HeaderSize; at < dirOff; at++ {
			data := bytes.Clone(orig)
			data[at] ^= 0x01
			if err := os.WriteFile(path, data, 0o644); err != nil {
				t.Fatal(err)
			}
			db, err := openTestTable(dir, crashOptions)
			if err == nil && db.DamagedParts() > 0 {
				// Set aside at open: reported, not silent.
				db.Close()
				err = errCorrupt
			}
			if err != nil {
				reported++
				continue
			}
			failed := false
			for i, tag := range tags {
				got, err := db.Query(tag, 0, 1<<62)
				if err != nil {
					failed = true
					continue
				}
				if !slices.Equal(got, model[i]) {
					silent = append(silent, at)
					break
				}
			}
			if failed {
				reported++
			} else {
				harmless++
			}
			db.Close()
		}
		os.WriteFile(path, orig, 0o644)
		t.Logf("%d byte positions flipped one bit at a time: %d reported by an error, %d harmless, %d changed the data silently",
			dirOff-archiveHeaderSize-qvp.HeaderSize, reported, harmless, len(silent))
		if len(silent) > 0 {
			t.Errorf("a flipped bit changed what a query returned without any error, at byte offsets %v (frame data starts at %d)", silent[:min(8, len(silent))], qvp.HeaderSize)
		}
	})
	t.Run("directory", func(t *testing.T) {
		dir := damage(t, "directory")
		// A damaged directory costs its own part, not the database: the
		// part is set aside and counted, and everything else opens.
		db, err := openTestTable(dir, crashOptions)
		if err != nil {
			t.Fatalf("the database does not open: %v", err)
		}
		t.Cleanup(func() { _ = db.Close() })
		if n := db.DamagedParts(); n != 1 {
			t.Errorf("%d damaged parts reported, want 1", n)
		}
		if n := db.PartCount(); n != 0 {
			t.Errorf("%d parts opened, want 0", n)
		}
		for i, tag := range tags {
			if got, err := db.Query(tag, 0, 1<<62); err != nil || len(got) != 0 {
				t.Fatalf("tag %d: %d rows, %v; the damaged part's rows are gone, not wrong", i, len(got), err)
			}
		}
		if _, parts, _, _ := layout(dir); len(parts) != 0 {
			t.Errorf("parts left in place: %v", parts)
		}
		// The database still works, and the next open has nothing left
		// to complain about.
		writePolled(t, db, tags, model, 64)
		if err := db.Flush(); err != nil {
			t.Fatal(err)
		}
		checkReadBack(t, db, tags, model, "written after a part was set aside")
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		db, err = openTestTable(dir, crashOptions)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		if n := db.DamagedParts(); n != 0 {
			t.Errorf("%d damaged parts on the second open, want 0", n)
		}
		checkReadBack(t, db, tags, model, "reopened after a part was set aside")
	})
	t.Run("one of several parts", func(t *testing.T) {
		dir := t.TempDir()
		db, err := openTestTable(dir, crashOptions)
		if err != nil {
			t.Fatal(err)
		}
		const commits, per = 3, 10
		small, model := buildModel(20, commits*per)
		for k := 0; k < commits; k++ {
			writePolledRange(t, db, small, model, k*per, (k+1)*per, 64)
			if err := db.Flush(); err != nil {
				t.Fatal(err)
			}
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		_, parts, _, _ := layout(dir)
		if len(parts) != 1 {
			t.Fatalf("three commits should share one archive, got %v", parts)
		}
		path := filepath.Join(dir, parts[0])
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		second := archiveHeaderSize + int(binary.LittleEndian.Uint64(data[4:])) // second envelope
		if id := binary.LittleEndian.Uint64(data[second+12:]); id != 1 {
			t.Fatalf("second extent ID %d", id)
		}
		body := data[second+archiveHeaderSize:]
		body[int(binary.LittleEndian.Uint64(body[56:]))+2] ^= 1
		if err := os.WriteFile(path, data, 0o644); err != nil {
			t.Fatal(err)
		}
		db, err = openTestTable(dir, crashOptions)
		if err != nil {
			t.Fatalf("the database does not open: %v", err)
		}
		t.Cleanup(func() { _ = db.Close() })
		if n := db.DamagedParts(); n != 1 {
			t.Errorf("%d damaged parts reported, want 1", n)
		}
		if n := db.PartCount(); n != commits-1 {
			t.Errorf("%d parts opened, want %d", n, commits-1)
		}
		for i, tag := range small {
			got, err := db.Query(tag, 0, 1<<62)
			if err != nil {
				t.Fatalf("tag %d: %v", i, err)
			}
			// What is left must be the other commits' rows, exactly.
			missing := -1
			for k := 0; k < commits; k++ {
				want := append(slices.Clone(model[i][:k*per]), model[i][(k+1)*per:]...)
				if slices.Equal(got, want) {
					missing = k
					break
				}
			}
			if missing != 1 {
				t.Fatalf("tag %d: %d rows left; they are not the rows of the other two commits (they match a missing commit %d)", i, len(got), missing)
			}
		}
	})
}
