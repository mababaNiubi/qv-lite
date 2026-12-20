package engine

import (
	"errors"
	"os"
	"os/exec"
	"testing"
)

func TestTableSingleWriter(t *testing.T) {
	const childDir = "QV2_TEST_OWNED_DIR"
	if dir := os.Getenv(childDir); dir != "" {
		if another, err := openTestTable(dir, Options{}); err == nil {
			another.abandon()
			t.Fatal("second process opened a live table")
		} else if !errors.Is(err, ErrTableInUse) {
			t.Fatalf("unexpected second-process error: %v", err)
		}
		return
	}
	dir := t.TempDir()
	owner, err := openTestTable(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = owner.Close() })
	if err := owner.Write("sensor", 1, 42); err != nil {
		t.Fatal(err)
	}
	if err := owner.Sync(); err != nil {
		t.Fatal(err)
	}
	alias := dir + string(os.PathSeparator) + "."
	if another, err := openTestTable(alias, Options{}); err == nil {
		another.abandon()
		t.Error("second instance opened a live table via a directory alias")
	} else if !errors.Is(err, ErrTableInUse) {
		t.Fatalf("unexpected same-process error: %v", err)
	}
	if interprocessTableLock {
		cmd := exec.Command(os.Args[0], "-test.run=^TestTableSingleWriter$", "-test.timeout=1m")
		cmd.Env = append(os.Environ(), childDir+"="+dir)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Errorf("child open: %v\n%s", err, out)
		}
	}
	if err := owner.Close(); err != nil {
		t.Fatal(err)
	}
	next, err := openTestTable(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = next.Close() })
	if last, ok, err := next.QueryLatest("sensor"); err != nil || !ok || last != (Sample{1, 42}) {
		t.Fatalf("new owner recovered %v, %t, %v", last, ok, err)
	}
}
