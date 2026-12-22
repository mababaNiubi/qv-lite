package engine

import (
    "fmt"
    "os"
    "slices"
    "testing"
)

func TestFinalizeSaved(t *testing.T) {
    dir := os.Getenv("QV_FINAL_DB")
    if dir == "" { t.Skip("no QV_FINAL_DB") }
    db, err := Open(dir, Options{Sync: Synced, FlushInterval: -1})
    if err != nil { t.Fatal(err) }
    tbl, err := db.table("points", FloatKind)
    if err != nil { t.Fatal(err) }
    if err := tbl.Flush(); err != nil { t.Fatal(err) }
    snap := tbl.acquire()
    pids := make([]uint64, 0)
    for _, p := range snap.parts {
        if !slices.Contains(pids, p.pid) { pids = append(pids, p.pid) }
    }
    before := len(snap.parts)
    tbl.release(snap)
    tbl.opts.MaxParts = 1
    for _, pid := range pids {
        for {
            more, err := tbl.mergeOneStep(pid)
            if err != nil { t.Fatal(err) }
            if !more { break }
        }
    }
    snap = tbl.acquire()
    fmt.Printf("FINALIZE beforeParts=%d afterParts=%d partitions=%d\n", before, len(snap.parts), len(pids))
    tbl.release(snap)
    if err := db.Close(); err != nil { t.Fatal(err) }
}

