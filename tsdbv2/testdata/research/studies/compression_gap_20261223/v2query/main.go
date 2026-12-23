package main

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"sort"
	"time"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/engine"
)

func readFirstTag(path string) (tag string, minTs, maxTs int64, rows int) {
	f, err := os.Open(path); if err != nil { panic(err) }; defer f.Close()
	br := bufio.NewReaderSize(f, 1<<20)
	var h [16]byte; io.ReadFull(br, h[:])
	nt := int(binary.LittleEndian.Uint32(h[4:8])); n := int(binary.LittleEndian.Uint64(h[8:16]))
	for i := 0; i < nt; i++ {
		var l [2]byte; io.ReadFull(br, l[:]); ln := int(binary.LittleEndian.Uint16(l[:])); b := make([]byte, ln); io.ReadFull(br, b)
		if i == 0 { tag = string(b) }
	}
	minTs = int64(1<<62); maxTs = -int64(1<<62)
	var rb [20]byte
	for r := 0; r < n; r++ {
		io.ReadFull(br, rb[:]); ts := int64(binary.LittleEndian.Uint64(rb[:8])); sid := binary.LittleEndian.Uint32(rb[8:12])
		if sid == 0 { rows++; if ts < minTs { minTs = ts }; if ts > maxTs { maxTs = ts } }
	}
	return
}

func main() {
	if len(os.Args) < 3 { fmt.Println("usage: v2query <dbdir> <pan1>"); return }
	dir := os.Args[1]; pan := os.Args[2]
	tag, minTs, maxTs, wantRows := readFirstTag(pan)
	db, err := engine.Open(dir, engine.Options{})
	if err != nil { panic(err) }
	defer db.Close()
	fmt.Println("TABLES", db.TableNames(), "tag", tag, "rows", wantRows, "ts", minTs, maxTs)
	// cold-ish first query
	t := time.Now(); res, err := db.Query("points", tag, minTs, maxTs+1000); first := time.Since(t)
	if err != nil { panic(err) }
	fmt.Printf("QUERY first_ms=%.2f rows=%d\n", float64(first.Microseconds())/1000.0, len(res))
	durs := make([]float64, 0, 9)
	for i := 0; i < 9; i++ {
		t = time.Now(); res, err = db.Query("points", tag, minTs, maxTs+1000); if err != nil { panic(err) }
		durs = append(durs, float64(time.Since(t).Microseconds())/1000.0)
	}
	sort.Float64s(durs)
	fmt.Printf("QUERY warm_min=%.2f median=%.2f max=%.2f rows=%d\n", durs[0], durs[len(durs)/2], durs[len(durs)-1], len(res))
}
