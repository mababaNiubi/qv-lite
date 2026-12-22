package engine

import (
    "encoding/binary"
    "fmt"
    "os"
    "testing"

    "github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp"
)

func TestV2Attrib(t *testing.T) {
    dir := os.Getenv("QV_ATTR_DB")
    if dir == "" { t.Skip("no QV_ATTR_DB") }
    db, err := Open(dir, Options{Sync: Synced, FlushInterval: -1})
    if err != nil { t.Fatal(err) }
    defer db.Close()
    tbl, err := db.table("points", FloatKind)
    if err != nil { t.Fatal(err) }
    s := tbl.acquire()
    defer tbl.release(s)
    var parts, frames, groups, runs, rows int
    var archiveFileBytes, envelopes, frameHeaders, framePayload, directories int64
    var rawFrames, groupHeaders, runTab, timeVecs, qvcHeaders, qvcBody int64
    var timeRefs, sharedTimeRefs int64
    var denseQVC int
    var modeCounts [32]int
    var modeBytes [32]int64
    var modeRows [32]int64
    partPaths := map[string]bool{}
    var buf readBuf
    for _, p := range s.parts {
        parts++
        if !partPaths[p.path] {
            partPaths[p.path] = true
            st, err := os.Stat(p.path); if err != nil { t.Fatal(err) }
            archiveFileBytes += st.Size()
        }
        envelopes += archiveHeaderSize + qvp.HeaderSize + qvp.FooterSize
        directories += p.size - p.dirOff - qvp.FooterSize
        frameHeaders += int64(qvp.FrameHeaderSize * len(p.foff))
        framePayload += p.dirOff - qvp.HeaderSize - int64(qvp.FrameHeaderSize*len(p.foff))
        frames += len(p.foff)
        gi := 0
        for i := 0; i < len(p.foff); i++ {
            raw, err := p.frame(i, &buf); if err != nil { t.Fatal(err) }
            rawFrames += int64(len(raw))
            for gi < p.dir.N && int(p.dir.Frame[gi]) == i {
                off, n := int(p.dir.Off[gi]), int(p.dir.RawLen[gi])
                if off < 0 || n <= 0 || off+n > len(raw) { t.Fatalf("bad group range %d+%d raw=%d", off,n,len(raw)) }
                gh, rt, tv, _, qh, qb, nRun, nRows, nTimeRefs, nShared, ok := parseGroup(raw[off:off+n], &modeCounts, &modeBytes, &modeRows)
                if !ok { t.Fatalf("bad group") }
                groups++; runs += nRun; rows += nRows; timeRefs += int64(nTimeRefs); sharedTimeRefs += int64(nShared)
                groupHeaders += int64(gh); runTab += int64(rt); timeVecs += int64(tv)
                qvcHeaders += int64(qh); qvcBody += int64(qb)
                if qh > 0 { denseQVC++ }
                gi++
            }
        }
        if gi != p.dir.N { t.Fatalf("groups unvisited %d/%d", gi, p.dir.N) }
    }
    fmt.Printf("ATTR parts=%d frames=%d groups=%d runs=%d rows=%d\n", parts, frames, groups, runs, rows)
    fmt.Printf("ATTR archiveFileBytes=%d envelopes=%d frameHeaders=%d framePayload=%d directories=%d\n", archiveFileBytes, envelopes, frameHeaders, framePayload, directories)
    fmt.Printf("ATTR rawFrames=%d groupHeaders=%d runTab=%d timeVecs=%d timeRefs=%d sharedTimeRefs=%d qvcHeaders=%d qvcBody=%d denseQVC=%d\n", rawFrames, groupHeaders, runTab, timeVecs, timeRefs, sharedTimeRefs, qvcHeaders, qvcBody, denseQVC)
    fmt.Printf("ATTR runModes=%v\n    runModeBytes=%v\n    runModeRows=%v\n", modeCounts, modeBytes, modeRows)
}

// parseGroup splits a raw row group using the public layout in qvp.OpenGroup.
func parseGroup(raw []byte, modeCounts *[32]int, modeBytes *[32]int64, modeRows *[32]int64) (gh, rt, tv, vals, qh, qb, nRun, nRows int, nTimeRefs, nShared int, ok bool) {
    off := 0
    _, n := binary.Varint(raw[off:]); if n <= 0 { return }; off += n
    var h [5]uint64
    for i := range h { v, k := binary.Uvarint(raw[off:]); if k <= 0 { return }; h[i]=v; off+=k }
    gh = off
    if h[2] > uint64(len(raw)-off) { return }
    rt = int(h[2]); rest := raw[off+rt:]
    if h[3] > uint64(len(rest)) { return }
    tv = int(h[3]); vals = int(h[4]); vv := rest[tv:]
    if vals != len(vv) { return }
    nRun = int(h[1]); nRows = int(h[0])
    tab := raw[off:off+rt]; vox := 0; seen := map[[2]int]bool{}
    for r := 0; r < nRun; r++ {
        _, k := binary.Varint(tab); if k <= 0 { return }; tab=tab[k:]
        var f [4]uint64
        for i := range f { v,k2:=binary.Uvarint(tab); if k2<=0 { return }; f[i]=v; tab=tab[k2:] }
        rowsR, toff, tlen, vlen := int(f[0]), int(f[1]), int(f[2]), int(f[3])
        nTimeRefs++
        key := [2]int{toff,tlen}
        if seen[key] { nShared++ } else { seen[key]=true }
        if vox+vlen <= len(vv) {
            v := vv[vox:vox+vlen]; vox += vlen
            if len(v) >= 8 && string(v[:4]) == "QVC\x01" && v[5] == 0 {
                rr, nn := binary.Uvarint(v[6:])
                if nn > 0 && int(rr)==rowsR {
                    _, kk := binary.Uvarint(v[6+nn:])
                    if kk > 0 {
                        hh := 6+nn+kk
                        qh += hh; qb += len(v)-hh
                        if hh < len(v) { m := int(v[hh]); if m>=0 && m<32 { modeCounts[m]++; modeBytes[m]+=int64(len(v)); modeRows[m]+=int64(rowsR) } }
                    }
                }
            }
        }
    }
    if vox != len(vv) { return }
    ok = true
    return
}
