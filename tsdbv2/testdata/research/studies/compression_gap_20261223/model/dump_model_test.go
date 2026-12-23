package engine

import (
    "encoding/binary"
    "encoding/json"
    "fmt"
    "math"
    "os"
    "testing"

    "github.com/mababaNiubi/qv-lite/tsdbv2/internal/columncodec"
    "github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp"
)

type modelRow struct {
    N int `json:"n"`
    OldMode int `json:"old_mode"`
    NewMode int `json:"new_mode"`
    OldBody int `json:"old_body"`
    NewBody int `json:"new_body"`
    NewPlaces int `json:"new_places"`
    OldModel int `json:"old_model"`
    P []modelP `json:"p"`
}
type modelP struct {
    Exact int `json:"e"`
    Exc int `json:"x"`
    CorrBytes int `json:"cb"`
    SparseBytes int `json:"sb"`
    BitmapBytes int `json:"mb"`
    TickBytes int `json:"tb"`
    Tick2Bytes int `json:"t2b"`
    Changes int `json:"ch"`
    Distinct int `json:"u"`
    MaxBits int `json:"mx"`
}

func qvcHeaderLen(b []byte) int {
    if len(b) < 8 || string(b[:4]) != "QVC\x01" { return 0 }
    i := 6
    rows, n := binary.Uvarint(b[i:]); if n <= 0 { return 0 }; i += n
    _, n = binary.Uvarint(b[i:]); if n <= 0 { return 0 }; i += n
    if b[5]&1 != 0 { i += int((rows+7)/8) }
    return i
}
func varintSize(x uint64) int { n:=1; for x>=0x80 { x>>=7; n++ }; return n }
func zig(x uint64) uint64 { return (x << 1) ^ uint64(int64(x)>>63) }

func TestDumpModelTiles(t *testing.T) {
    dir := os.Getenv("QV_ATTR_DB")
    out := os.Getenv("QV_DUMP_OUT")
    if dir == "" || out == "" { t.Skip("no env") }
    db, err := Open(dir, Options{Sync: Synced, FlushInterval: -1}); if err != nil { t.Fatal(err) }
    defer db.Close()
    tbl, err := db.table("points", FloatKind); if err != nil { t.Fatal(err) }
    s := tbl.acquire(); defer tbl.release(s)
    f, err := os.Create(out); if err != nil { t.Fatal(err) }; defer f.Close()
    var buf readBuf
    total, failed, written := 0, 0, 0
    for _, p := range s.parts {
        gi := 0
        for i := 0; i < len(p.foff); i++ {
            rawFrame, err := p.frame(i, &buf); if err != nil { t.Fatal(err) }
            for gi < p.dir.N && int(p.dir.Frame[gi]) == i {
                off, n := int(p.dir.Off[gi]), int(p.dir.RawLen[gi])
                g, err := qvp.OpenGroup(rawFrame[off:off+n]); if err != nil { t.Fatal(err) }
                for g.More() {
                    run, err := g.Next(); if err != nil { t.Fatal(err) }
                    col, err := columncodec.Decode(run.Values); if err != nil { t.Fatalf("decode: %v", err) }
                    words := col.Words; total++
                    oldEnc, err := columncodec.Encode(col, columncodec.Options{Strategy: columncodec.FrameTicks}); if err != nil { t.Fatal(err) }
                    newEnc, err := columncodec.Encode(col, columncodec.Options{Strategy: columncodec.FrameTicksRepair}); if err != nil { t.Fatal(err) }
                    oh, nh := qvcHeaderLen(oldEnc), qvcHeaderLen(newEnc)
                    oldBody, newBody := len(oldEnc)-oh, len(newEnc)-nh
                    oldMode, newMode := -1, -1
                    newPlaces := -1
                    if oldBody > 0 { oldMode = int(oldEnc[oh]) }
                    if newBody > 0 { newMode = int(newEnc[nh]); if newBody > 1 && (newMode == 7 || newMode == 23) { newPlaces = int(newEnc[nh+1]) } }
                    if oldMode == 25 && oldBody == newBody { continue }
                    failed++
                    nrow := modelRow{N: len(words), OldMode: oldMode, NewMode: newMode, OldBody: oldBody, NewBody: newBody, NewPlaces: newPlaces, OldModel: oldFallbackModel(words)}
                    for places := 0; places <= 7; places++ {
                        scale := math.Pow10(places)
                        var qs []int64
                        mp := modelP{}
                        prevPos := -1
                        for idx, word := range words {
                            product := math.Float64frombits(word) * scale
                            if !(product > -0x1p62 && product < 0x1p62) { mp.Exc = -1; break }
                            q := int64(math.Round(product))
                            ref := math.Float64bits(float64(q) / scale)
                            diff := word - ref
                            if diff == 0 { mp.Exact++; qs = append(qs, q); continue }
                            mp.Exc++
                            enc := zig(diff)
                            mp.CorrBytes += varintSize(enc)
                            mp.BitmapBytes = (len(words)+7)/8
                            mp.SparseBytes += varintSize(uint64(idx-prevPos)) + varintSize(enc)
                            prevPos = idx
                            if bits := 64 - bitsLen64(enc); bits > mp.MaxBits { mp.MaxBits = bits }
                            qs = append(qs, q)
                        }
                        if mp.Exc < 0 { nrow.P = append(nrow.P, mp); continue }
                        if prevPos >= 0 { mp.SparseBytes += varintSize(uint64(mp.Exc)) }
                        if mp.Exc == 0 { mp.SparseBytes = 0; mp.BitmapBytes = 0; mp.CorrBytes = 0 }
                        if len(qs) > 0 {
                            mp.TickBytes = varintSize(zig(uint64(qs[0])))
                            prev := qs[0]
                            for _, q := range qs[1:] {
                                if q != prev { mp.Changes++ }
                                d := uint64(q - prev)
                                mp.TickBytes += varintSize(zig(d))
                                prev = q
                            }
                            mp.Tick2Bytes = varintSize(zig(uint64(qs[0])))
                            if len(qs) > 1 { mp.Tick2Bytes += varintSize(zig(uint64(qs[1]-qs[0]))) }
                            for i := 2; i < len(qs); i++ { dd := uint64((qs[i]-qs[i-1]) - (qs[i-1]-qs[i-2])); mp.Tick2Bytes += varintSize(zig(dd)) }
                            seen := map[int64]bool{}
                            for _, q := range qs { seen[q] = true }; mp.Distinct = len(seen)
                        }
                        nrow.P = append(nrow.P, mp)
                    }
                    b, _ := json.Marshal(nrow); f.Write(append(b, '\n')); written++
                }
                gi++
            }
        }
    }
    fmt.Printf("DUMP totalRuns=%d failed/written=%d\n", total, written)
}
func bitsLen64(x uint64) int { n:=0; for x>0 { n++; x>>=1 }; return n }


// oldFallbackModel computes the exact byte count of the old no-hint fallback
// (rawWords or floatTail/previousXOR) from full-group stats, without making
// the encoded bytes. It mirrors the fixed formulas in float.go/residuals.go.
func oldFallbackModel(words []uint64) int {
    n := len(words)
    raw := 1 + 8*n
    if n < 4 { return raw }
    wide, sampled := 0, 0
    for _, start := range [2]int{1, max(1, n/2-6)} {
        for i := start; i < min(start+12, n); i++ {
            if bitsLen64(words[i]^words[i-1]) >= 54 { wide++ }
            sampled++
        }
    }
    if wide*2 >= sampled { return raw }
    // floatTail header: mode + 0 + 0, predictor previousXOR, first seed word.
    cost := 3 + 1 + 8
    res := make([]uint64, n-1)
    for i := 1; i < n; i++ { res[i-1] = words[i] ^ words[i-1] }
    same := true
    for _, v := range res[1:] { if v != res[0] { same = false; break } }
    if same && (len(res) > 2 || res[0] == 0) {
        body := cost + 1 + varintSize(res[0])
        if body >= raw { return raw }
        return body
    }
    var widths [9]int
    for _, v := range res { widths[(bitsLen64(v)+7)/8]++ }
    width, best := 8, len(res)*8+1
    covered := 0
    for w := 0; w < 8; w++ {
        if len(res)*w+1 >= best { break }
        covered += widths[w]
        c := len(res)*w + varintSize(uint64(len(res)-covered))
        for k := w + 1; k < 9; k++ {
            c += widths[k] * (2 + (8*(k-w)+6)/7)
        }
        if c < best { width, best = w, c }
    }
    body := cost + 1 // residual tag byte
    body += len(res) * width
    if width < 8 {
        patches := 0
        for k := width + 1; k < 9; k++ { patches += widths[k] }
        body += varintSize(uint64(patches))
        for _, v := range res {
            high := v >> (width * 8)
            if high != 0 { body += 2 + varintSize(high) }
        }
    }
    if body >= raw { return raw }
    return body
}
