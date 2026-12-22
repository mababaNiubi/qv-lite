package engine

import (
    "fmt"
    "os"
    "testing"
    "time"

    "github.com/klauspost/compress/zstd"
)

func TestZstdLevelSweep(t *testing.T) {
    dir := os.Getenv("QV_ATTR_DB")
    if dir == "" { t.Skip("no QV_ATTR_DB") }
    db, err := Open(dir, Options{Sync: Synced, FlushInterval: -1})
    if err != nil { t.Fatal(err) }
    defer db.Close()
    tbl, err := db.table("points", FloatKind)
    if err != nil { t.Fatal(err) }
    s := tbl.acquire()
    defer tbl.release(s)
    var frames [][]byte
    var actualPayload int64
    var buf readBuf
    for _, p := range s.parts {
        actualPayload += p.dirOff - 80 - int64(13*len(p.foff))
        for i := range p.foff {
            raw, err := p.frame(i, &buf); if err != nil { t.Fatal(err) }
            frames = append(frames, append([]byte(nil), raw...))
        }
    }
    fmt.Printf("SWEEP frames=%d rawMB=%.3f actualPayloadMB=%.3f\n", len(frames), float64(sumLen(frames))/1e6, float64(actualPayload)/1e6)
    type c struct{ name string; level zstd.EncoderLevel; lowMem bool }
    cases := []c{
        {"SpeedDefault(lowmem)", zstd.SpeedDefault, true},
        {"SpeedDefault(fullmem)", zstd.SpeedDefault, false},
        {"SpeedBetter(lowmem)", zstd.SpeedBetterCompression, true},
        {"SpeedBest(lowmem)", zstd.SpeedBestCompression, true},
        {"zstd5(lowmem)", zstd.EncoderLevelFromZstd(5), true},
        {"zstd7(lowmem)", zstd.EncoderLevelFromZstd(7), true},
        {"zstd9(lowmem)", zstd.EncoderLevelFromZstd(9), true},
    }
    for _, tc := range cases {
        enc, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1), zstd.WithEncoderLevel(tc.level), zstd.WithWindowSize(1<<20), zstd.WithLowerEncoderMem(tc.lowMem), zstd.WithZeroFrames(true))
        if err != nil { t.Fatal(err) }
        start:=time.Now(); var total, comp, plain int64
        for _, raw := range frames {
            out := enc.EncodeAll(raw, make([]byte, 0, len(raw)))
            total += int64(len(out)); comp++
            if len(out) >= len(raw) { plain++ }
        }
        payload := int64(0)
        for _, raw := range frames {
            out := enc.EncodeAll(raw, make([]byte, 0, len(raw)))
            if len(out) < len(raw) { payload += int64(len(out)+13) } else { payload += int64(len(raw)+13) }
        }
        fmt.Printf("SWEEP %-22s compMB=%.3f selectedPayloadMB=%.3f deltaVsActual=%+.2f%% plainFrames=%d ms=%d\n", tc.name, float64(total)/1e6, float64(payload)/1e6, (float64(payload)/float64(actualPayload)-1)*100, plain, time.Since(start).Milliseconds())
        enc.Close()
    }
}
func sumLen(xs [][]byte) int64 { var n int64; for _, x := range xs { n+=int64(len(x)) }; return n }
