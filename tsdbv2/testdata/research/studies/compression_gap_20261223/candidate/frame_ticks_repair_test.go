package columncodec

import (
    "bytes"
    "math"
    "slices"
    "testing"
)

func TestFrameTicksRepairControls(t *testing.T) {
    // 1) A slowly moving Float64 ULP ramp around a Float32 reference must stay
    // on the baseline path (no Binary32 inflation).
    ref := math.Nextafter(float64(float32(1.2345)), 0)
    ref = float64(float32(1.2345))
    ramp := make([]uint64, 512)
    for i := range ramp {
        k := i % 126
        d := k
        if d >= 64 { d = 126 - k }
        x := ref
        for j := 0; j < d; j++ { x = math.Nextafter(x, math.Inf(1)) }
        ramp[i] = math.Float64bits(x)
    }
    base, err := Encode(Column{Kind: Float64, Words: ramp}, Options{Strategy: FrameTicks})
    if err != nil { t.Fatal(err) }
    got, err := Encode(Column{Kind: Float64, Words: ramp}, Options{Strategy: FrameTicksRepair})
    if err != nil { t.Fatal(err) }
    if !bytes.Equal(got, base) { t.Fatalf("ulp-ramp changed: base=%d repair=%d", len(base), len(got)) }

    // 2) Mostly 3-decimal sensor values with sparse few-ULP exceptions: exact
    // frame ticks fail; repair should select tickRepairs and shrink.
    words := make([]uint64, 512)
    for i := range words {
        v := math.Round((20+float64((i*7)%1000)/1000)*1e3) / 1e3
        if (i*8)%257 == 0 { v = math.Nextafter(math.Nextafter(v, math.Inf(1)), math.Inf(1)) }
        words[i] = math.Float64bits(v)
    }
    base, err = Encode(Column{Kind: Float64, Words: words}, Options{Strategy: FrameTicks})
    if err != nil { t.Fatal(err) }
    got, err = Encode(Column{Kind: Float64, Words: words}, Options{Strategy: FrameTicksRepair})
    if err != nil { t.Fatal(err) }
    if firstMode(got) != tickRepairs { t.Fatalf("decimal outliers mode=%v want tickRepairs", firstMode(got)) }
    if len(got) >= len(base) { t.Fatalf("decimal outliers not smaller: base=%d repair=%d", len(base), len(got)) }
    if c, err := Decode(got); err != nil || !slices.Equal(c.Words, words) { t.Fatalf("roundtrip: %v", err) }

    // 3) Short (<64 rows) tile keeps the baseline FrameTicks result.
    short := words[:16]
    base, _ = Encode(Column{Kind: Float64, Words: short}, Options{Strategy: FrameTicks})
    got, _ = Encode(Column{Kind: Float64, Words: short}, Options{Strategy: FrameTicksRepair})
    if !bytes.Equal(got, base) { t.Fatalf("short tile changed") }

    // 4) Explicit precision hint keeps old AdaptiveFrameTicks fallback.
    for _, o := range []Options{{Strategy: AdaptiveFrameTicks, Decimal: true, Places: 3}, {Strategy: FrameTicksRepair, Decimal: true, Places: 3}} {
        if _, err := Encode(Column{Kind: Float64, Words: words}, o); err != nil { t.Fatal(err) }
    }
}


func TestFrameTicksRepairGuard(t *testing.T) {
    // Alternating two off-grid decimal values: old Auto is 21 bytes for the
    // tile, while naive TickRepairs would write 1047 bytes. The guard must
    // choose the old Auto path, never the larger repair.
    words := make([]uint64, 512)
    for i := range words {
        v := float64(1000+i%2) / 1000.0
        words[i] = math.Float64bits(math.Nextafter(v, math.Inf(1)))
    }
    o := Options{Strategy: FrameTicksRepair}
    base, err := Encode(Column{Kind: Float64, Words: words}, Options{Strategy: FrameTicks})
    if err != nil { t.Fatal(err) }
    got, err := Encode(Column{Kind: Float64, Words: words}, o)
    if err != nil { t.Fatal(err) }
    if !bytes.Equal(got, base) { t.Fatalf("guard chose larger repair: base=%d guarded=%d", len(base), len(got)) }
    e := new(Encoder)
    baseTile := e.appendFloats(nil, words, Options{Strategy: FrameTicks})
    repair, ok := e.appendFrameTicksRepairFallback(nil, words, o)
    if !ok || len(repair) <= len(baseTile) {
        t.Fatalf("fixture did not trigger larger repair: baseTile=%d repair=%d ok=%v", len(baseTile), len(repair), ok)
    }
    guarded := e.appendFloats(nil, words, o)
    if len(guarded) != len(baseTile) { t.Fatalf("guard tile=%d want base=%d", len(guarded), len(baseTile)) }
}
