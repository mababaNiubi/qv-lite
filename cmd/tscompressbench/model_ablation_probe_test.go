package main

import (
	"bytes"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"testing"

	"github.com/mababaNiubi/qv-lite/internal/columncodec"
)

func modelWorkloads(rows int, heldOut bool) []workload {
	type shape struct {
		name string
		kind columnType
	}
	calibration := []shape{
		{"damped-vessel", floatColumn}, {"renewal-counter", integerColumn},
		{"harmonic-probe", floatColumn}, {"wide-noise", integerColumn},
	}
	holdout := []shape{
		{"hysteresis", floatColumn}, {"bidirectional-meter", integerColumn},
		{"motor-speed-drift", floatColumn}, {"quantized-random", integerColumn},
		{"weather-drift", floatColumn}, {"pressure-pulses", floatColumn},
		{"raw-precision-drift", floatColumn}, {"asymmetric-cycle", floatColumn},
	}
	shapes, seed := calibration, uint64(421)
	if heldOut {
		shapes, seed = holdout, 917
	}
	var out []workload
	for id, s := range shapes {
		r := rand.New(rand.NewPCG(seed, uint64(2*id+1)))
		clock := rand.New(rand.NewPCG(seed, uint64(2*id+2)))
		epoch, elapsed, state, counter, gain := int64(probeStartTime), 0.0, 0.0, 0.0, 1.0
		w := workload{name: s.name}
		for block := 0; block < 3; block++ {
			f := (column{kind: s.kind}).resize(rows)
			times := make([]int64, rows)
			for i := range rows {
				row := block*rows + i
				step := int64(1000 + clock.IntN(251) - 125)
				if heldOut && row%171 == 48 {
					step *= int64(3 + clock.IntN(17))
				}
				if heldOut && s.name != "asymmetric-cycle" && row%613 > 311 {
					step += 650
				}
				epoch += step
				times[i] = epoch
				dt := float64(step) / 1000
				elapsed += dt
				var value float64
				switch s.name {
				case "damped-vessel":
					target := 20 + 5*float64((row/389)%3)
					state += (target-state)*(1-math.Exp(-dt/95)) + r.NormFloat64()*0.015
					value = state
				case "renewal-counter":
					counter += dt*(0.42+0.3*math.Sin(elapsed/147)) + r.ExpFloat64()*0.12
					if r.IntN(137) == 0 {
						counter += float64(r.IntN(7))
					}
					value = math.Floor(counter)
				case "harmonic-probe":
					phase := 2 * math.Pi * elapsed / 53
					value = 110 + (9+math.Sin(elapsed/837))*(math.Sin(phase)+0.18*math.Sin(3*phase)) + r.NormFloat64()*0.012
				case "wide-noise":
					value = float64(r.Int64N(1<<30) - (1 << 29))
				case "hysteresis":
					state += gain * dt * (0.015 + 0.004*r.NormFloat64())
					if state > 8 {
						gain = -0.3
					} else if state < 2 {
						gain = 1
					}
					value = math.Round((22+state+r.NormFloat64()*0.025)*10) / 10
				case "bidirectional-meter":
					rate := []float64{0, -1.8, 0.6, 6.2, -0.1}[row/356%5]
					counter += rate*dt + 0.18*r.NormFloat64()
					if row%2279 == 2240 {
						counter = 0
					}
					value = math.Round(counter)
				case "motor-speed-drift":
					state += dt * (0.12 + 0.04*math.Sin(elapsed/360) + 0.01*r.NormFloat64())
					value = (4+float64(row/274%6))*math.Sin(state) + 0.7*math.Sin(4*state) + 0.08*r.NormFloat64()
				case "quantized-random":
					value = 600000 + float64(r.IntN(49))
				case "weather-drift":
					state = 0.988*state + 0.17*r.NormFloat64()
					value = 13 + 2.8*math.Sin(elapsed/900) + math.Cos(elapsed/207) + state
				case "pressure-pulses":
					state = 0.96*state + 0.01*r.NormFloat64()
					if row%163 > 125 && row%163 < 146 {
						state += (3 - state) * 0.29
					}
					value = 72 + state
				case "raw-precision-drift":
					value = 1.25 + 0.03*math.Log1p(elapsed) + 0.0002*r.NormFloat64()
				case "asymmetric-cycle":
					phase := math.Mod(elapsed, 81) / 81
					value = 15*math.Min(phase*3, (1-phase)*1.5) + 0.015*r.NormFloat64()
				}
				if s.kind == integerColumn {
					f.words[i] = uint64(int64(value))
				} else if s.name == "raw-precision-drift" {
					f.words[i] = math.Float64bits(value)
				} else {
					f.words[i] = decimalReading(value, modelScale)
				}
			}
			part := prepare(f)
			part.times = times
			w.blocks = append(w.blocks, part)
		}
		out = append(out, w)
	}
	return out
}

func TestModelAblations(t *testing.T) {
	stage := os.Getenv("QV_MODEL_STAGE")
	if stage != "1" && stage != "2" && stage != "3" {
		t.Skip("set QV_MODEL_STAGE to 1 for prediction, 2 for byte layout, or 3 for grouped controls")
	}
	const rows = 4097
	names := [...]string{"delta", "index-line", "clock-line", "clock-ar", "lift", "clock-lift", "phase", "clock-phase"}
	// Choose using only the calibration split. The guard is checked against the
	// existing direct delta candidate and fixed before looking at the holdout.
	calibration := make(map[string]zstdProbeResult)
	frozen := ""
	for _, heldOut := range []bool{false, true} {
		for _, w := range modelWorkloads(rows, heldOut) {
			split := "calibration"
			if heldOut {
				split = "holdout"
			}
			t.Run(split+"/"+w.name, func(t *testing.T) {
				kind := w.blocks[0].kind
				o := columncodec.Options{Decimal: kind == floatColumn, Places: 3}
				codecs := []floatProbeCodec{layeredCurrent(kind, rows, -1), reviewColumnCodec("columncodec", kind, o)}
				for mode, name := range names {
					if stage == "3" && modelMode(mode) != modelDelta && modelMode(mode) != modelClock && modelMode(mode) != modelClockPhase {
						continue
					}
					codecs = append(codecs, newModelProbeCodec(name+"-rows", kind, modelMode(mode), false))
					if stage != "1" {
						codecs = append(codecs, newModelProbeCodec(name+"-planes", kind, modelMode(mode), true))
					}
					if stage == "3" {
						codecs = append(codecs, newModelLayoutProbeCodec(name+"-grouped", kind, modelMode(mode), true, true))
					}
				}
				stamps, _, err := floatProbeTimes(w)
				if err != nil {
					t.Fatal(err)
				}
				dir := t.TempDir()
				for _, codec := range codecs {
					result := measureZstdCooperation(t, codec, w, stamps, filepath.Join(dir, codec.name+".tsb"))
					if !heldOut {
						sum := calibration[codec.name]
						sum.diskBytes += result.diskBytes
						sum.totalCost += result.totalCost
						calibration[codec.name] = sum
					}
					if heldOut && codec.name == frozen {
						t.Logf("FROZEN %s %s %d %.2f", w.name, frozen, result.diskBytes, result.totalCost)
					}
				}
			})
		}
		if !heldOut {
			frozen = "delta-rows"
			budget := 1.25 * calibration[frozen].totalCost
			for name, result := range calibration {
				current := calibration[frozen]
				if result.totalCost <= budget && (result.diskBytes < current.diskBytes ||
					(result.diskBytes == current.diskBytes && name < frozen)) {
					frozen = name
				}
			}
			t.Logf("SELECTION stage=%s route=%s bytes=%d budget=%.2f", stage, frozen, calibration[frozen].diskBytes, budget)
		}
	}
}

func TestModelBlockRoundTrip(t *testing.T) {
	for _, w := range append(modelWorkloads(129, false), modelWorkloads(129, true)...) {
		f := w.blocks[1]
		for mode := modelDelta; mode <= modelClockPhase; mode++ {
			var sizes [2]int
			for i := range 3 {
				c := newModelLayoutProbeCodec(w.name, f.kind, mode, i != 0, i == 2)
				b, err := c.encode(f)
				if err != nil {
					t.Fatal(err)
				}
				if i < 2 {
					sizes[i] = len(b)
				} else if len(b) != sizes[1]+4 {
					t.Fatalf("grouped controls changed anything besides directory length: %s mode %d", w.name, mode)
				}
				got, err := c.decodeTimed(b, f.times)
				if err != nil {
					t.Fatal(err)
				}
				if _, err = compare(f.column, got, false); err != nil {
					t.Fatalf("%s mode %d: %v", w.name, mode, err)
				}
				for _, bad := range [][]byte{b[:len(b)-1], append(bytes.Clone(b), 0)} {
					if _, err := c.decodeTimed(bad, f.times); err == nil {
						t.Fatalf("%s mode %d accepted malformed stream", w.name, mode)
					}
				}
			}
			if sizes[0] != sizes[1] {
				t.Fatal(fmt.Sprint("layout changed stage-one size: ", w.name, mode, sizes))
			}
		}
	}
}

func TestModelTimestampAndValueFallback(t *testing.T) {
	f := prepare((column{kind: floatColumn}).resize(129))
	f.times = make([]int64, f.rows())
	for i := range f.words {
		f.words[i] = decimalReading(float64(i%10)/modelScale, modelScale)
		f.times[i] = probeStartTime // A zero time span cannot define a line.
	}
	codec := newModelLayoutProbeCodec("check-fallback", f.kind, modelClockPhase, true, true)
	check := func(raw bool) {
		t.Helper()
		b, err := codec.encode(f)
		if err != nil || (b[0] == 0) != raw {
			t.Fatalf("unexpected value fallback, err=%v", err)
		}
		got, err := codec.decodeTimed(b, f.times)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = compare(f.column, got, false); err != nil {
			t.Fatal(err)
		}
	}
	check(false)
	f.words[12] = 0x7ff8000000000042
	check(true)
	f.times[len(f.times)-1]--
	if _, err := codec.encode(f); err == nil {
		t.Fatal("accepted decreasing source timestamps")
	}
}
