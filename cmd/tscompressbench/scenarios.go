package main

import (
	"math"
	"math/rand/v2"
)

// Application workloads keep the signal and RNG state across block boundaries.
// Related variants share the same underlying series and use a separate noise stream.
func applicationWorkloads(rows, blocks int, seed uint64, selected func(string) bool) []workload {
	type profile struct {
		name     string
		kind     columnType
		stream   uint64
		generate func(signal, noise *rand.Rand) func(int) uint64
		missing  func(int) bool
	}
	const (
		hvacStream = 100 + iota
		temperatureStream
		stockStream
		sineStream
		trendStream
		gridFrequencyStream
		gridTelemetryStream
		gridWaveformStream
		eventsStream
	)
	labels := [...]string{"自动", "制冷", "制热", "送风", "除湿"}
	profiles := []profile{
		{name: "app_hvac_mode_id", kind: integerColumn, stream: hvacStream,
			generate: func(r, _ *rand.Rand) func(int) uint64 { return hvacModes(r, false) }},
		{name: "app_hvac_mode_label", kind: stringColumn, stream: hvacStream,
			generate: func(r, _ *rand.Rand) func(int) uint64 { return hvacModes(r, false) }},
		{name: "app_hvac_mode_bounce", kind: integerColumn, stream: hvacStream,
			generate: func(r, _ *rand.Rand) func(int) uint64 { return hvacModes(r, true) }},
		{name: "app_temperature_clean", kind: floatColumn, stream: temperatureStream,
			generate: func(_, _ *rand.Rand) func(int) uint64 { return temperature(nil, false) }},
		{name: "app_temperature_noisy", kind: floatColumn, stream: temperatureStream,
			generate: func(_, noise *rand.Rand) func(int) uint64 { return temperature(noise, false) }},
		{name: "app_temperature_faults", kind: floatColumn, stream: temperatureStream,
			generate: func(_, noise *rand.Rand) func(int) uint64 { return temperature(noise, true) },
			missing:  func(i int) bool { return i%2801 >= 1970 && i%2801 < 1994 }},
		{name: "app_stock_price_ticks", kind: integerColumn, stream: stockStream,
			generate: func(r, _ *rand.Rand) func(int) uint64 { return stockPrice(r, nil, false) }},
		{name: "app_stock_price_float", kind: floatColumn, stream: stockStream,
			generate: func(r, _ *rand.Rand) func(int) uint64 { return stockPrice(r, nil, true) }},
		{name: "app_stock_quote_bounce", kind: floatColumn, stream: stockStream,
			generate: func(r, noise *rand.Rand) func(int) uint64 { return stockPrice(r, noise, true) }},
		{name: "app_sine_periodic", kind: floatColumn, stream: sineStream,
			generate: func(_, _ *rand.Rand) func(int) uint64 { return sineWave(nil, true) }},
		{name: "app_sine_clean", kind: floatColumn, stream: sineStream,
			generate: func(_, _ *rand.Rand) func(int) uint64 { return sineWave(nil, false) }},
		{name: "app_sine_noisy", kind: floatColumn, stream: sineStream,
			generate: func(_, noise *rand.Rand) func(int) uint64 { return sineWave(noise, false) }},
		{name: "app_trend_clean", kind: floatColumn, stream: trendStream,
			generate: func(_, _ *rand.Rand) func(int) uint64 { return trend(nil) }},
		{name: "app_trend_noisy", kind: floatColumn, stream: trendStream,
			generate: func(_, noise *rand.Rand) func(int) uint64 { return trend(noise) }},
		{name: "app_grid_frequency_clean", kind: floatColumn, stream: gridFrequencyStream,
			generate: func(_, _ *rand.Rand) func(int) uint64 { return gridFrequency(nil) }},
		{name: "app_grid_frequency_noisy", kind: floatColumn, stream: gridFrequencyStream,
			generate: func(_, noise *rand.Rand) func(int) uint64 { return gridFrequency(noise) }},
		{name: "app_grid_voltage_rms", kind: floatColumn, stream: gridTelemetryStream,
			generate: func(r, _ *rand.Rand) func(int) uint64 { return gridTelemetry(r, gridVoltage) }},
		{name: "app_grid_current_rms", kind: floatColumn, stream: gridTelemetryStream,
			generate: func(r, _ *rand.Rand) func(int) uint64 { return gridTelemetry(r, gridCurrent) }},
		{name: "app_grid_active_power", kind: floatColumn, stream: gridTelemetryStream,
			generate: func(r, _ *rand.Rand) func(int) uint64 { return gridTelemetry(r, gridPower) }},
		{name: "app_grid_energy_counter", kind: integerColumn, stream: gridTelemetryStream,
			generate: func(r, _ *rand.Rand) func(int) uint64 { return gridTelemetry(r, gridEnergy) }},
		{name: "app_grid_voltage_waveform", kind: floatColumn, stream: gridWaveformStream,
			generate: func(_, noise *rand.Rand) func(int) uint64 { return gridWaveform(noise, false) }},
		{name: "app_grid_current_waveform", kind: floatColumn, stream: gridWaveformStream,
			generate: func(_, noise *rand.Rand) func(int) uint64 { return gridWaveform(noise, true) }},
		{name: "app_alarm_bursts", kind: boolColumn, stream: eventsStream,
			generate: func(_, _ *rand.Rand) func(int) uint64 {
				return func(i int) uint64 {
					if phase := i % 3109; phase >= 721 && phase < 739+(i/3109)%83 {
						return 1
					}
					return 0
				}
			}},
		{name: "app_event_counts", kind: integerColumn, stream: eventsStream,
			generate: func(r, _ *rand.Rand) func(int) uint64 {
				return func(i int) uint64 {
					if phase := i % 2003; phase >= 1300 && phase < 1390 {
						return uint64(10 + r.IntN(201))
					}
					if r.IntN(40) == 0 {
						return uint64(1 + r.IntN(4))
					}
					return 0
				}
			}},
	}
	var out []workload
	for _, s := range profiles {
		if !selected(s.name) {
			continue
		}
		signal := rand.New(rand.NewPCG(seed, s.stream))
		noise := rand.New(rand.NewPCG(seed, s.stream+32))
		next := s.generate(signal, noise)
		w := workload{name: s.name}
		for block := 0; block < blocks; block++ {
			c := (column{kind: s.kind}).resize(rows)
			if s.missing != nil {
				c.valid = make([]byte, (rows+7)/8)
			}
			for i := 0; i < rows; i++ {
				row := block*rows + i
				v := next(row)
				if s.kind == stringColumn {
					c.text[i] = labels[v]
				} else {
					c.words[i] = v
				}
				if s.missing != nil && !s.missing(row) {
					c.valid[i/8] |= 1 << (i % 8)
				}
			}
			w.blocks = append(w.blocks, prepare(c))
		}
		out = append(out, w)
	}
	return out
}

func hvacModes(r *rand.Rand, bounce bool) func(int) uint64 {
	const modeCount = 5
	mode := uint64(0)
	changeAt := 40 + r.IntN(260)
	return func(i int) uint64 {
		if i == changeAt {
			mode = (mode + 1 + uint64(r.IntN(modeCount-1))) % modeCount
			changeAt += 40 + r.IntN(260)
		}
		// A brief burst of alternate mode reports over the same underlying schedule.
		if phase := i % 1301; bounce && phase >= 761 && phase < 795 && phase%2 == 1 {
			return (mode + 2) % modeCount
		}
		return mode
	}
}

func temperature(noise *rand.Rand, faults bool) func(int) uint64 {
	const samplesPerDay = 24 * 60 * 6 // 10-second samples
	inside := 21.3
	return func(i int) uint64 {
		phase := float64(i%samplesPerDay) / samplesPerDay
		outside := 23 + 7*math.Sin(2*math.Pi*(phase-0.34))
		setpoint := 21.3
		if phase >= 0.25 && phase < 0.79 {
			setpoint = 23.2
		}
		// First-order room response to the thermostat and outdoor air.
		target := 0.9*setpoint + 0.1*outside
		inside += (target - inside) / 220
		reading := inside
		if noise != nil {
			reading += 0.035 * noise.NormFloat64()
		}
		if faults && i%1301 == 677 {
			reading += 1.3
		}
		return decimalReading(reading, 10)
	}
}

func stockPrice(r, noise *rand.Rand, floating bool) func(int) uint64 {
	const samplesPerDay = 6*60*12 + 30*12 // 5-second samples in a 6.5-hour session
	price := int64(10000)
	return func(i int) uint64 {
		day, row := i/samplesPerDay, i%samplesPerDay
		if row == 0 && day > 0 {
			price += int64(math.Round(55 * r.NormFloat64())) // opening gap in ticks
		}
		volatility := 0.55
		if row < 480 || row >= samplesPerDay-360 {
			volatility = 1.2
		}
		if day%4 >= 2 {
			volatility *= 2.5
		}
		price = max(1, price+int64(math.Round(0.04+volatility*r.NormFloat64())))
		if row == 2135 {
			price = max(1, price+int64(r.IntN(61)-30))
		}
		quote := price
		if noise != nil {
			quote = max(1, quote+int64(noise.IntN(5)-2))
		}
		if floating {
			return math.Float64bits(float64(quote) / 100)
		}
		return uint64(quote)
	}
}

func sineWave(noise *rand.Rand, periodic bool) func(int) uint64 {
	return func(i int) uint64 {
		phase := float64(i) / 173.3
		if periodic {
			phase = float64(i%173) / 173
		}
		v := 16 + 1.75*math.Sin(2*math.Pi*phase)
		if noise != nil {
			v += 0.02 * noise.NormFloat64()
		}
		return math.Float64bits(v)
	}
}

func trend(noise *rand.Rand) func(int) uint64 {
	return func(i int) uint64 {
		// Repeat a rising ramp, plateau, faster ramp, and decline. The net drift
		// carries across cycles and blocks. Values have a 0.001-unit resolution.
		cycle, row := i/4096, i%4096
		ticks := int64(12000) + int64(cycle)*10008
		ticks += int64(min(row, 1500))*3 + int64(min(max(row-1950, 0), 1400))*5
		ticks -= int64(max(row-3350, 0)) * 2
		if noise != nil {
			ticks += int64(math.Round(12 * noise.NormFloat64()))
			if i%1297 == 937 {
				ticks += 250
			}
		}
		return math.Float64bits(float64(ticks) / 1000)
	}
}
