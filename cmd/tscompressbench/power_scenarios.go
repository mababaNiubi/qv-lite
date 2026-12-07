package main

import (
	"math"
	"math/rand/v2"
)

func gridFrequency(noise *rand.Rand) func(int) uint64 {
	return func(i int) uint64 {
		// One-second observations on a nominal 50 Hz grid. Ordinary frequency
		// variation is much smaller than the transient after a load disturbance.
		v := 50 + 0.016*math.Sin(float64(i)*0.006) + 0.008*math.Sin(float64(i)*0.031)
		if elapsed := i%6203 - 1417; elapsed >= 0 {
			v -= 0.18 * math.Exp(-float64(elapsed)/120)
		}
		if noise != nil {
			v += 0.002 * noise.NormFloat64()
		}
		return decimalReading(v, 1000)
	}
}

type gridMetric uint8

const (
	gridVoltage gridMetric = iota
	gridCurrent
	gridPower
	gridEnergy
)

func gridTelemetry(r *rand.Rand, metric gridMetric) func(int) uint64 {
	const secondsPerDay = 24 * 60 * 60
	loads := [...]float64{1350, 400, 3800, 1050, 2500}
	voltageOffsets := [...]float64{0, 2.3, -2.3, 0}
	var importedWattSeconds int64
	return func(i int) uint64 {
		// Start in the morning so ordinary blocks can see both import and export.
		timeOfDay := float64((i+10*3600)%secondsPerDay) / secondsPerDay
		solar := 2850 * max(0, math.Sin(2*math.Pi*(timeOfDay-0.25)))
		if phase := i % 1601; phase >= 780 && phase < 870 {
			solar *= 0.54 // a passing cloud reduces exported power
		}
		load := loads[i/1001%len(loads)] + 15*r.NormFloat64()
		if switching := i % 1001; switching < 15 {
			load += 420 * math.Exp(-float64(switching)/3) // short inrush after a load change
		}
		voltage := 230 + voltageOffsets[i/2759%len(voltageOffsets)] - 0.0008*load + 0.11*r.NormFloat64()
		switch phase := i % 7200; {
		case phase >= 2871 && phase < 2878:
			voltage *= 0.82
		case phase >= 5159 && phase < 5164:
			voltage *= 1.08
		}
		active := int64(math.Round(load - solar))
		switch metric {
		case gridVoltage:
			return decimalReading(voltage, 10)
		case gridCurrent:
			current := math.Hypot(float64(active), 0.32*load) / voltage
			return decimalReading(current, 100)
		case gridPower:
			return math.Float64bits(float64(active))
		default:
			// Import-only energy meter in whole Wh, integrating at one second per row.
			importedWattSeconds += max(0, active)
			return uint64(importedWattSeconds / 3600)
		}
	}
}

func gridWaveform(noise *rand.Rand, current bool) func(int) uint64 {
	const samplesPerCycle = 64 // 3,200 samples per second at 50 Hz
	return func(i int) uint64 {
		phase := 2 * math.Pi * float64(i%samplesPerCycle) / samplesPerCycle
		if current {
			// Variable load amplitude, phase lag, and harmonic distortion.
			amplitude := float64(3 + (i/800)%7)
			v := amplitude*(math.Sin(phase-0.36)+0.21*math.Sin(3*phase+0.4)+0.09*math.Sin(5*phase)) + 0.025*noise.NormFloat64()
			return decimalReading(v, 1000)
		}
		amplitude := (230 + 0.4*math.Sin(float64(i)*0.001)) * math.Sqrt2
		v := amplitude*(math.Sin(phase)+0.025*math.Sin(3*phase)+0.012*math.Sin(5*phase-0.2)) + 0.18*noise.NormFloat64()
		return decimalReading(v, 10)
	}
}

// Model a fixed-resolution instrument that produces integer ticks before
// conversion to engineering units. A zero tick is represented as +0.
func decimalReading(value, scale float64) uint64 {
	return math.Float64bits(float64(int64(math.Round(value*scale))) / scale)
}
