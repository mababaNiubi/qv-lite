package columncodec

import (
	"math"
	"math/bits"
	"sort"
	"sync"
)

// InferMeanSamples asks TickRepairs to infer a reference for averaged
// measurements. Zero preserves the ordinary decimal reference.
const InferMeanSamples = -1

const maxTickDivisor = 32 // Limit on inference work, not on a supplied count.
const maxMeanMultiplier uint64 = 1 << 53

type tickFraction struct {
	phase   float64
	divisor byte
}

// Only an unknown mean count needs this read-only table. Symmetry around
// the nearest integer leaves 163 distinct reduced fractions in [0, 1/2].
var tickFractionTable = sync.OnceValue(func() []tickFraction {
	var table []tickFraction
	for d := 1; d <= maxTickDivisor; d++ {
		for n := 0; 2*n <= d; n++ {
			if meanGCD(uint64(n), uint64(d)) == 1 {
				table = append(table, tickFraction{float64(n) / float64(d), byte(d)})
			}
		}
	}
	sort.Slice(table, func(i, j int) bool { return table[i].phase < table[j].phase })
	return table
})

func closestTickDivisor(phase float64) byte {
	table := tickFractionTable()
	i := sort.Search(len(table), func(i int) bool { return table[i].phase >= phase })
	if i == len(table) || i > 0 && phase-table[i-1].phase <= table[i].phase-phase {
		i--
	}
	return table[i].divisor
}

func meanGCD(a, b uint64) uint64 {
	for b != 0 {
		a, b = b, a%b
	}
	return a
}

// Stagger the offset inside each stratum. A fixed 32-row stride in a
// 512-row tile sees only one phase of a 2- or 4-row acquisition pattern.
// The upper half also stays disjoint from the cost sample (tile >=128).
func meanProbeRow(n, i int) int {
	start := i * n / 16
	width := (i+1)*n/16 - start
	half := width / 2
	return start + half + (7*i)%(width-half)
}

// 例如观察到 1/3 和 1/5，两者都能由 15 点平均产生。分数约分后的
// 分母是参与数的因子。累加支持各个倍数的票数，同票取最小的数。
func inferMeanCount(words []uint64, decimal float64) int {
	var support [maxTickDivisor + 1]byte
	for i := range 16 {
		word := words[meanProbeRow(len(words), i)]
		_, ref, ok := tickReference(word, decimal)
		if !ok {
			return 0
		}
		if zigzag(word-ref) < 128 {
			continue
		}
		product := math.Float64frombits(word) * decimal
		d := int(closestTickDivisor(math.Abs(product - math.Round(product))))
		if d == 1 {
			continue
		}
		_, ref, ok = tickReference(word, decimal*float64(d))
		if !ok || zigzag(word-ref) >= 128 {
			continue
		}
		for m := d; m <= maxTickDivisor; m += d {
			support[m]++
		}
	}
	best := 0
	for d := 2; d < len(support); d++ {
		if support[d] > support[best] {
			best = d
		}
	}
	if support[best] < 2 {
		return 0
	}
	return best
}

func supportsMeanCount(words []uint64, decimal, fine float64) bool {
	hits := 0
	for i := range 16 {
		word := words[meanProbeRow(len(words), i)]
		_, a, ok := tickReference(word, decimal)
		if !ok {
			return false
		}
		if zigzag(word-a) < 128 {
			continue
		}
		_, b, ok := tickReference(word, fine)
		if ok && zigzag(word-b) < 128 {
			hits++
			if hits == 2 {
				return true
			}
		}
	}
	return false
}

// A point off the ordinary lattice spoils one GCD. Four interleaved sets
// keep a rare exception from suppressing every proposal of a common step.
func commonMeanFactor(words []uint64, fine uint64) uint64 {
	var common [4]uint64
	for i := range common {
		g := fine
		for j := range 4 {
			word := words[meanProbeRow(len(words), 4*j+i)]
			q, _, ok := tickReference(word, float64(fine))
			if !ok {
				return 1
			}
			if int64(q) < 0 {
				q = -q
			}
			g = meanGCD(g, q)
		}
		common[i] = g
	}
	best, most := uint64(1), 1
	for _, g := range common {
		if g < 2 {
			continue
		}
		votes := 0
		for _, other := range common {
			if other%g == 0 {
				votes++
			}
		}
		if votes > most || votes == most && votes >= 2 && g > best {
			best, most = g, votes
		}
	}
	return best
}

// Estimate integer-delta widths and direct repair bytes. Four consecutive
// values at eight separated locations give 24 adjacent deltas and 32
// repairs. The later dictionary and Zstd matches are measured offline.
func meanScaleCost(words []uint64, scale uint64) (int, bool) {
	const sample = 32
	nonzero, repairBytes, deltaBits := 0, 0, 0
	for i := range 8 {
		start := i * len(words) / 8
		var previous uint64
		for j, word := range words[start : start+4] {
			q, ref, ok := tickReference(word, float64(scale))
			if !ok {
				return 0, false
			}
			if j != 0 {
				deltaBits += bits.Len64(zigzag(q - previous))
			}
			previous = q
			if code := zigzag(word - ref); code != 0 {
				nonzero++
				repairBytes += varintSize(code)
			}
		}
	}
	n := len(words)
	cost := deltaBits * n / (sample - 8)
	if nonzero != 0 {
		cost += 8*repairBytes*n/sample + min(n, 8*nonzero*n/sample+8)
	}
	return cost, true
}

func meanMultiplier(words []uint64, places uint8, count int) uint64 {
	if len(words) < 128 || count == 0 || count == 1 || places > 15 {
		return 0
	}
	decimal := uint64(math.Pow10(int(places)))
	inferred := count == InferMeanSamples
	if inferred {
		count = inferMeanCount(words, float64(decimal))
	}
	if count < 2 || uint64(count) > maxMeanMultiplier/decimal {
		return 0
	}
	fine := decimal * uint64(count)
	if !inferred && !supportsMeanCount(words, float64(decimal), float64(fine)) {
		return 0
	}
	bestCost, ok := meanScaleCost(words, decimal)
	if !ok {
		return 0
	}
	var best uint64
	coarse := fine / commonMeanFactor(words, fine)
	for i, m := range [...]uint64{fine, coarse} {
		if m == decimal || i == 1 && m == fine {
			continue
		}
		cost, ok := meanScaleCost(words, m)
		cost += 8 * varintSize(m) // additional bytes in the group header
		if ok && cost < bestCost {
			best, bestCost = m, cost
		}
	}
	return best
}
