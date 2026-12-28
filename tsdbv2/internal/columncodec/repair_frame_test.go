package columncodec

import (
	"bytes"
	"errors"
	"math"
	"math/rand/v2"
	"slices"
	"testing"
)

func TestRepairFrameTicksBound(t *testing.T) {
	var enc Encoder
	random := rand.New(rand.NewPCG(42, 3))
	for _, n := range []int{1, 63, 64, 127, 128, 129, 255, 256, 257, 1025, maxTileRows + 1} {
		words := make([]uint64, n)
		for family := range 7 {
			for i := range words {
				x := float64(i%117-54) / 100
				switch family {
				case 0:
					words[i] = math.Float64bits(x) + uint64(i%3)
				case 1:
					words[i] = random.Uint64()
				case 2:
					words[i] = math.Float64bits(float64(float32(x)))
				case 3:
					words[i] = math.Float64bits(x)
				case 4:
					words[i] = []uint64{0, 1, 1 << 63, 0x7ff0000000000001, 0xfff8000000001234, 0x7ff0000000000000, 0xfff0000000000000, 0x7fefffffffffffff}[i%8]
				case 5:
					words[i] = math.Float64bits(x) + 1
					if i == 31 {
						words[i] = 0x7ff8000000000001
					}
				case 6:
					words[i] = math.Float64bits(5.125) + uint64(i%2)
				}
			}
			col := Column{Kind: Float64, Words: words}
			old, err := Encode(col, Options{Strategy: FrameTicks})
			if err != nil {
				t.Fatal(err)
			}
			buf := make([]byte, 2, 2+len(old))
			buf[0] = 111
			data, err := enc.Append(buf, col, Options{Strategy: RepairFrameTicks})
			if err != nil || data[0] != 111 || len(data) > len(old)+2 {
				t.Fatalf("family %d n %d: %v length %d vs %d", family, n, err, len(data)-2, len(old))
			}
			data = data[2:]
			if family == 0 && n == 128 && len(data) >= len(old) {
				t.Fatal("no benefit on near-grid tile")
			}
			dst := slices.Repeat([]uint64{^uint64(0)}, n)
			decoded, err := DecodeRows(data, n)
			if err != nil || !slices.Equal(decoded.Words, words) || DecodeDenseWords(data, Float64, dst) != nil || !slices.Equal(dst, words) {
				t.Fatalf("family %d n %d: %v", family, n, err)
			}
			if !errors.Is(DecodeDenseWords(data[:len(data)-1], Float64, dst), ErrFormat) {
				t.Fatal("accepted truncation")
			}
			if n == 128 && family == 0 {
				for _, nullable := range []bool{false, true} {
					if nullable {
						col.Valid = bytes.Repeat([]byte{255}, 16)
					}
					opts := Options{Strategy: FrameTicks, Decimal: !nullable, Places: 2}
					want, err := Encode(col, opts)
					if err != nil {
						t.Fatal(err)
					}
					opts.Strategy = RepairFrameTicks
					got, err := Encode(col, opts)
					if err != nil || !bytes.Equal(got, want) {
						t.Fatal("changed hinted or nullable encoding")
					}
				}
			}
		}
	}
}
