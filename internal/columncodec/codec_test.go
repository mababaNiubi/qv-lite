package columncodec

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"math/rand/v2"
	"reflect"
	"slices"
	"testing"
)

func TestDecodeDenseWordsRejectsInvalidColumn(t *testing.T) {
	dense, err := Encode(Column{Kind: Int64, Words: []uint64{1, 2}}, Options{})
	if err != nil {
		t.Fatal(err)
	}
	nullable, err := Encode(Column{Kind: Int64, Words: []uint64{1, 2}, Valid: []byte{1}}, Options{})
	if err != nil {
		t.Fatal(err)
	}
	words := [2]uint64{99, 99}
	for _, test := range []struct {
		name string
		data []byte
		kind Kind
		rows int
	}{
		{"wrong kind", dense, Float64, 2},
		{"wrong row count", dense, Int64, 1},
		{"nullable", nullable, Int64, 2},
		{"truncated tile", dense[:len(dense)-1], Int64, 2},
		{"trailing byte", append(bytes.Clone(dense), 0), Int64, 2},
	} {
		t.Run(test.name, func(t *testing.T) {
			if err := DecodeDenseWords(test.data, test.kind, words[:test.rows]); !errors.Is(err, ErrFormat) {
				t.Fatalf("decode: %v", err)
			}
			if err := DecodeDenseWords(dense, Int64, words[:]); err != nil || words != [2]uint64{1, 2} {
				t.Fatalf("reuse after failure: %v, %v", words, err)
			}
		})
	}
}

func TestBoolStatesMatchExistingLayout(t *testing.T) {
	rng := rand.New(rand.NewPCG(71, 39))
	for _, rows := range []int{2, 7, 177, 178, 185, 193, 513, 4096} {
		for pattern := range 4 {
			values := make([]uint64, rows)
			for i := range values {
				switch pattern {
				case 0:
					values[i] = uint64((i + 1) % 2)
				case 1:
					values[i] = uint64(i / (rows - 1))
				case 2:
					values[i] = uint64(i/17) % 2
				case 3:
					values[i] = uint64(rng.IntN(2))
				}
			}
			values[len(values)-1] = values[0] ^ 1
			want := boolStatesWithTable(nil, values)
			if data := appendBoolStates(nil, values); !bytes.Equal(data, want) {
				t.Fatalf("rows=%d pattern=%d: boolean tile changed bytes", rows, pattern)
			}
			assertRoundTrip(t, Column{Kind: Bool, Words: values}, Options{TileRows: rows})
		}
	}
}

// Reproduce the prior generic dictionary planning and the emitted payload
// for nonconstant booleans.
func boolStatesWithTable(dst []byte, values []uint64) []byte {
	ids, dict, runs, _ := stateTable(values)
	if 1+(len(values)+7)/8 <= 2+8*len(dict)+min(len(ids), runBytes(ids, runs)) {
		dst = append(dst, byte(boolBits))
		start := len(dst)
		dst = append(dst, make([]byte, (len(values)+7)/8)...)
		for i, value := range values {
			dst[start+i/8] |= byte(value) << (i % 8)
		}
		return dst
	}
	dst = append(dst, byte(stateRuns), byte(len(dict)))
	for _, word := range dict {
		dst = binary.LittleEndian.AppendUint64(dst, word)
	}
	return appendIDs(dst, ids, runs, true)
}

func BenchmarkBoolStates(b *testing.B) {
	const rows = 4096
	rng := rand.New(rand.NewPCG(809, 41))
	for _, name := range []string{"runs", "alternating", "shuffled"} {
		values := make([]uint64, rows)
		for i := range values {
			if name == "alternating" {
				values[i] = uint64(i & 1)
			} else {
				values[i] = uint64(i / (rows / 2))
			}
		}
		if name == "shuffled" {
			rng.Shuffle(rows, func(i, j int) { values[i], values[j] = values[j], values[i] })
		}
		for _, route := range []struct {
			name   string
			encode func([]byte, []uint64) []byte
		}{{"generic-table", boolStatesWithTable}, {"bitmap-or-runs", appendBoolStates}} {
			b.Run(name+"/"+route.name, func(b *testing.B) {
				dst := make([]byte, 0, rows)
				b.ReportAllocs()
				for b.Loop() {
					dst = route.encode(dst[:0], values)
				}
			})
		}
	}
}

func TestRoundTripStreams(t *testing.T) {
	grid := make([]uint64, 1109)
	for i := range grid {
		grid[i] = math.Float64bits(float64(50000+i%55) / 1000)
	}
	mixed := append([]uint64(nil), grid...)
	for i := 23; i < len(mixed); i += 29 {
		mixed[i] = math.Float64bits(math.Nextafter(math.Float64frombits(mixed[i]), math.Inf(1)))
	}
	wave := make([]uint64, 513)
	for i := range wave {
		wave[i] = math.Float64bits(math.Sin(float64(i%37) * 2 * math.Pi / 37))
	}
	spikes := make([]uint64, 1001)
	for i := range spikes {
		spikes[i] = math.Float64bits(1) + uint64(i*4+i%11)
		if i%241 == 37 {
			spikes[i] = math.Float64bits(19)
		}
	}
	bools := make([]uint64, 521)
	for i := range bools {
		bools[i] = uint64(i & 1)
	}
	text := make([]string, 1000)
	for i := range text {
		text[i] = [...]string{"自动", "制冷", "", "除湿"}[i/53%4]
	}
	for _, test := range []struct {
		name    string
		input   Column
		options Options
		tag     mode
	}{
		{"ticks", Column{Kind: Float64, Words: grid}, Options{Decimal: true, Places: 3}, ticks},
		{"ticks-with-XOR-repairs", Column{Kind: Float64, Words: mixed}, Options{Strategy: IntegerTicks, Decimal: true, Places: 3}, ticks},
		{"xdmi-low-tail", Column{Kind: Float64, Words: mixed}, Options{Strategy: SplitTail, Decimal: true, Places: 3}, floatTail},
		{"periodic-integer", Column{Kind: Float64, Words: grid}, Options{Strategy: Periodic, Period: 55, Decimal: true, Places: 3}, ticks},
		{"periodic-XOR", Column{Kind: Float64, Words: wave}, Options{Strategy: Periodic, Period: 37}, periodXOR},
		{"isolated-spikes", Column{Kind: Float64, Words: spikes}, Options{Strategy: SparseSpikes}, impulse},
		{"raw-planes", Column{Kind: Float64, Words: wave}, Options{Strategy: BytePlanes}, wordPlanes},
		{"bool-bits", Column{Kind: Bool, Words: bools}, Options{}, boolBits},
		{"string-runs", Column{Kind: String, Text: text}, Options{}, textRuns},
	} {
		t.Run(test.name, func(t *testing.T) {
			payload := assertRoundTrip(t, test.input, test.options)
			if actual := firstMode(payload); actual != test.tag {
				t.Fatalf("first tile mode = %d, want %d", actual, test.tag)
			}
			if _, err := Decode(payload[:len(payload)-1]); !errors.Is(err, ErrFormat) {
				t.Fatalf("truncated last tile: %v", err)
			}
			if _, err := Decode(append(bytes.Clone(payload), 0)); !errors.Is(err, ErrFormat) {
				t.Fatalf("unexpected trailing byte: %v", err)
			}
		})
	}
}

func TestRoundTripMixedBoundaries(t *testing.T) {
	rng := rand.New(rand.NewPCG(99, 19))
	special := []uint64{
		0, 1 << 63, 1, 1<<63 | 1, math.Float64bits(math.MaxFloat64),
		math.Float64bits(math.Inf(1)), math.Float64bits(math.Inf(-1)), 0x7ff8000000005311,
		1 << 63, 1<<63 - 1, ^uint64(0),
	}
	enc := new(Encoder)
	for _, rows := range []int{0, 1, 2, 7, 8, 127, 512, 4097, MaxRows} {
		valid := make([]byte, (rows+7)/8)
		words := make([]uint64, rows)
		for i := range words {
			if i%11 < 8 {
				valid[i/8] |= 1 << (i % 8)
				if i%2 == 0 {
					words[i] = special[i%len(special)]
				} else {
					words[i] = rng.Uint64()
				}
			}
		}
		for _, kind := range []Kind{Float64, Int64} {
			for _, opt := range []Options{{}, {Decimal: true, Places: 19}, {Strategy: Periodic, Period: 37}, {Strategy: SparseSpikes}, {Strategy: BytePlanes}} {
				c := Column{Kind: kind, Words: words, Valid: valid}
				prefix := []byte("previous block")
				out, err := enc.Append(prefix, c, opt)
				if err != nil || !bytes.HasPrefix(out, prefix) {
					t.Fatalf("append %d rows: %v", rows, err)
				}
				got, err := Decode(out[len(prefix):])
				if err != nil || !reflect.DeepEqual(got, c) {
					t.Fatalf("kind=%d rows=%d strategy=%d: %v", kind, rows, opt.Strategy, err)
				}
			}
		}
	}
	column := Column{Kind: String, Text: []string{"", "ignored", "制冷", ""}, Valid: []byte{0x0d}}
	assertRoundTrip(t, column, Options{})
	assertRoundTrip(t, Column{Kind: Bool, Words: make([]uint64, 17), Valid: []byte{0, 0, 0}}, Options{})
}

func TestRejectInvalidFormat(t *testing.T) {
	prefix := []byte{9, 7}
	for _, c := range []Column{
		{Kind: 0}, {Kind: Float64, Words: []uint64{0}, Valid: []byte{2}},
		{Kind: Bool, Words: []uint64{3}}, {Kind: String, Words: []uint64{0}},
	} {
		data, err := new(Encoder).Append(prefix, c, Options{})
		if !errors.Is(err, ErrColumn) || !bytes.Equal(data, prefix) {
			t.Fatalf("accepted invalid column %#v", c)
		}
	}
	c := Column{Kind: Float64, Words: []uint64{1}}
	for _, invalid := range []Options{{Strategy: Periodic}, {TileRows: -1}, {Places: 20}} {
		if _, err := Encode(c, invalid); !errors.Is(err, ErrColumn) {
			t.Fatalf("accepted invalid options %#v", invalid)
		}
	}
	data, err := Encode(c, Options{})
	if err != nil {
		t.Fatal(err)
	}
	data[3]++
	if _, err := Decode(data); !errors.Is(err, ErrFormat) {
		t.Fatal("accepted unknown version")
	}
}

func TestSparseResidualKeepsByteAlignment(t *testing.T) {
	residuals := make([]uint64, 4096)
	for i := 7; i < len(residuals); i += 11 {
		residuals[i] = 22
	}
	enc := new(Encoder)
	packed := enc.appendResiduals(nil, residuals, allowPlanes)
	aligned := enc.appendResiduals(nil, residuals, allowPlanes|preserveLowByte)
	if packed[0] != 0 || aligned[0] != 1 {
		t.Fatalf("packed tag %d, byte-aligned tag %d", packed[0], aligned[0])
	}
	dst := make([]uint64, len(residuals))
	r := reader{data: aligned}
	readResiduals(&r, dst)
	if r.bad || len(r.data) != 0 || !reflect.DeepEqual(residuals, dst) {
		t.Fatal("byte-aligned residuals did not round-trip")
	}
}

func TestFixedWidthWireOrder(t *testing.T) {
	words := []uint64{0x0807060504030201, 0x1817161514131211}
	for width := 0; width <= 8; width++ {
		for _, planes := range []bool{false, true} {
			want := make([]byte, 1+width*len(words))
			want[0] = 0xfa
			for row := range words {
				for offset := range width {
					i := row*width + offset
					if planes {
						i = offset*len(words) + row
					}
					want[1+i] = byte(1 + 16*row + offset)
				}
			}
			// Start with a prefix and dirty spare capacity, like a reused packet.
			backing := bytes.Repeat([]byte{0xfa}, len(want)+3)
			got := appendWordsWidth(backing[:1], words, width, planes)
			if !bytes.Equal(got, want) || backing[len(want)] != 0xfa {
				t.Fatalf("width %d planes %t: wrote %x, want %x", width, planes, got, want)
			}
			out := []uint64{math.MaxUint64, math.MaxUint64}
			r := reader{data: want[1:]}
			readWordsWidth(&r, out, width, planes)
			mask := uint64(1)<<(8*width) - 1
			if r.bad || len(r.data) != 0 || out[0] != words[0]&mask || out[1] != words[1]&mask {
				t.Fatalf("width %d planes %t: read %x", width, planes, out)
			}
		}
	}
}

func TestSlowSeriesStreams(t *testing.T) {
	for _, advances := range [][]int64{{1, 1, 1}, {-1, -1, -1}, {1, -1, 1}, {1, 4, -2}} {
		words := make([]uint64, 1025)
		value := int64(215)
		for i := range words {
			if i > 0 && i%93 == 0 {
				value += advances[(i/93-1)%len(advances)]
			}
			words[i] = math.Float64bits(float64(value) / 10)
		}
		c := Column{Kind: Float64, Words: words}
		o := Options{Decimal: true, Places: 1}
		payload := assertRoundTrip(t, c, o)
		if firstMode(payload) != tickChanges {
			t.Fatalf("temperature increments %v used mode %d", advances, firstMode(payload))
		}
		if got := tileRowsInTest(payload); got != 4096 {
			t.Fatalf("temperature chose %d rows per tile", got)
		}
		for _, strategy := range []Strategy{XORRowFallback, XORWidthFallback} {
			if got := assertRoundTrip(t, c, Options{Strategy: strategy, Decimal: true, Places: 1}); !bytes.Equal(got, payload) {
				t.Fatalf("strategy %d changed the existing compact temperature stream", strategy)
			}
		}
		if _, err := Decode(payload[:len(payload)-1]); !errors.Is(err, ErrFormat) {
			t.Fatalf("temperature increments %v accepted truncated data", advances)
		}
		words[93] = math.Float64bits(math.Copysign(0, -1))
		assertRoundTrip(t, c, o)
	}
	for _, increments := range [][]uint64{{0, 1}, {0, 1, 2, 3}} {
		words := make([]uint64, 513)
		words[0] = uint64(math.MaxInt64 - 1)
		for i := 1; i < len(words); i++ {
			words[i] = words[i-1] + increments[i%len(increments)]
		}
		c := Column{Kind: Int64, Words: words}
		o := Options{TileRows: 4096}
		payload := assertRoundTrip(t, c, o)
		if firstMode(payload) != smallSteps {
			t.Fatalf("counter increments %v used mode %d", increments, firstMode(payload))
		}
		if _, err := Decode(payload[:len(payload)-1]); !errors.Is(err, ErrFormat) {
			t.Fatalf("counter increments %v accepted truncated data", increments)
		}
		for i := 231; i < len(words); i++ {
			words[i] -= 100_000 // reset in the middle of the tile
		}
		payload = assertRoundTrip(t, c, Options{})
		if firstMode(payload) == smallSteps {
			t.Fatal("counter reset accepted in the small-increment mode")
		}
		if got := tileRowsInTest(payload); got != 512 {
			t.Fatalf("counter reset left an enlarged %d-row tile", got)
		}
	}
	c := Column{Kind: Int64, Words: make([]uint64, 127)}
	if payload := assertRoundTrip(t, c, Options{}); firstMode(payload) != smallSteps {
		t.Fatal("small constant integer did not use the short header")
	}
}

func TestCounterExceptions(t *testing.T) {
	for _, largestSmall := range []uint64{1, 3} {
		words := make([]uint64, 259)
		words[0] = uint64(math.MaxInt64 - 5)
		for i := 1; i < len(words); i++ {
			step := uint64(i) % (largestSmall + 1)
			if i == 3 || i == len(words)-1 {
				step = 23
			}
			if i == 100 {
				step = ^uint64(80_000)
			}
			words[i] = words[i-1] + step
		}
		column := Column{Kind: Int64, Words: words}
		b := assertRoundTrip(t, column, Options{Strategy: CounterExceptions})
		if firstMode(b) != smallStepExceptions {
			t.Fatalf("small step size %d did not exercise the exception mode", largestSmall)
		}
		r := reader{data: b[len(magic)+2:]}
		r.uvarint()
		r.uvarint()
		r.byte()
		planes := r.byte()
		if want := byte((largestSmall + 1) / 2); planes != want {
			t.Fatalf("ordinary increments up to %d use %d bits, want %d", largestSmall, planes, want)
		}
		r.uvarint()
		r.take(int(planes) * ((len(words) - 1 + 7) / 8))
		r.uvarint()
		firstGap := len(b) - len(r.data)
		corrupted := bytes.Clone(b)
		corrupted[firstGap] = 0
		if _, err := Decode(corrupted); !errors.Is(err, ErrFormat) {
			t.Fatal("accepted a zero gap for the first exception")
		}
		if _, err := Decode(b[:len(b)-1]); !errors.Is(err, ErrFormat) {
			t.Fatal("accepted a truncated exception")
		}
	}
	words := make([]uint64, 259)
	for i := 1; i < len(words); i++ {
		words[i] = words[i-1] + uint64(10+i%5)
	}
	c := Column{Kind: Int64, Words: words}
	if got := assertRoundTrip(t, c, Options{Strategy: CounterExceptions}); !bytes.Equal(got, assertRoundTrip(t, c, Options{})) {
		t.Fatal("many wide increments should use the existing encoding")
	}
}

func tileRowsInTest(data []byte) int {
	r := reader{data: data[len(magic)+2:]}
	r.count(MaxRows)
	return r.count(maxTileRows)
}

func FuzzDecode(f *testing.F) {
	for _, c := range []Column{
		{Kind: String, Text: []string{"", "热", "熱"}, Valid: []byte{5}},
		{Kind: Int64, Words: []uint64{0, 42, 53, 67, 0, 17, 33}},
		{Kind: Float64, Words: []uint64{1 << 63, 0, 1 << 63, 0x7ff8000000000020}},
	} {
		b, err := Encode(c, Options{})
		if err != nil {
			f.Fatal(err)
		}
		f.Add(b)
	}
	counter, temperature := make([]uint64, 96), make([]uint64, 96)
	for i := range counter {
		counter[i] = uint64(i / 3)
		temperature[i] = math.Float64bits(float64(215+i/32) / 10)
	}
	for _, c := range []Column{{Kind: Int64, Words: counter}, {Kind: Float64, Words: temperature}} {
		b, err := Encode(c, Options{Decimal: true, Places: 1})
		if err != nil {
			f.Fatal(err)
		}
		f.Add(b)
	}
	counter[len(counter)-1] = 0 // also mutate a payload with a negative exceptional increment
	exceptionData, err := Encode(Column{Kind: Int64, Words: counter}, Options{Strategy: CounterExceptions})
	if err != nil {
		f.Fatal(err)
	}
	f.Add(exceptionData)
	for _, ticks := range [][]int64{{0, 1, 2}, {5, 5, 4, 3}, {-3, 120, -8}, {-123, 123, 2}, {8, -800, 900}} {
		data, err := Encode(Column{Kind: Float64, Words: decimalWords(ticks, 10)}, Options{Strategy: FrameTicks, Decimal: true, Places: 1})
		if err != nil {
			f.Fatal(err)
		}
		f.Add(data)
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		decoded, err := Decode(data)
		if err != nil {
			return
		}
		roundTrip, err := Encode(decoded, Options{})
		if err != nil {
			t.Fatal(err)
		}
		other, err := Decode(roundTrip)
		if err != nil || !reflect.DeepEqual(decoded, other) {
			t.Fatalf("re-encoded payload did not round-trip: %v", err)
		}
	})
}

func firstMode(data []byte) mode {
	r := reader{data: data[len(magic):]}
	r.byte()
	flags, rows := r.byte(), r.count(MaxRows)
	r.count(maxTileRows)
	if flags&1 != 0 {
		r.take((rows + 7) / 8)
	}
	return mode(r.byte())
}

func assertRoundTrip(t *testing.T, c Column, o Options) []byte {
	t.Helper()
	data, err := Encode(c, o)
	if err != nil {
		t.Fatal(err)
	}
	want := c
	if want.Valid != nil {
		want.Words = append([]uint64(nil), want.Words...)
		want.Text = append([]string(nil), want.Text...)
		for i := 0; i < c.Rows(); i++ {
			if present(c.Valid, i) {
				continue
			}
			if c.Kind == String {
				want.Text[i] = ""
			} else {
				want.Words[i] = 0
			}
		}
	}
	got, err := Decode(data)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("round trip kind=%d rows=%d: %v", c.Kind, c.Rows(), err)
	}
	if c.Kind != String && c.Valid == nil {
		words := make([]uint64, len(c.Words))
		for i := range words {
			words[i] = ^uint64(0)
		}
		if err := DecodeDenseWords(data, c.Kind, words); err != nil || !slices.Equal(words, c.Words) {
			t.Fatalf("decode into reused words kind=%d rows=%d: %v", c.Kind, c.Rows(), err)
		}
		// Reuse every dense fixture, including hand-selected tick layouts.
		lo, hi := len(words)/3, len(words)-len(words)/4
		for i := lo; i < hi; i++ {
			words[i] = ^c.Words[i]
		}
		if err := DecodeDenseWindow(data, c.Kind, words, lo, hi); err != nil || !slices.Equal(words[lo:hi], c.Words[lo:hi]) {
			t.Fatalf("window kind=%d rows=%d: %v", c.Kind, c.Rows(), err)
		}
	}
	return data
}

func TestReservedFloatLayoutsRejected(t *testing.T) {
	for _, tag := range []byte{0x11, 0x12, 0x13, 0x14, 0x15, 0x18} {
		// Zero-filled suffix would be valid for several former reference layouts.
		r := reader{data: append([]byte{tag}, make([]byte, 128)...)}
		readWords(&r, Float64, make([]uint64, 8), true)
		if !r.bad {
			t.Fatalf("accepted reserved mode %x", tag)
		}
	}
	r := reader{data: []byte{1}}
	readRepairScale(&r, 0xff)
	if !r.bad {
		t.Fatal("accepted retired explicit multiplier")
	}
}
