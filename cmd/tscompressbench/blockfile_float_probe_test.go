package main

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/mababaNiubi/qv-lite/tsdb"
	"github.com/mababaNiubi/variant"
)

// Compare stage-one variants inside the same BlockFile and physical Zstd
// framing. Timing covers stage one alone, and every file is read back.
func TestFloatCodecBlockFileProbe(t *testing.T) {
	if os.Getenv("QV_BLOCK_CODEC_PROBE") != "1" {
		t.Skip("set QV_BLOCK_CODEC_PROBE=1 to run the BlockFile codec probe")
	}
	precisions := map[string]uint8{
		"app_grid_current_waveform": 3,
		"app_grid_frequency_noisy":  3,
		"app_stock_price_float":     2,
		"app_temperature_clean":     1,
		"app_temperature_noisy":     1,
		"app_trend_noisy":           3,
	}
	for _, rows := range []int{127, 4097, 16384} {
		work := applicationWorkloads(rows, 3, 42, func(name string) bool { return precisions[name] != 0 })
		for _, w := range work {
			t.Run(fmt.Sprintf("%s/%d", w.name, rows), func(t *testing.T) {
				cases := floatProbeCodecs(t, rows, precisions[w.name])
				dir := t.TempDir()
				for _, codec := range cases {
					size := checkFramedFloat(t, codec, w, filepath.Join(dir, codec.name+".tsb"))
					elapsed, err := measure(3, 75*time.Millisecond, rows*len(w.blocks), func() error {
						for _, f := range w.blocks {
							if _, err := codec.encode(f); err != nil {
								return err
							}
						}
						return nil
					})
					if err != nil {
						t.Fatal(err)
					}
					t.Logf("BLOCK_CODEC %s %d %s %d %.3f %.2f", w.name, rows, codec.name, size,
						float64(size)/float64(rows*len(w.blocks)), elapsed)
				}
			})
		}
	}
}

type floatProbeCodec struct {
	name        string
	encode      func(fixture) ([]byte, error)
	decode      func([]byte, int) (column, error)
	decodeTimed func([]byte, []int64) (column, error)
}

func floatProbeCodecs(t *testing.T, rows int, precision uint8) []floatProbeCodec {
	t.Helper()
	legacy := tsdb.NewFloatEncoder(precision, rows)
	var legacyReader tsdb.FloatDecoder
	integers := tsdb.NewIntegerEncoder(rows)
	tiledIntegers := tsdb.NewIntegerEncoder(512)
	var integerReader tsdb.IntegerDecoder
	var tiledPayload []byte
	split, err := newTwoStage(4096, false, plain, zstd.SpeedDefault)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(split.close)
	return []floatProbeCodec{
		{name: "current", encode: func(f fixture) ([]byte, error) {
			legacy.Reset()
			for _, v := range f.boxed {
				legacy.Write(v)
			}
			return legacy.Bytes()
		}, decode: func(b []byte, rows int) (column, error) {
			legacyReader.SetBytes(b)
			return readFloatProbe(&legacyReader, rows, func(v variant.Variant) float64 {
				n, _ := v.AsFloat64()
				return n
			})
		}},
		{name: "decimal-simple8b", encode: func(f fixture) ([]byte, error) {
			b, err := encodeProbeIntegers(integers, f.words, precision)
			return append([]byte{0xFF, precision}, b...), err
		}, decode: func(b []byte, rows int) (column, error) {
			if len(b) < 3 || b[0] != 0xFF || int(b[1]) >= len(decimalScales) {
				return column{}, errBlock
			}
			integerReader.SetBytes(b[2:])
			return readFloatProbe(&integerReader, rows, func(v variant.Variant) float64 {
				n, _ := v.AsInt64()
				return float64(n) / decimalScales[b[1]]
			})
		}},
		{name: "decimal-tiles-512", encode: func(f fixture) ([]byte, error) {
			tiledPayload = append(tiledPayload[:0], 0xFF, 1)
			tiledPayload = binary.AppendUvarint(tiledPayload, uint64(f.rows()))
			tiledPayload = append(tiledPayload, precision)
			for start := 0; start < len(f.words); start += 512 {
				tile := f.words[start:min(start+512, len(f.words))]
				data, err := encodeProbeIntegers(tiledIntegers, tile, precision)
				if err != nil {
					return nil, err
				}
				tiledPayload = append(tiledPayload, 1)
				tiledPayload = binary.AppendUvarint(tiledPayload, uint64(len(tile)))
				tiledPayload = binary.AppendUvarint(tiledPayload, uint64(len(data)))
				tiledPayload = append(tiledPayload, data...)
			}
			return tiledPayload, nil
		}, decode: func(b []byte, rows int) (column, error) {
			return decodeProbeTiles(b, rows, &integerReader)
		}},
		{name: "prototype-stage1", encode: func(f fixture) ([]byte, error) { return split.encode(f.column) },
			decode: func(b []byte, _ int) (column, error) { return split.decode(b) }},
	}
}

func encodeProbeIntegers(e *tsdb.IntegerEncoder, words []uint64, precision uint8) ([]byte, error) {
	e.Reset()
	for _, bits := range words {
		v, ok := scaledWord(bits, decimalScales[precision])
		if !ok {
			return nil, fmt.Errorf("input does not match configured scale %d", precision)
		}
		e.Write(variant.NewInt64(int64(v)))
	}
	return e.Bytes()
}

func decodeProbeTiles(b []byte, rows int, ints *tsdb.IntegerDecoder) (column, error) {
	r := byteReader{b: b}
	if r.octet() != 0xFF || r.octet() != 1 || r.uvarint() != uint64(rows) {
		return column{}, errBlock
	}
	precision := r.octet()
	if int(precision) >= len(decimalScales) {
		return column{}, errBlock
	}
	out := (column{kind: floatColumn}).resize(rows)
	for next := 0; next < rows; {
		if r.octet() != 1 {
			return column{}, errBlock
		}
		count, size := r.uvarint(), r.uvarint()
		if count < 1 || count > 512 || count > uint64(rows-next) || size < 1 || size > uint64(len(r.b)) {
			return column{}, errBlock
		}
		ints.SetBytes(r.take(int(size)))
		for i := 0; i < int(count); i++ {
			if !ints.Next() {
				return column{}, errBlock
			}
			n, _ := ints.Read().AsInt64()
			out.words[next+i] = math.Float64bits(float64(n) / decimalScales[precision])
		}
		if ints.Next() || ints.Error() != nil {
			return column{}, errBlock
		}
		next += int(count)
	}
	if r.err != nil || len(r.b) != 0 {
		return column{}, errBlock
	}
	return out, nil
}

func readFloatProbe(d tsdb.Decoder, rows int, value func(variant.Variant) float64) (column, error) {
	out := (column{kind: floatColumn}).resize(rows)
	for i := range out.words {
		if !d.Next() {
			return column{}, fmt.Errorf("row %d: %v", i, d.Error())
		}
		out.words[i] = math.Float64bits(value(d.Read()))
	}
	return out, d.Error()
}

func checkFramedFloat(t *testing.T, codec floatProbeCodec, w workload, path string) int64 {
	t.Helper()
	return checkFramedFloatWithCompressor(t, codec, w, path, tsdb.ZstdCompressor{})
}

const probeStartTime = int64(1_700_000_000_000_000_000)

type probeTimeRange struct {
	first, last int64
	payload     []byte
}

func floatProbeTimes(w workload) ([]probeTimeRange, int64, error) {
	first := probeStartTime
	step := int64(time.Second)
	if w.name == "app_grid_current_waveform" || w.name == "app_grid_voltage_waveform" {
		step = int64(time.Second / 3200)
	}
	times := tsdb.NewTimeEncoder(w.blocks[0].rows())
	ranges := make([]probeTimeRange, 0, len(w.blocks))
	for _, f := range w.blocks {
		times.Reset()
		last := first + int64(f.rows()-1)*step
		if f.times != nil {
			if len(f.times) == 0 || len(f.times) != f.rows() {
				return nil, 0, errBlock
			}
			first, last = f.times[0], f.times[len(f.times)-1]
			for _, value := range f.times {
				times.Write(value)
			}
		} else {
			for value := first; value <= last; value += step {
				times.Write(value)
			}
		}
		encoded, err := times.Bytes()
		if err != nil {
			return nil, 0, err
		}
		ranges = append(ranges, probeTimeRange{first: first, last: last, payload: bytes.Clone(encoded)})
		first = last + step
	}
	return ranges, step, nil
}

func floatProbeHeader(header *[40]byte, payload []byte, stamp probeTimeRange) {
	// Scalar SegmentHeader (32 bytes) followed by the value length.
	binary.BigEndian.PutUint32(header[0:4], 1)
	binary.BigEndian.PutUint64(header[4:12], uint64(stamp.first))
	binary.BigEndian.PutUint64(header[12:20], uint64(stamp.last))
	binary.BigEndian.PutUint64(header[20:28], uint64(8+len(payload)+len(stamp.payload)))
	binary.BigEndian.PutUint32(header[28:32], crc32.ChecksumIEEE(payload))
	binary.BigEndian.PutUint64(header[32:40], uint64(len(payload)))
}

func checkFramedFloatWithCompressor(t *testing.T, codec floatProbeCodec, w workload, path string, compressor tsdb.BlockCompressor) int64 {
	t.Helper()
	stamps, step, err := floatProbeTimes(w)
	if err != nil {
		t.Fatal(err)
	}
	return checkFramedProbe(t, codec, w, stamps, step, path, compressor)
}

func checkFramedProbe(t *testing.T, codec floatProbeCodec, w workload, stamps []probeTimeRange, step int64, path string, compressor tsdb.BlockCompressor) int64 {
	t.Helper()
	return checkFramedProbeWithReader(t, codec, w, stamps, step, path, compressor, tsdb.ZstdCompressor{})
}

func checkFramedProbeWithReader(t *testing.T, codec floatProbeCodec, w workload, stamps []probeTimeRange, step int64, path string, compressor, decompressor tsdb.BlockCompressor) int64 {
	t.Helper()
	file, err := tsdb.OpenBlockFile(path, compressor, tsdb.BlockSizeDef)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	for i, f := range w.blocks {
		payload, err := codec.encode(f)
		if err != nil {
			t.Fatal(err)
		}
		var header [40]byte
		floatProbeHeader(&header, payload, stamps[i])
		for _, data := range [][]byte{header[:], payload, stamps[i].payload} {
			if _, err := file.Write(data); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := file.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	reader, err := tsdb.OpenBlockFile(path, decompressor, tsdb.BlockSizeDef)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	nextTimestamp := probeStartTime
	var reopenedTimes []int64
	for i, f := range w.blocks {
		var header [40]byte
		if _, err := io.ReadFull(reader, header[:]); err != nil {
			t.Fatal(err)
		}
		valueSize := int(binary.BigEndian.Uint64(header[32:40]))
		timeSize := int(binary.BigEndian.Uint64(header[20:28])) - 8 - valueSize
		if valueSize < 1 || timeSize < 1 {
			t.Fatal("invalid reopened segment length")
		}
		b := make([]byte, valueSize+timeSize)
		if _, err := io.ReadFull(reader, b); err != nil {
			t.Fatal(err)
		}
		if crc32.ChecksumIEEE(b[:valueSize]) != binary.BigEndian.Uint32(header[28:32]) || !bytes.Equal(b[valueSize:], stamps[i].payload) {
			t.Fatal("reopened segment bytes differ")
		}
		reopenedTimes = append(reopenedTimes[:0], make([]int64, f.rows())...)
		if err := readProbeTimes(b[valueSize:], reopenedTimes); err != nil {
			t.Fatalf("block %d: %v", i, err)
		}
		for row, stamp := range reopenedTimes {
			want := nextTimestamp
			if f.times != nil {
				want = f.times[row]
			}
			if stamp != want {
				t.Fatalf("block %d row %d: unexpected timestamp", i, row)
			}
			nextTimestamp += step
		}
		var got column
		if codec.decodeTimed != nil {
			got, err = codec.decodeTimed(b[:valueSize], reopenedTimes)
		} else {
			got, err = codec.decode(b[:valueSize], f.rows())
		}
		if err != nil {
			t.Fatal(err)
		}
		if _, err := compare(f.column, got, false); err != nil {
			t.Fatalf("%s block %d: %v", codec.name, i, err)
		}
	}
	if _, err := reader.Read(make([]byte, 1)); err != io.EOF {
		t.Fatalf("want EOF after last segment block, got %v", err)
	}
	return info.Size()
}

func readProbeTimes(payload []byte, dst []int64) error {
	if len(payload) > 0 {
		switch payload[0] {
		case splitProbeTimeTag:
			return readSplitProbeTimes(payload[1:], dst)
		case pairedProbeTimeTag, pairedProbeOffsetTag:
			return readPairedProbeTimes(payload[1:], dst, payload[0] == pairedProbeOffsetTag)
		}
	}
	return readCurrentProbeTimes(payload, dst)
}

func readCurrentProbeTimes(payload []byte, dst []int64) error {
	var decoder tsdb.TimeDecoder
	decoder.Init(payload)
	for i := range dst {
		if !decoder.Next() {
			return fmt.Errorf("timestamp decoder stopped at row %d: %w", i, errBlock)
		}
		dst[i] = decoder.Read()
	}
	if decoder.Next() || decoder.Error() != nil {
		return errBlock
	}
	return nil
}
