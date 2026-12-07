package main

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"testing"

	"github.com/klauspost/compress/zstd"
	"github.com/mababaNiubi/qv-lite/internal/valuecompress"
	"github.com/mababaNiubi/qv-lite/tsdb"
)

func TestZstdCooperativeProbe(t *testing.T) {
	if os.Getenv("QV_ZSTD_COOPERATIVE_PROBE") != "1" {
		t.Skip("set QV_ZSTD_COOPERATIVE_PROBE=1 to run the cooperative Zstd probe")
	}
	precisions := map[string]uint8{
		"app_temperature_clean": 1, "app_temperature_noisy": 1,
		"app_grid_frequency_noisy": 3, "app_grid_current_waveform": 3,
		"app_grid_voltage_waveform": 1, "app_stock_price_float": 2,
		"app_sine_clean": 0, "app_sine_noisy": 0,
	}
	const blocks = 3
	seed := uint64(42)
	if configured := os.Getenv("QV_ZSTD_PROBE_SEED"); configured != "" {
		var err error
		seed, err = strconv.ParseUint(configured, 10, 64)
		if err != nil {
			t.Fatal(err)
		}
	}
	t.Logf("seed=%d, GOMAXPROCS=%d, timing=%s", seed, runtime.GOMAXPROCS(0), cooperativeTimingUnit)
	for _, rows := range []int{127, 16384} {
		work := applicationWorkloads(rows, blocks, seed, func(name string) bool {
			_, exists := precisions[name]
			return exists
		})
		if rows > 127 {
			work = append(work, stageOneNoiseWorkloads(rows, blocks, seed)...)
		}
		for _, w := range work {
			t.Run(fmt.Sprintf("%s/%d", w.name, rows), func(t *testing.T) {
				precision := precisions[w.name]
				var codecs []floatProbeCodec
				if precision != 0 {
					codecs = floatProbeCodecs(t, rows, precision)
					codecs = append(codecs, tickByteCodec("delta-rows", precision, true, false, false),
						tickByteCodec("delta-planes", precision, true, true, false), tickByteCodec("for-rows", precision, false, false, false),
						tickByteCodec("delta-pfor-planes", precision, true, true, true))
				} else {
					codecs = []floatProbeCodec{floatAblationXDMI(&tsdb.ZFloatEncoder{}, "current")}
					precision = 3
				}
				for _, route := range []struct {
					name string
					mode stageOneAblationMode
				}{
					{"raw-rows", stageOneAblationMode{}},
					{"raw-planes", stageOneAblationMode{planes: true}},
					{"erase-raw-rows", stageOneAblationMode{erase: true}},
					{"erase-raw-planes", stageOneAblationMode{erase: true, planes: true}},
					{"d2-rows", stageOneAblationMode{delta: true}},
					{"d2-planes", stageOneAblationMode{delta: true, planes: true}},
					{"d2-pfor-planes", stageOneAblationMode{delta: true, planes: true, patch: true}},
				} {
					p := &stageOneAblation{mode: route.mode, precision: precision}
					codecs = append(codecs, floatProbeCodec{name: route.name, encode: p.encode, decode: p.decode})
				}
				stamps, _, err := floatProbeTimes(w)
				if err != nil {
					t.Fatal(err)
				}
				dir := t.TempDir()
				for _, codec := range codecs {
					measureZstdCooperation(t, codec, w, stamps, filepath.Join(dir, codec.name+".tsb"))
				}
			})
		}
	}
}

// Fixed-width ticks leave each small residual at a stable byte offset. This
// compares two byte orders with identical widths and seed values per tile.
func tickByteCodec(name string, precision uint8, delta, planes, patched bool) floatProbeCodec {
	var out, main, patches []byte
	var ticks []uint64
	var decoded column
	const tileRows = 4096
	metaWidth := 9
	if patched {
		metaWidth += 2
	}
	return floatProbeCodec{name: name, encode: func(f fixture) ([]byte, error) {
		ticks = grow(ticks, min(tileRows, f.rows()))
		tileCount := (f.rows() + tileRows - 1) / tileRows
		out = grow(out, 1+tileCount*metaWidth)
		out[0] = precision
		main = main[:0]
		patches = patches[:0]
		for start := 0; start < f.rows(); start += tileRows {
			words := f.words[start:min(start+tileRows, f.rows())]
			tile := ticks[:len(words)]
			base := int64(math.MaxInt64)
			for i, word := range words {
				v, ok := scaledWord(word, decimalScales[precision])
				if !ok {
					return nil, fmt.Errorf("row %d does not match scale %d", start+i, precision)
				}
				tile[i] = v
				base = min(base, int64(v))
			}
			if delta {
				base = int64(tile[0])
			}
			prev := uint64(base)
			var usedBits uint64
			wide := 0
			for i, v := range tile {
				r := v - uint64(base)
				if delta {
					r = tsdb.ZigZagEncode(int64(v - prev))
					prev = v
				}
				tile[i] = r
				usedBits |= r
				if patched && r > math.MaxUint8 {
					wide++
				}
			}
			width := 8
			switch {
			case usedBits <= math.MaxUint8:
				width = 1
			case usedBits <= math.MaxUint16:
				width = 2
			case usedBits <= math.MaxUint32:
				width = 4
			}
			if patched && wide != 0 && wide*50 <= len(tile) {
				for i, residual := range tile {
					if residual > math.MaxUint8 {
						patches = binary.LittleEndian.AppendUint16(patches, uint16(i))
						patches = binary.LittleEndian.AppendUint64(patches, residual)
						tile[i] = 0
					}
				}
				width = 1
			}
			meta := out[1+(start/tileRows)*metaWidth:]
			binary.LittleEndian.PutUint64(meta, uint64(base))
			meta[8] = byte(width)
			if patched {
				count := 0
				if width == 1 {
					count = wide
				}
				binary.LittleEndian.PutUint16(meta[9:], uint16(count))
			}
			if planes && width > 1 {
				main = appendBytePlanes(main, tile, width)
			} else {
				for _, r := range tile {
					for offset := 0; offset < width; offset++ {
						main = append(main, byte(r>>(8*offset)))
					}
				}
			}
		}
		out = append(out, main...)
		return append(out, patches...), nil
	}, decode: func(b []byte, rows int) (column, error) {
		r := byteReader{b: b}
		precision := int(r.octet())
		if rows < 1 || rows > maxRows || precision >= len(decimalScales) {
			return column{}, errBlock
		}
		meta := r.take(metaWidth * ((rows + tileRows - 1) / tileRows))
		if meta == nil {
			return column{}, errBlock
		}
		decoded.kind = floatColumn
		decoded = decoded.resize(rows)
		for start := 0; start < rows; start += tileRows {
			tileMeta := meta[(start/tileRows)*metaWidth:]
			base, width := binary.LittleEndian.Uint64(tileMeta), int(tileMeta[8])
			if width != 1 && width != 2 && width != 4 && width != 8 {
				return column{}, errBlock
			}
			tile := decoded.words[start:min(start+tileRows, rows)]
			data := r.take(len(tile) * width)
			if data == nil {
				return column{}, errBlock
			}
			for i := range tile {
				var value uint64
				for offset := 0; offset < width; offset++ {
					pos := i*width + offset
					if planes {
						pos = offset*len(tile) + i
					}
					value |= uint64(data[pos]) << (8 * offset)
				}
				tile[i] = value
			}
			if !patched {
				decodeTickTile(tile, base, delta, decimalScales[precision])
			}
		}
		for start := 0; patched && start < rows; start += tileRows {
			tile := decoded.words[start:min(start+tileRows, rows)]
			tileMeta := meta[(start/tileRows)*metaWidth:]
			count := int(binary.LittleEndian.Uint16(tileMeta[9:]))
			if count > len(tile) || (count > 0 && tileMeta[8] != 1) {
				return column{}, errBlock
			}
			last := -1
			for i := 0; i < count; i++ {
				entry := r.take(10)
				if entry == nil {
					return column{}, errBlock
				}
				row := int(binary.LittleEndian.Uint16(entry))
				if row <= last || row >= len(tile) {
					return column{}, errBlock
				}
				last = row
				tile[row] = binary.LittleEndian.Uint64(entry[2:])
			}
			base := binary.LittleEndian.Uint64(tileMeta)
			decodeTickTile(tile, base, delta, decimalScales[precision])
		}
		if r.err != nil || len(r.b) != 0 {
			return column{}, errBlock
		}
		return decoded, nil
	}}
}

func decodeTickTile(tile []uint64, base uint64, delta bool, scale float64) {
	prev := base
	for i, value := range tile {
		if delta {
			prev += uint64(tsdb.ZigZagDecode(value))
			value = prev
		} else {
			value += base
		}
		tile[i] = math.Float64bits(float64(int64(value)) / scale)
	}
}

type zstdCapturedFrames struct {
	tsdb.ZstdCompressor
	compressLiterals   bool
	frames, compressed [][]byte
}

func (c *zstdCapturedFrames) Encode(raw []byte) []byte {
	encoded := valuecompress.AppendZstdFrame(nil, raw, c.compressLiterals)
	c.frames = append(c.frames, bytes.Clone(raw))
	c.compressed = append(c.compressed, encoded)
	return encoded
}

type zstdProbeResult struct {
	diskBytes int64
	totalCost float64
}

func measureZstdCooperation(t *testing.T, codec floatProbeCodec, w workload, stamps []probeTimeRange, path string) zstdProbeResult {
	t.Helper()
	captured := &zstdCapturedFrames{}
	disk := checkFramedFloatWithCompressor(t, codec, w, path, captured)
	stageBytes, inputBytes, zstdBytes, sequences, literals, rleBytes := 0, 0, 0, 0, 0, 0
	for i, raw := range captured.frames {
		compressed := captured.compressed[i]
		inputBytes += len(raw)
		zstdBytes += len(compressed)
		seq, lit, rle, err := inspectZstdFrame(compressed)
		if err != nil || lit+rle > len(raw) {
			t.Fatalf("%s invalid Zstd frame %d: %d literals, %d RLE, %v", codec.name, i, lit, rle, err)
		}
		sequences += seq
		literals += lit
		rleBytes += rle
	}
	rows := w.blocks[0].rows()
	rowCount := rows * len(w.blocks)
	z := tsdb.ZstdCompressor{}
	var buffer []byte
	var totalCompressed uint32
	pack := func(emit func([]byte)) error {
		buffer = buffer[:0]
		for i, f := range w.blocks {
			payload, err := codec.encode(f)
			if err != nil {
				return err
			}
			var header [40]byte
			floatProbeHeader(&header, payload, stamps[i])
			for _, part := range [][]byte{header[:], payload, stamps[i].payload} {
				for len(part) > 0 {
					n := min(len(part), tsdb.BlockSizeDef-len(buffer))
					buffer = append(buffer, part[:n]...)
					part = part[n:]
					if len(buffer) == tsdb.BlockSizeDef {
						emit(buffer)
						buffer = buffer[:0]
					}
				}
			}
		}
		if len(buffer) != 0 {
			emit(buffer)
		}
		return nil
	}
	var frame int
	if err := pack(func(raw []byte) {
		if frame >= len(captured.frames) || !bytes.Equal(raw, captured.frames[frame]) {
			t.Fatalf("%s frame %d differs from actual BlockFile", codec.name, frame)
		}
		frame++
	}); err != nil || frame != len(captured.frames) {
		t.Fatalf("%s frame replay mismatch: %v", codec.name, err)
	}
	for _, f := range w.blocks {
		b, err := codec.encode(f)
		if err != nil {
			t.Fatal(err)
		}
		stageBytes += len(b)
	}
	zstdCost := measureCooperativeCost(t, rowCount, func() error {
		for _, raw := range captured.frames {
			z.Encode(raw)
		}
		return nil
	})
	totalCost := measureCooperativeCost(t, rowCount, func() error {
		return pack(func(raw []byte) {
			totalCompressed += uint32(len(z.Encode(raw))) + crc32.ChecksumIEEE(raw)
		})
	})
	runtime.KeepAlive(totalCompressed)
	t.Logf("ZSTD_COOP %s %d %s %d %d %d %d %.3f %.2f %.2f %d %d %d %d %s",
		w.name, rows, codec.name, stageBytes, inputBytes, zstdBytes, disk, float64(disk)/float64(rowCount),
		zstdCost, totalCost, len(captured.frames), sequences, literals, rleBytes, cooperativeTimingUnit)
	return zstdProbeResult{diskBytes: disk, totalCost: totalCost}
}

func measureCooperativeCost(t *testing.T, rows int, op func() error) float64 {
	t.Helper()
	var samples [5]float64
	for i := range samples {
		start := cooperativeCounter(t)
		var used uint64
		iterations := 0
		for used < 8_000_000 || iterations < 3 {
			if err := op(); err != nil {
				t.Fatal(err)
			}
			iterations++
			used = cooperativeCounter(t) - start
		}
		samples[i] = float64(used) / float64(rows*iterations)
	}
	slices.Sort(samples[:])
	return samples[len(samples)/2]
}

// Read only sizes and sequence counts from the real Zstd output. Each frame
// has already been decompressed and verified by the BlockFile round trip.
func inspectZstdFrame(frame []byte) (sequences, literals, rleBytes int, err error) {
	return inspectZstdFrameDetails(frame, nil)
}

type zstdHuffmanBytes struct {
	input, stored int
}

func inspectZstdFrameDetails(frame []byte, huffman *zstdHuffmanBytes) (sequences, literals, rleBytes int, err error) {
	var header zstd.Header
	if err := header.Decode(frame); err != nil {
		return 0, 0, 0, err
	}
	r := byteReader{b: frame[header.HeaderSize:]}
	for {
		h := r.take(3)
		if h == nil {
			return 0, 0, 0, errBlock
		}
		v := int(h[0]) | int(h[1])<<8 | int(h[2])<<16
		size := v >> 3
		switch (v >> 1) & 3 {
		case 0:
			literals += size
			r.take(size)
		case 1:
			rleBytes += size
			r.take(1)
		case 2:
			n, count, err := inspectZstdLiteralSection(r.take(size), huffman)
			if err != nil {
				return 0, 0, 0, err
			}
			literals += n
			sequences += count
		default:
			return 0, 0, 0, errBlock
		}
		if v&1 != 0 {
			break
		}
	}
	if header.HasCheckSum {
		r.take(4)
	}
	if r.err != nil || len(r.b) != 0 {
		return 0, 0, 0, errBlock
	}
	return sequences, literals, rleBytes, nil
}

func inspectZstdLiteralSection(block []byte, huffman *zstdHuffmanBytes) (literals, sequences int, err error) {
	r := byteReader{b: block}
	first := r.octet()
	litType, format := first&3, first>>2&3
	var compressedBytes int
	if litType < 2 {
		switch format {
		case 0, 2:
			literals = int(first >> 3)
		case 1:
			literals = int(first>>4) | int(r.octet())<<4
		case 3:
			literals = int(first>>4) | int(r.octet())<<4 | int(r.octet())<<12
		}
		compressedBytes = literals
		if litType == 1 {
			compressedBytes = 1
		}
	} else {
		width := 10
		if format >= 2 {
			width += 4 * int(format-1)
		}
		v := uint64(first >> 4)
		for offset := 4; offset < 2*width; offset += 8 {
			v |= uint64(r.octet()) << offset
		}
		mask := uint64(1)<<width - 1
		literals = int(v & mask)
		compressedBytes = int((v >> width) & mask)
		if huffman != nil {
			// The compressed literal payload includes the tree when the encoder
			// emits a new table. The literal section header is counted in neither.
			huffman.input += literals
			huffman.stored += compressedBytes
		}
	}
	r.take(compressedBytes)
	sequences = int(r.octet())
	switch {
	case sequences == 255:
		sequences = 0x7f00 + int(r.octet()) + int(r.octet())<<8
	case sequences >= 128:
		sequences = (sequences-128)<<8 | int(r.octet())
	}
	return literals, sequences, r.err
}
