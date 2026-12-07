package main

import (
	"encoding/binary"
	"math/bits"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/mababaNiubi/qv-lite/internal/columncodec"
)

const (
	xorWindowRows   = 32
	xorWindowKey    = 0xffff000000ffffff // matching ends leave at most three middle bytes
	xorWindowUseRef = 0x80
)

func TestFieldXORWindow(t *testing.T) {
	dir := os.Getenv("QV_FIELD_DATA_DIR")
	if dir == "" {
		t.Skip("set QV_FIELD_DATA_DIR to the UCI, ETT and NAB CSV directory")
	}
	const rows = 4096
	work := readFieldFloatWork(t, filepath.Join(dir, "energydata_complete.csv"), "appliances", rows,
		[]fieldWindow{{"window", 8192}}, []string{"T6"})
	work = append(work, readFieldFloatWork(t, filepath.Join(dir, "ETTm1.csv"), "ett1", rows,
		[]fieldWindow{{"window", 16384}}, []string{"LULL"})...)
	work = append(work, readFieldFloatWork(t, filepath.Join(dir, "ETTm2.csv"), "ett2", rows,
		[]fieldWindow{{"window", 16384}}, []string{"HUFL"})...)
	work = append(work, readFieldFloatWork(t, filepath.Join(dir, "ambient_temperature_system_failure.csv"), "nab-ambient", 3072,
		[]fieldWindow{{"window", 1024}}, []string{"value"})...)
	for _, w := range work {
		t.Run(w.name, func(t *testing.T) {
			stamps, _, err := floatProbeTimes(w)
			if err != nil {
				t.Fatal(err)
			}
			current := layeredCurrent(floatColumn, w.blocks[0].rows(), -1)
			current.name = "current-xdmi-lossless"
			disk := t.TempDir()
			for _, codec := range []floatProbeCodec{
				current,
				newFieldFloatLayout("raw-rows", xorRows, false),
				newFieldFloatLayout("adjacent-xor-rows", xorRows, true),
				reviewColumnCodec("columncodec-xor-widths", floatColumn, columncodec.Options{
					Strategy: columncodec.XORWidthFallback, TileRows: fieldLayoutTileRows,
				}),
				fieldXORWindows("shared-byte-window", false),
				fieldXORWindows("history-shared-byte-window", true),
				fieldXORGroupedWindows(),
			} {
				codec = layeredWithNulls(codec, floatColumn)
				measureZstdCooperation(t, codec, w, stamps, filepath.Join(disk, codec.name+".tsb"))
				logFieldDecodeCost(t, w, codec)
			}
		})
	}
}

func xorWindow(word uint64) (lo, width int) {
	if word == 0 {
		return 0, 0
	}
	lo = bits.TrailingZeros64(word) / 8
	return lo, (bits.Len64(word)+7)/8 - lo
}

// Both ends must match the history key. A different reference can only
// shrink the row's byte window, so a group never pays for a wider envelope.
func appendXORWindows(dst []byte, words []uint64, withHistory bool) []byte {
	if len(words) == 0 {
		return dst
	}
	dst = slices.Grow(dst, 8*len(words)+(len(words)+xorWindowRows-1)/xorWindowRows+8)
	dst = binary.LittleEndian.AppendUint64(dst, words[0])
	// Store the row index plus one, so zero denotes an empty slot.
	var references [256]int
	if withHistory {
		references[xorWindowHash(words[0])] = 1
	}
	for first := 1; first < len(words); first += xorWindowRows {
		end := min(first+xorWindowRows, len(words))
		n := end - first
		var adjacent, historical [xorWindowRows]uint64
		var distances [xorWindowRows]byte
		var adjacentOR, historicalOR uint64
		var selected uint32
		for i := first; i < end; i++ {
			row := i - first
			word := words[i]
			near := word ^ words[i-1]
			chosen := near
			if withHistory {
				hash := xorWindowHash(word)
				previous := references[hash] - 1
				references[hash] = i + 1
				if previous >= 0 && i-previous <= 128 && previous != i-1 {
					candidate := word ^ words[previous]
					if candidate&xorWindowKey == 0 && insideSmallerXORWindow(candidate, near) {
						selected |= 1 << row
						distances[row] = byte(i - previous)
						chosen = candidate
					}
				}
			}
			adjacent[row], historical[row] = near, chosen
			adjacentOR |= near
			historicalOR |= chosen
		}
		startByte, width := xorWindow(adjacentOR)
		out := adjacent[:n]
		flag := byte(0)
		if selected != 0 {
			lo, historyWidth := xorWindow(historicalOR)
			bitmapBytes := (n + 7) / 8
			if n*(width-historyWidth) > bitmapBytes+bits.OnesCount32(selected) {
				startByte, width, flag = lo, historyWidth, xorWindowUseRef
				out = historical[:n]
			}
		}
		dst = append(dst, flag|byte(startByte<<4|width))
		if flag != 0 {
			at := len(dst)
			dst = binary.LittleEndian.AppendUint32(dst, selected)[:at+(n+7)/8]
			for mask := selected; mask != 0; mask &= mask - 1 {
				dst = append(dst, distances[bits.TrailingZeros32(mask)])
			}
		}
		if width == 0 {
			continue
		}
		if width == 8 {
			out = words[first:end] // the window has no zeros to remove
		}
		for _, value := range out {
			at := len(dst)
			dst = binary.LittleEndian.AppendUint64(dst, value>>(8*startByte))[:at+width]
		}
	}
	return dst
}

func xorWindowHash(word uint64) uint8 {
	return uint8(((word & xorWindowKey) * 0x9e3779b97f4a7c15) >> 56)
}

func insideSmallerXORWindow(candidate, current uint64) bool {
	lo, width := xorWindow(current)
	altLo, altWidth := xorWindow(candidate)
	return altWidth < width && (altWidth == 0 || (altLo >= lo && altLo+altWidth <= lo+width))
}

func readXORWindows(r *byteReader, words []uint64) {
	words[0] = r.word()
	for first := 1; first < len(words); first += xorWindowRows {
		end := min(first+xorWindowRows, len(words))
		n := end - first
		tag := r.octet()
		lo, width := int(tag>>4)&7, int(tag&15)
		history := tag&xorWindowUseRef != 0
		if r.err != nil || lo+width > 8 || (width == 0 && lo != 0) || (width == 8 && history) {
			r.err = errBlock
			return
		}
		var mask uint32
		var distances []byte
		if history {
			b := r.take((n + 7) / 8)
			if r.err != nil {
				return
			}
			for i, value := range b {
				mask |= uint32(value) << (8 * i)
			}
			if mask == 0 || mask>>n != 0 {
				r.err = errBlock
				return
			}
			distances = r.take(bits.OnesCount32(mask))
		}
		payload := r.take(n * width)
		if r.err != nil {
			return
		}
		for i := first; i < end; i++ {
			if width == 8 {
				words[i] = binary.LittleEndian.Uint64(payload)
				payload = payload[8:]
				continue
			}
			previous := i - 1
			if mask&1 != 0 {
				distance := int(distances[0])
				distances = distances[1:]
				if distance < 1 || distance > min(i, 128) {
					r.err = errBlock
					return
				}
				previous = i - distance
			}
			mask >>= 1
			var residual [8]byte
			copy(residual[lo:lo+width], payload[:width])
			payload = payload[width:]
			words[i] = words[previous] ^ binary.LittleEndian.Uint64(residual[:])
		}
	}
}

func fieldXORWindows(name string, withHistory bool) floatProbeCodec {
	var out []byte
	decoded := column{kind: floatColumn}
	return floatProbeCodec{name: name, encode: func(f fixture) ([]byte, error) {
		out = out[:0]
		for first := 0; first < len(f.words); first += fieldLayoutTileRows {
			out = appendXORWindows(out, f.words[first:min(first+fieldLayoutTileRows, len(f.words))], withHistory)
		}
		return out, nil
	}, decode: func(b []byte, rows int) (column, error) {
		if rows < 1 || rows > maxRows {
			return column{}, errBlock
		}
		decoded = decoded.resize(rows)
		r := byteReader{b: b}
		for first := 0; first < rows; first += fieldLayoutTileRows {
			readXORWindows(&r, decoded.words[first:min(first+fieldLayoutTileRows, rows)])
			if r.err != nil {
				return column{}, errBlock
			}
		}
		if len(r.b) != 0 {
			return column{}, errBlock
		}
		return decoded, nil
	}}
}

func TestFieldXORWindowRoundTrip(t *testing.T) {
	words := make([]uint64, fieldLayoutTileRows+23)
	for i := range words {
		if i%2 == 0 {
			words[i] = 0x3ff030ff00a00000
		} else {
			words[i] = 0x500812009000abcd
		}
	}
	words[0], words[11], words[len(words)-1] = 1<<63, 0x7ff8000000000042, 0x7ff0000000000000
	f := fixture{column: column{kind: floatColumn, words: words}}
	shared, err := fieldXORWindows("shared", false).encode(f)
	if err != nil {
		t.Fatal(err)
	}
	codec := fieldXORWindows("combined", true)
	body, err := codec.encode(f)
	if err != nil || len(body) >= len(shared) {
		t.Fatalf("history did not shrink the shared window test: %v", err)
	}
	got, err := codec.decode(body, len(words))
	if err != nil || !slices.Equal(got.words, words) {
		t.Fatalf("combined window changed input bits: %v", err)
	}
	if _, err := codec.decode(body[:len(body)-1], len(words)); err == nil {
		t.Fatal("accepted a truncated residual group")
	}
	grouped := fieldXORGroupedWindows()
	reordered, err := grouped.encode(f)
	if err != nil || len(reordered) != len(body) {
		t.Fatalf("grouping changed the byte budget: %v", err)
	}
	got, err = grouped.decode(reordered, len(words))
	if err != nil || !slices.Equal(words, got.words) {
		t.Fatalf("grouping changed input bits: %v", err)
	}
	if _, err := grouped.decode(reordered[:len(reordered)-1], len(words)); err == nil {
		t.Fatal("accepted truncated groups")
	}
}
