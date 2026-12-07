package columncodec

// This file is appended to residuals.go in a test-only Go overlay. The flag
// lives above the existing width and byte-plane bits, so either split layout
// can be decoded using just the on-disk tag.
const (
	ResidualPatchInterleaved byte = 0
	ResidualPatchSeparate    byte = 0x40
	ResidualPatchGaps        byte = 0x80
	residualPatchProbeMask   byte = ResidualPatchSeparate | ResidualPatchGaps
)

type ResidualPatchProbeStats struct {
	Groups, Patches, Bytes int
	TrailingBytes          int // Bytes after the last residual patch group.
}

var residualPatchProbeLayout byte
var residualPatchProbeStats ResidualPatchProbeStats

// The probe runs serially and selects a layout before encoding any blocks.
func SetResidualPatchProbeLayout(layout byte) {
	residualPatchProbeLayout = layout
}

func TakeResidualPatchProbeStats() ResidualPatchProbeStats {
	stats := residualPatchProbeStats
	residualPatchProbeStats = ResidualPatchProbeStats{}
	return stats
}

func recordResidualPatchProbe(r *reader, count, before int) {
	if !r.bad {
		residualPatchProbeStats.Groups++
		residualPatchProbeStats.Patches += count
		residualPatchProbeStats.Bytes += before - len(r.data)
		residualPatchProbeStats.TrailingBytes = len(r.data)
	}
}

func appendSeparateResidualPatches(dst []byte, words []uint64, width, count int, layout byte) []byte {
	position := len(dst)
	dst = append(dst, make([]byte, 2*count)...)
	last := -1
	for row, word := range words {
		if high := word >> (8 * width); high != 0 {
			index := row
			if layout == ResidualPatchGaps {
				index = row - last
			}
			binary.LittleEndian.PutUint16(dst[position:], uint16(index))
			position += 2
			dst = binary.AppendUvarint(dst, high)
			last = row
		}
	}
	return dst
}

func readSeparateResidualPatches(r *reader, words []uint64, width, count int, layout byte) {
	if count == 0 {
		r.bad = true
		return
	}
	positions := r.take(2 * count)
	if r.bad {
		return
	}
	last := -1
	for i := range count {
		row := int(binary.LittleEndian.Uint16(positions[2*i:]))
		if layout == ResidualPatchGaps {
			row += last
		}
		high := r.uvarint()
		if r.bad || row <= last || row >= len(words) || high == 0 || bits.Len64(high) > 64-8*width {
			r.bad = true
			return
		}
		words[row] |= high << (8 * width)
		last = row
	}
}
