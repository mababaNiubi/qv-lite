package qvp

import (
	"encoding/binary"
	"math"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/disk"
)

type Directory struct {
	N                  int
	SidLo, SidHi       []uint32
	TsLo, TsHi         []int64
	Rows               []int32
	Frame, Off, RawLen []int32
}

func (d *Directory) SingleSeries(sid uint32) bool {
	return d.N > 0 && d.SidLo[0] == sid && d.SidHi[d.N-1] == sid
}

func (d *Directory) TimeRange() (lo, hi int64) {
	if d.N == 0 {
		return 0, 0
	}
	lo, hi = d.TsLo[0], d.TsHi[0]
	for i := 1; i < d.N; i++ {
		lo = min(lo, d.TsLo[i])
		hi = max(hi, d.TsHi[i])
	}
	return lo, hi
}

// Each frame holds consecutive whole groups. Check the directory ordinals
// against their physical ordering before a query can use their offsets.
func (d *Directory) ValidateFrames(count int) error {
	frame := -1
	var next int64
	for i := range d.N {
		// Within a single-series extent both ends of the group time ranges
		// increase. A point query uses them for binary search.
		if i > 0 && d.SidLo[0] == d.SidHi[d.N-1] && d.TsLo[i] <= d.TsHi[i-1] {
			return disk.ErrCorrupt
		}
		off, size := int64(d.Off[i]), int64(d.RawLen[i])
		if off == 0 {
			frame++
			next = 0
		}
		if frame < 0 || frame >= count || off != next || size <= 0 || off+size > 4*FrameTarget ||
			int(d.Frame[i]) != frame {
			return disk.ErrCorrupt
		}
		next = off + size
	}
	if frame+1 != count {
		return disk.ErrCorrupt
	}
	return nil
}

// The shared frame decoder has a 1 MiB expansion limit. Bigger directories
// remain readable in their plain representation.
const DirectoryLimit = 1 << 20

func (d *Directory) Add(sidLo, sidHi uint32, tsLo, tsHi int64, rows, frame, off, rawLen int) {
	d.SidLo = append(d.SidLo, sidLo)
	d.SidHi = append(d.SidHi, sidHi)
	d.TsLo = append(d.TsLo, tsLo)
	d.TsHi = append(d.TsHi, tsHi)
	d.Rows = append(d.Rows, int32(rows))
	d.Frame = append(d.Frame, int32(frame))
	d.Off = append(d.Off, int32(off))
	d.RawLen = append(d.RawLen, int32(rawLen))
	d.N++
}

func EncodeDirectory(d *Directory, compLens []int32) []byte {
	buf := make([]byte, 0, 16*d.N+8*len(compLens)+16)
	buf = binary.AppendUvarint(buf, uint64(d.N))
	var pSidLo, pSidHi uint32
	var pTsLo, pTsHi int64
	var pFrame int32
	for i := 0; i < d.N; i++ {
		buf = binary.AppendUvarint(buf, uint64(d.SidLo[i]-pSidLo))
		buf = binary.AppendUvarint(buf, uint64(d.SidHi[i]-pSidHi))
		buf = binary.AppendVarint(buf, d.TsLo[i]-pTsLo)
		buf = binary.AppendVarint(buf, d.TsHi[i]-pTsHi)
		buf = binary.AppendUvarint(buf, uint64(d.Rows[i]))
		buf = binary.AppendUvarint(buf, uint64(d.Frame[i]-pFrame))
		buf = binary.AppendUvarint(buf, uint64(d.Off[i]))
		buf = binary.AppendUvarint(buf, uint64(d.RawLen[i]))
		pSidLo, pSidHi, pTsLo, pTsHi, pFrame = d.SidLo[i], d.SidHi[i], d.TsLo[i], d.TsHi[i], d.Frame[i]
	}
	buf = binary.AppendUvarint(buf, uint64(len(compLens)))
	for _, c := range compLens {
		buf = binary.AppendUvarint(buf, uint64(c))
	}
	return buf
}

// DecodeDirectory parses the directory and returns the compressed length of
// every frame, from which the frame offsets follow.
func DecodeDirectory(buf []byte, d *Directory) ([]int32, error) {
	n, k := binary.Uvarint(buf)
	if k <= 0 || n > uint64(len(buf))/8 {
		return nil, disk.ErrCorrupt
	}
	buf = buf[k:]
	*d = Directory{
		N:      int(n),
		SidLo:  make([]uint32, 0, n),
		SidHi:  make([]uint32, 0, n),
		TsLo:   make([]int64, 0, n),
		TsHi:   make([]int64, 0, n),
		Rows:   make([]int32, 0, n),
		Frame:  make([]int32, 0, n),
		Off:    make([]int32, 0, n),
		RawLen: make([]int32, 0, n),
	}
	u := func() (uint64, bool) {
		v, m := binary.Uvarint(buf)
		if m <= 0 {
			return 0, false
		}
		buf = buf[m:]
		return v, true
	}
	z := func() (int64, bool) {
		v, m := binary.Varint(buf)
		if m <= 0 {
			return 0, false
		}
		buf = buf[m:]
		return v, true
	}
	var sidLo, sidHi, frame uint64
	var tsLo, tsHi int64
	for i := uint64(0); i < n; i++ {
		a, ok1 := u()
		b, ok2 := u()
		c, ok3 := z()
		e, ok4 := z()
		rows, ok5 := u()
		fr, ok6 := u()
		off, ok7 := u()
		rl, ok8 := u()
		if !(ok1 && ok2 && ok3 && ok4 && ok5 && ok6 && ok7 && ok8) {
			return nil, disk.ErrCorrupt
		}
		if a > math.MaxUint32-sidLo || b > math.MaxUint32-sidHi || fr > math.MaxInt32-frame || rows == 0 || rows > MergeGroupRows || off > 4*FrameTarget || rl > 4*FrameTarget {
			return nil, disk.ErrCorrupt
		}
		sidLo += a
		sidHi += b
		tsLo += c
		tsHi += e
		frame += fr
		if sidLo > sidHi || tsLo < 0 || tsHi < tsLo || (i > 0 && sidLo < uint64(d.SidHi[i-1])) {
			return nil, disk.ErrCorrupt
		}
		d.SidLo = append(d.SidLo, uint32(sidLo))
		d.SidHi = append(d.SidHi, uint32(sidHi))
		d.TsLo = append(d.TsLo, tsLo)
		d.TsHi = append(d.TsHi, tsHi)
		d.Rows = append(d.Rows, int32(rows))
		d.Frame = append(d.Frame, int32(frame))
		d.Off = append(d.Off, int32(off))
		d.RawLen = append(d.RawLen, int32(rl))
	}
	count, k := binary.Uvarint(buf)
	if k <= 0 || count > uint64(len(buf)) {
		return nil, disk.ErrCorrupt
	}
	buf = buf[k:]
	compLens := make([]int32, 0, count)
	for i := uint64(0); i < count; i++ {
		v, ok := u()
		if !ok || v > math.MaxInt32 {
			return nil, disk.ErrCorrupt
		}
		compLens = append(compLens, int32(v))
	}
	if len(buf) != 0 {
		return nil, disk.ErrCorrupt
	}
	return compLens, nil
}
