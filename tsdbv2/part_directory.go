package tsdbv2

import (
	"encoding/binary"
	"math"
)

type partDir struct {
	n                  int
	sidLo, sidHi       []uint32
	tsLo, tsHi         []int64
	rows               []int32
	frame, off, rawLen []int32
}

func (d *partDir) singleSeries(sid uint32) bool {
	return d.n > 0 && d.sidLo[0] == sid && d.sidHi[d.n-1] == sid
}

func (d *partDir) timeRange() (lo, hi int64) {
	if d.n == 0 {
		return 0, 0
	}
	lo, hi = d.tsLo[0], d.tsHi[0]
	for i := 1; i < d.n; i++ {
		lo = min(lo, d.tsLo[i])
		hi = max(hi, d.tsHi[i])
	}
	return lo, hi
}

// Each frame holds consecutive whole groups. Check the directory ordinals
// against their physical ordering before a query can use their offsets.
func (d *partDir) validateFrames(count int) error {
	frame := -1
	var next int64
	for i := range d.n {
		// Within a single-series extent both ends of the group time ranges
		// increase. A point query uses them for binary search.
		if i > 0 && d.sidLo[0] == d.sidHi[d.n-1] && d.tsLo[i] <= d.tsHi[i-1] {
			return errCorrupt
		}
		off, size := int64(d.off[i]), int64(d.rawLen[i])
		if off == 0 {
			frame++
			next = 0
		}
		if frame < 0 || frame >= count || off != next || size <= 0 || off+size > 4*defaultFrameRaw ||
			int(d.frame[i]) != frame {
			return errCorrupt
		}
		next = off + size
	}
	if frame+1 != count {
		return errCorrupt
	}
	return nil
}

// The shared frame decoder has a 1 MiB expansion limit. Bigger directories
// remain readable in their plain representation.
const maxCompressedDirectoryRaw = 1 << 20

func (s *partStore) storeDirectory(d *partDir, compLens []int32) (stored []byte, rawLen uint32) {
	raw := encodeDirectory(d, compLens)
	if s.noCompress || len(raw) < 1024 || len(raw) > maxCompressedDirectoryRaw {
		return raw, 0
	}
	compressed := s.compress(raw, nil, false)
	if len(compressed) >= len(raw) {
		return raw, 0
	}
	return compressed, uint32(len(raw))
}

func (d *partDir) add(sidLo, sidHi uint32, tsLo, tsHi int64, rows, frame, off, rawLen int) {
	d.sidLo = append(d.sidLo, sidLo)
	d.sidHi = append(d.sidHi, sidHi)
	d.tsLo = append(d.tsLo, tsLo)
	d.tsHi = append(d.tsHi, tsHi)
	d.rows = append(d.rows, int32(rows))
	d.frame = append(d.frame, int32(frame))
	d.off = append(d.off, int32(off))
	d.rawLen = append(d.rawLen, int32(rawLen))
	d.n++
}

func encodeDirectory(d *partDir, compLens []int32) []byte {
	buf := make([]byte, 0, 16*d.n+8*len(compLens)+16)
	buf = binary.AppendUvarint(buf, uint64(d.n))
	var pSidLo, pSidHi uint32
	var pTsLo, pTsHi int64
	var pFrame int32
	for i := 0; i < d.n; i++ {
		buf = binary.AppendUvarint(buf, uint64(d.sidLo[i]-pSidLo))
		buf = binary.AppendUvarint(buf, uint64(d.sidHi[i]-pSidHi))
		buf = binary.AppendVarint(buf, d.tsLo[i]-pTsLo)
		buf = binary.AppendVarint(buf, d.tsHi[i]-pTsHi)
		buf = binary.AppendUvarint(buf, uint64(d.rows[i]))
		buf = binary.AppendUvarint(buf, uint64(d.frame[i]-pFrame))
		buf = binary.AppendUvarint(buf, uint64(d.off[i]))
		buf = binary.AppendUvarint(buf, uint64(d.rawLen[i]))
		pSidLo, pSidHi, pTsLo, pTsHi, pFrame = d.sidLo[i], d.sidHi[i], d.tsLo[i], d.tsHi[i], d.frame[i]
	}
	buf = binary.AppendUvarint(buf, uint64(len(compLens)))
	for _, c := range compLens {
		buf = binary.AppendUvarint(buf, uint64(c))
	}
	return buf
}

// decodeDirectory parses the directory and returns the compressed length of
// every frame, from which the frame offsets follow.
func decodeDirectory(buf []byte, d *partDir) ([]int32, error) {
	n, k := binary.Uvarint(buf)
	if k <= 0 || n > uint64(len(buf))/8 {
		return nil, errCorrupt
	}
	buf = buf[k:]
	*d = partDir{
		n:      int(n),
		sidLo:  make([]uint32, 0, n),
		sidHi:  make([]uint32, 0, n),
		tsLo:   make([]int64, 0, n),
		tsHi:   make([]int64, 0, n),
		rows:   make([]int32, 0, n),
		frame:  make([]int32, 0, n),
		off:    make([]int32, 0, n),
		rawLen: make([]int32, 0, n),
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
			return nil, errCorrupt
		}
		if a > math.MaxUint32-sidLo || b > math.MaxUint32-sidHi || fr > math.MaxInt32-frame || rows == 0 || rows > defaultGroupRows || off > 4*defaultFrameRaw || rl > 4*defaultFrameRaw {
			return nil, errCorrupt
		}
		sidLo += a
		sidHi += b
		tsLo += c
		tsHi += e
		frame += fr
		if sidLo > sidHi || tsLo < 0 || tsHi < tsLo || (i > 0 && sidLo < uint64(d.sidHi[i-1])) {
			return nil, errCorrupt
		}
		d.sidLo = append(d.sidLo, uint32(sidLo))
		d.sidHi = append(d.sidHi, uint32(sidHi))
		d.tsLo = append(d.tsLo, tsLo)
		d.tsHi = append(d.tsHi, tsHi)
		d.rows = append(d.rows, int32(rows))
		d.frame = append(d.frame, int32(frame))
		d.off = append(d.off, int32(off))
		d.rawLen = append(d.rawLen, int32(rl))
	}
	count, k := binary.Uvarint(buf)
	if k <= 0 || count > uint64(len(buf)) {
		return nil, errCorrupt
	}
	buf = buf[k:]
	compLens := make([]int32, 0, count)
	for i := uint64(0); i < count; i++ {
		v, ok := u()
		if !ok || v > math.MaxInt32 {
			return nil, errCorrupt
		}
		compLens = append(compLens, int32(v))
	}
	if len(buf) != 0 {
		return nil, errCorrupt
	}
	return compLens, nil
}
