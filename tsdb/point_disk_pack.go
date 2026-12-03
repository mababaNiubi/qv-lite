package tsdb

import (
	"sync"

	"github.com/mababaNiubi/variant"
)

// Decoder pools reuse per-block decoder state across blocks; every decoder is
// reset by SetBytes before use.
var (
	timeDecoderPool     = sync.Pool{New: func() any { return &TimeDecoder{} }}
	intDecoderPool      = sync.Pool{New: func() any { return &IntegerDecoder{} }}
	floatDecoderPool    = sync.Pool{New: func() any { return &FloatDecoder{} }}
	strDecoderPool      = sync.Pool{New: func() any { return &StringDecoder{} }}
	boolDecoderPool     = sync.Pool{New: func() any { return &BooleanDecoder{} }}
	jsonDecoderPool     = sync.Pool{New: func() any { return &JsonDecoder{} }}
	adaptColDecoderPool = sync.Pool{New: func() any { return &AdaptColumnDecoder{} }}
)

// Segment is one decoded block: its timestamp and value decoders.
type Segment struct {
	timeDecoder  *TimeDecoder
	valueDecoder Decoder
}

// GetAllPointByBytes decodes one block into points.
func GetAllPointByBytes(attribute []ColumnAttribute, compressedTimeData []byte, compressedValueData []byte) ([]Point, error) {
	points := make([]Point, 0, 256)
	var pack = newPointDiskPackAll(attribute)
	defer pack.Reset()
	err := pack.AddSegment(compressedTimeData, compressedValueData)
	if err != nil {
		return points, err
	}
	for pack.Next() {
		tms, value := pack.Read()
		points = append(points, Point{
			Tms: tms,
			V:   value,
		})
	}
	return points, nil
}

// PointDiskPack decodes the timestamp and value payloads of one or more blocks
// into points within [startTime, endTime]. Decoders come from pools, so a pack
// is reset and reused across blocks.
type PointDiskPack struct {
	segments   []Segment
	currentIdx int

	attribute []ColumnAttribute

	// filter enables the [startTime, endTime] check. It is explicit because
	// endTime == 0 is a valid upper bound (epoch); a zero sentinel would leak
	// every positive timestamp of the block.
	filter    bool
	startTime int64
	endTime   int64
}

// NewPointDiskPack returns a pack for the given schema and time window.
func NewPointDiskPack(attribute []ColumnAttribute, startTime int64, endTime int64) *PointDiskPack {
	return &PointDiskPack{
		attribute: attribute,
		filter:    true,
		startTime: startTime,
		endTime:   endTime,
	}
}

// newPointDiskPackAll returns a pack that decodes every point of a block. It is
// used by recovery and by callers that already know the block is in range.
func newPointDiskPackAll(attribute []ColumnAttribute) *PointDiskPack {
	return &PointDiskPack{attribute: attribute}
}

// Reset returns the active decoders to their pools.
func (p *PointDiskPack) Reset() {
	for i := range p.segments {
		seg := &p.segments[i]
		timeDecoderPool.Put(seg.timeDecoder)
		switch d := seg.valueDecoder.(type) {
		case *IntegerDecoder:
			intDecoderPool.Put(d)
		case *FloatDecoder:
			floatDecoderPool.Put(d)
		case *StringDecoder:
			strDecoderPool.Put(d)
		case *BooleanDecoder:
			boolDecoderPool.Put(d)
		case *JsonDecoder:
			jsonDecoderPool.Put(d)
		case *AdaptColumnDecoder:
			adaptColDecoderPool.Put(d)
		}
	}
	p.segments = p.segments[:0]
	p.currentIdx = 0
}

// AddSegment adds a new data segment containing compressed timestamp and value byte streams.
func (p *PointDiskPack) AddSegment(tmsData []byte, valueData []byte) error {
	if len(tmsData) == 0 || len(valueData) == 0 {
		return nil
	}
	var valueDecoder Decoder
	switch valueData[0] {
	case intUncompressed, intCompressedSimple, intCompressedRLE:
		valueDecoder = intDecoderPool.Get().(*IntegerDecoder)
	case jsonCompressed:
		valueDecoder = jsonDecoderPool.Get().(*JsonDecoder)
	case floatCompressedXDMI:
		valueDecoder = floatDecoderPool.Get().(*FloatDecoder)
	case stringCompressedSnappy, stringCompressedDict:
		valueDecoder = strDecoderPool.Get().(*StringDecoder)
	case booleanCompressedRLEFalse, booleanCompressedRLETrue, booleanCompressedBitPacked:
		valueDecoder = boolDecoderPool.Get().(*BooleanDecoder)
	case columnCompressed:
		valueDecoder = NewColumnDecoder(p.attribute)
	case adaptColumnCompressed:
		valueDecoder = adaptColDecoderPool.Get().(*AdaptColumnDecoder)
	default:
		return errorUnknownValueCompressionType(valueData[0])
	}
	valueDecoder.SetBytes(valueData)
	if valueDecoder.Error() != nil {
		return valueDecoder.Error()
	}
	td := timeDecoderPool.Get().(*TimeDecoder)
	td.Init(tmsData)
	p.segments = append(p.segments, Segment{
		timeDecoder:  td,
		valueDecoder: valueDecoder,
	})

	return nil
}

// Next Attempt to read the next timestamp and value, automatically switch to the next shard
func (p *PointDiskPack) Next() bool {
	for p.currentIdx < len(p.segments) {
		seg := &p.segments[p.currentIdx]

		timeOK := seg.timeDecoder.Next()
		valueOK := seg.valueDecoder.Next()

		if !timeOK || !valueOK {
			p.currentIdx++
			continue // The current shard has ended, try the next one
		}

		if p.filter {
			tms := seg.timeDecoder.Read()
			if tms > p.endTime || tms < p.startTime {
				// Next() has already advanced both decoders past this point,
				// but the caller will never Read() it. IntegerDecoder's delta
				// chain updates its accumulator (prev) only inside Read, so a
				// filtered point would desync every later value by one delta
				// (value 0 lost, value 1 duplicated). Consume and discard the
				// value to keep decoder state in lockstep with the time
				// stream. Read is side-effect free for the other decoders.
				seg.valueDecoder.Read()
				continue
			}
		}

		return true
	}

	return false
}

// Read returns the current timestamp and value.
func (p *PointDiskPack) Read() (int64, variant.Variant) {
	seg := &p.segments[p.currentIdx]
	return seg.timeDecoder.Read(), seg.valueDecoder.Read()
}
