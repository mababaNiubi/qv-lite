package main

import (
	"encoding/binary"
	"fmt"
	"math"

	"github.com/mababaNiubi/qv-lite/tsdb"
	"github.com/mababaNiubi/variant"
)

// Use the current column codecs and BlockFile's independent 64 KiB frames.
// The fixture carries row count and type here, as the segment metadata does.
type baseline struct {
	compressor tsdb.BlockCompressor
	stamp      *tsdb.TimeEncoder
	stampRead  tsdb.TimeDecoder
	value      tsdb.Encoder
	valueRead  tsdb.Decoder
	block      []byte
	decoded    []byte
	output     column
}

func newBaseline(kind columnType, name string, rows int, precision int) *baseline {
	b := &baseline{compressor: tsdb.CompressorByName(name), output: column{kind: kind}}
	switch kind {
	case timestampColumn:
		b.stamp = tsdb.NewTimeEncoder(rows)
	case integerColumn:
		b.value, b.valueRead = tsdb.NewIntegerEncoder(rows), &tsdb.IntegerDecoder{}
	case floatColumn:
		if precision < 0 {
			// The current XDMI writer's zero-value mode skips decimal rounding.
			b.value = &tsdb.ZFloatEncoder{}
		} else {
			b.value = tsdb.NewFloatEncoder(uint8(precision), rows)
		}
		b.valueRead = &tsdb.FloatDecoder{}
	case boolColumn:
		b.value, b.valueRead = tsdb.NewBooleanEncoder(rows), &tsdb.BooleanDecoder{}
	case stringColumn:
		b.value, b.valueRead = tsdb.NewStringEncoder(rows), &tsdb.StringDecoder{}
	}
	return b
}

type fixture struct {
	column
	boxed []variant.Variant
	times []int64 // Optional source timestamps for file probes.
}

func prepare(c column) fixture {
	f := fixture{column: c}
	if c.kind == timestampColumn {
		return f
	}
	f.boxed = make([]variant.Variant, c.rows())
	for i := range f.boxed {
		switch c.kind {
		case integerColumn:
			f.boxed[i] = variant.NewInt64(int64(c.words[i]))
		case floatColumn:
			f.boxed[i] = variant.NewFloat64(math.Float64frombits(c.words[i]))
		case boolColumn:
			f.boxed[i] = variant.NewBool(c.words[i] != 0)
		case stringColumn:
			f.boxed[i] = variant.NewString(c.text[i])
		}
	}
	return f
}

func (b *baseline) encode(f fixture) ([]byte, error) {
	b.block = append(b.block[:0], f.valid...)
	var payload []byte
	var err error
	if b.stamp != nil {
		b.stamp.Reset()
		for i, word := range f.words {
			if f.isValid(i) {
				b.stamp.Write(int64(word))
			}
		}
		payload, err = b.stamp.Bytes()
	} else {
		b.value.Reset()
		for i, value := range f.boxed {
			if f.isValid(i) && !b.value.Write(value) {
				return nil, fmt.Errorf("current encoder rejected row %d", i)
			}
		}
		payload, err = b.value.Bytes()
	}
	if err != nil {
		return nil, err
	}
	for len(payload) > 0 {
		n := min(tsdb.BlockSizeDef, len(payload))
		frame := b.compressor.Encode(payload[:n])
		b.block = binary.LittleEndian.AppendUint32(b.block, uint32(len(frame)))
		b.block = append(b.block, frame...)
		payload = payload[n:]
	}
	return b.block, nil
}

func (b *baseline) decode(block []byte, f fixture) (column, error) {
	b.output = b.output.resize(f.rows())
	b.output.valid = block[:len(f.valid)]
	if f.valid == nil {
		b.output.valid = nil
	}
	b.decoded = b.decoded[:0]
	r := byteReader{b: block[len(f.valid):]}
	for len(r.b) > 0 {
		n := r.take(4)
		if n == nil {
			return column{}, errBlock
		}
		frame := r.take(int(binary.LittleEndian.Uint32(n)))
		if frame == nil {
			return column{}, errBlock
		}
		data, err := b.compressor.Decode(frame)
		if err != nil {
			return column{}, err
		}
		if len(r.b) == 0 && len(b.decoded) == 0 {
			// Match the common case where the column fits in a single frame.
			return b.decodeColumn(data)
		}
		b.decoded = append(b.decoded, data...)
	}
	return b.decodeColumn(b.decoded)
}

func (b *baseline) decodeColumn(data []byte) (column, error) {
	c := b.output
	if b.stamp != nil {
		b.stampRead.Init(data)
		for i := range c.words {
			if !c.isValid(i) {
				continue
			}
			if !b.stampRead.Next() {
				return column{}, fmt.Errorf("timestamp decoder stopped at row %d: %v", i, b.stampRead.Error())
			}
			c.words[i] = uint64(b.stampRead.Read())
		}
		return c, b.stampRead.Error()
	}
	b.valueRead.SetBytes(data)
	for i := 0; i < c.rows(); i++ {
		if !c.isValid(i) {
			continue
		}
		if !b.valueRead.Next() {
			return column{}, fmt.Errorf("value decoder stopped at row %d: %v", i, b.valueRead.Error())
		}
		v := b.valueRead.Read()
		switch c.kind {
		case integerColumn:
			n, _ := v.AsInt64()
			c.words[i] = uint64(n)
		case floatColumn:
			n, _ := v.AsFloat64()
			c.words[i] = math.Float64bits(n)
		case boolColumn:
			yes, _ := v.AsBool()
			c.words[i] = 0
			if yes {
				c.words[i] = 1
			}
		case stringColumn:
			c.text[i] = v.AsString()
		}
	}
	return c, b.valueRead.Error()
}
