package main

import (
	"encoding/binary"

	"github.com/klauspost/compress/fse"
	"github.com/klauspost/compress/zstd"
)

// The experiment compresses one standalone value packet. It has no time
// column, physical framing, index, dependency on a previous packet, or disk API.
const (
	packetPlain byte = iota
	packetZstd
	packetFSE
	packetRun
	packetRoleZstd
	packetSeparate // independently coded pieces, each tagged raw, FSE, RLE or Zstd
)

type valuePacketMethod byte

const (
	defaultZstd valuePacketMethod = iota
	literalZstd
	wholeFSE
	roleZstd
	roleFSE
	modelledRoles
)

var valuePacketMethods = [...]string{"default-zstd", "literal-zstd", "whole-fse", "roles-zstd", "roles-fse", "role-model"}

// One worker owns these reusable buffers. The two Zstd writers are separate
// experimental arms with the same settings, except for all-literal blocks.
type valuePacketCodec struct {
	standard, literal *zstd.Encoder
	reader            *zstd.Decoder
	ansEnc, ansDec    fse.Scratch
	lanes, encoded    valueRoles
	plainLanes        valueRoles
	pooled, work      []byte
}

func newValuePacketCodec() (*valuePacketCodec, error) {
	writer := func(allowAllLiterals bool) (*zstd.Encoder, error) {
		return zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1), zstd.WithWindowSize(1<<20),
			zstd.WithLowerEncoderMem(true), zstd.WithZeroFrames(true), zstd.WithAllLitEntropyCompression(allowAllLiterals))
	}
	var c valuePacketCodec
	var err error
	if c.standard, err = writer(false); err != nil {
		return nil, err
	}
	if c.literal, err = writer(true); err != nil {
		c.standard.Close()
		return nil, err
	}
	c.reader, err = zstd.NewReader(nil, zstd.WithDecoderConcurrency(1), zstd.WithDecoderLowmem(true),
		zstd.WithDecoderMaxMemory(8<<20), zstd.WithDecodeAllCapLimit(true))
	if err != nil {
		c.standard.Close()
		c.literal.Close()
		return nil, err
	}
	return &c, nil
}

func (c *valuePacketCodec) close() {
	c.standard.Close()
	c.literal.Close()
	c.reader.Close()
}

func appendShorterPacket(dst, plain, coded []byte, tag byte) []byte {
	if len(coded) < len(plain) {
		return append(append(dst, tag), coded...)
	}
	return append(append(dst, packetPlain), plain...)
}

// FSE encodes the frequencies of the bytes in its own input. The distribution
// table is carried in 'coded'. Its exact decoded size is stored for validation.
func (c *valuePacketCodec) entropyPiece(dst, plain []byte) ([]byte, error) {
	if len(plain) == 0 {
		return dst, nil
	}
	coded, err := fse.Compress(plain, &c.ansEnc)
	tag := packetFSE
	switch err {
	case nil:
	case fse.ErrUseRLE:
		tag, coded = packetRun, plain[:1]
	case fse.ErrIncompressible:
		return append(append(dst, packetPlain), plain...), nil
	default:
		return nil, err
	}
	var scratch [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(scratch[:], uint64(len(plain)))
	if n+len(coded) >= len(plain) {
		return append(append(dst, packetPlain), plain...), nil
	}
	dst = append(append(dst, tag), scratch[:n]...)
	return append(dst, coded...), nil
}

func (c *valuePacketCodec) encode(dst, raw []byte, rows int, method valuePacketMethod) ([]byte, error) {
	switch method {
	case defaultZstd, literalZstd:
		enc := c.standard
		if method == literalZstd {
			enc = c.literal
		}
		c.work = enc.EncodeAll(raw, c.work[:0])
		return appendShorterPacket(dst, raw, c.work, packetZstd), nil
	case wholeFSE:
		return c.entropyPiece(dst, raw)
	case roleZstd, roleFSE, modelledRoles:
		if err := c.lanes.split(raw, rows); err != nil {
			return nil, err
		}
		if method == roleZstd {
			c.pooled = c.lanes.pack(c.pooled[:0])
			c.work = c.literal.EncodeAll(c.pooled, c.work[:0])
			return appendShorterPacket(dst, raw, c.work, packetRoleZstd), nil
		}
		var models [roleCount]packetByteModel
		if method == modelledRoles {
			var pooled packetByteModel
			var separate bool
			pooled, models, separate = chooseRoleModels(&c.lanes, raw)
			if !separate {
				return c.modelPiece(dst, raw, &pooled)
			}
		}
		for i, lane := range c.lanes {
			var part []byte
			var err error
			if method == modelledRoles {
				part, err = c.modelPiece(c.encoded[i][:0], lane, &models[i])
			} else {
				part, err = c.entropyPiece(c.encoded[i][:0], lane)
			}
			if err != nil {
				return nil, err
			}
			c.encoded[i] = part
		}
		c.pooled = c.encoded.pack(c.pooled[:0])
		return appendShorterPacket(dst, raw, c.pooled, packetSeparate), nil
	default:
		return nil, errBlock
	}
}

func (c *valuePacketCodec) readPiece(dst, b []byte, limit int) ([]byte, error) {
	if len(b) == 0 {
		return dst[:0], nil
	}
	r := byteReader{b: b[1:]}
	switch b[0] {
	case packetZstd:
		return c.reader.DecodeAll(r.b, valueBuffer(dst, limit))
	case packetPlain:
		if len(r.b) <= limit {
			return append(dst[:0], r.b...), nil
		}
	case packetFSE, packetRun:
		n := r.uvarint()
		if r.err != nil || n == 0 || n > uint64(limit) {
			return nil, errBlock
		}
		if b[0] == packetRun {
			if len(r.b) != 1 {
				return nil, errBlock
			}
			dst = valueBuffer(dst, int(n))[:n]
			for i := range dst {
				dst[i] = r.b[0]
			}
			return dst, nil
		}
		c.ansDec.Out = valueBuffer(dst, int(n))
		c.ansDec.DecompressLimit = int(n) + 1
		out, err := fse.Decompress(r.b, &c.ansDec)
		if err == nil && uint64(len(out)) == n {
			return out, nil
		}
	}
	return nil, errBlock
}

func valueBuffer(b []byte, limit int) []byte {
	if cap(b) < limit {
		return make([]byte, 0, limit)
	}
	return b[:0:limit]
}

func (c *valuePacketCodec) decode(dst, b []byte, rows, n int) ([]byte, error) {
	if rows < 1 || rows > maxRows || n < 1 || n > 64*rows+128 || len(b) == 0 {
		return nil, errBlock
	}
	var out []byte
	var err error
	switch b[0] {
	case packetPlain, packetRun, packetFSE:
		out, err = c.readPiece(dst, b, n)
	case packetZstd:
		out, err = c.reader.DecodeAll(b[1:], valueBuffer(dst, n))
	case packetRoleZstd, packetSeparate:
		body := b[1:]
		if b[0] == packetRoleZstd {
			c.pooled, err = c.reader.DecodeAll(body, valueBuffer(c.pooled, n+4*binary.MaxVarintLen64))
			if err != nil {
				return nil, err
			}
			body = c.pooled
		}
		lanes, e := unpackValueRoles(body)
		if e != nil {
			return nil, e
		}
		remaining := n
		for i, lane := range lanes {
			if b[0] == packetSeparate {
				c.plainLanes[i], err = c.readPiece(c.plainLanes[i], lane, remaining)
				if err != nil {
					return nil, err
				}
				lanes[i] = c.plainLanes[i]
			}
			remaining -= len(lanes[i])
			if remaining < 0 {
				return nil, errBlock
			}
		}
		if remaining != 0 {
			return nil, errBlock
		}
		out, err = lanes.restore(rows, valueBuffer(dst, n))
	default:
		return nil, errBlock
	}
	if err != nil || len(out) != n {
		return nil, errBlock
	}
	return out, nil
}
