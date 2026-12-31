package wire

import "fmt"

// QVS1 full-duplex stream framing over HTTP/2 POST. Every frame has a 16-byte
// header: type (1), version (1), reserved (2), sequence (8, LE), payload size
// (4, LE). Data frames carry one QVB1 batch with strictly increasing sequence
// numbers starting at 1. Ack frames carry the cumulative durable sequence in
// the header and no payload. Error frames terminate the stream after all
// sequences <seq have been persisted and acknowledged via Ack; sequence `seq`
// and every sequence >seq are never appended on this stream. Admission
// rejections carry outcome=rejected at seq (safe to reschedule in order);
// sync/IO failures carry outcome=unknown (unknown batches never replayed).
const (
	StreamMedia     = "application/vnd.qv.stream"
	StreamHeaderLen = 16
	StreamVersion   = 1

	StreamData  byte = 1
	StreamAck   byte = 2
	StreamError byte = 3
	StreamPing  byte = 4
)

var ErrStream = fmt.Errorf("invalid QVS1 stream frame")

// AppendStreamFrame appends one framed message to dst.
func AppendStreamFrame(dst []byte, typ byte, seq uint64, payload []byte) []byte {
	dst = append(dst,
		typ, StreamVersion, 0, 0)
	dst = le.AppendUint64(dst, seq)
	dst = le.AppendUint32(dst, uint32(len(payload)))
	return append(dst, payload...)
}

// ReadStreamHeader validates the 16-byte frame header and returns its fields.
func ReadStreamHeader(hdr []byte) (typ byte, seq uint64, n uint32, err error) {
	if len(hdr) < StreamHeaderLen {
		return 0, 0, 0, ErrStream
	}
	typ = hdr[0]
	if hdr[1] != StreamVersion || hdr[2] != 0 || hdr[3] != 0 {
		return 0, 0, 0, ErrStream
	}
	switch typ {
	case StreamData, StreamAck, StreamError, StreamPing:
	default:
		return 0, 0, 0, ErrStream
	}
	seq = le.Uint64(hdr[4:])
	n = le.Uint32(hdr[12:])
	if typ == StreamData && (n == 0 || n > MaxBytes) {
		return 0, 0, 0, ErrStream
	}
	if typ != StreamData && n > MaxBytes {
		return 0, 0, 0, ErrStream
	}
	if typ == StreamAck && n != 0 {
		return 0, 0, 0, ErrStream
	}
	return typ, seq, n, nil
}
