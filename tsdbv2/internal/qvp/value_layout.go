package qvp

import "github.com/mababaNiubi/qv-lite/tsdbv2/internal/columncodec"

// These two QVP layout codes describe an engine-owned collection of QVC
// columns. They are never passed to the leaf-column encoder as scalar kinds.
const (
	Dynamic   columncodec.Kind = 0x80
	Structure columncodec.Kind = 0x81
	// MaxStructureBytes bounds one normalized structure, including its
	// field IDs, states, lengths, and payload. The frame also carries time,
	// row group indexes and checksums.
	MaxStructureBytes = 2 * FrameTarget
)

func VariablePayload(k columncodec.Kind) bool {
	return k == columncodec.String || k == Dynamic || k == Structure
}

func PayloadLimit(k columncodec.Kind) int {
	switch k {
	case Dynamic:
		// A maximum text scalar plus its type and optional uvarint length.
		return MaxTextBytes + 1 + 10
	case Structure:
		return MaxStructureBytes
	default:
		return MaxTextBytes
	}
}

// MaxStructureDepth preserves the common packed value and schema nesting bound.
const MaxStructureDepth = (10000 - 1) / 2
