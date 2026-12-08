package engine

import "github.com/mababaNiubi/qv-lite/internal/columncodec"

// These two QVP layout codes describe an engine-owned collection of QVC
// columns. They are never passed to the leaf-column encoder as scalar kinds.
const (
	compoundDynamic   columncodec.Kind = 0x80
	compoundStructure columncodec.Kind = 0x81
	// MaxStructureBytes bounds one normalized structure, including its
	// field IDs, states, lengths, and payload. The frame also carries time,
	// row group indexes and checksums.
	MaxStructureBytes = 2 * defaultFrameRaw
)

func variablePayload(k columncodec.Kind) bool {
	return k == columncodec.String || k == compoundDynamic || k == compoundStructure
}

func payloadLimit(k columncodec.Kind) int {
	switch k {
	case compoundDynamic:
		// A maximum text scalar plus its type and optional uvarint length.
		return MaxTextBytes + 1 + 10
	case compoundStructure:
		return MaxStructureBytes
	default:
		return MaxTextBytes
	}
}
