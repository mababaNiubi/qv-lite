package tsdb

import (
	"github.com/mababaNiubi/variant"
)

// Window fusion modes accepted by QueryWindow.
const (
	AvgFusion = iota
	MinFusion
	MaxFusion
)

// ColumnType is the value type a table (or structured column) stores. The
// decoder is chosen per column from it; ColumnTypeUnknown adapts to the type
// of the first value written.
type ColumnType uint8

// Column types, in the order used by the on-disk column encoding.
const (
	ColumnTypeUnknown ColumnType = iota
	ColumnTypeInt
	ColumnTypeFloat
	ColumnTypeString
	ColumnTypeBool
	ColumnTypeJson
	ColumnTypeStructure
)

// ColumnAttribute describes a table, or one column of a structured table.
// FloatPrecision is the decimal places kept for a float column: CreateTable
// turns 0 into 4 and rejects values above 19.
type ColumnAttribute struct {
	Name           string            `json:"name"`
	Desc           string            `json:"desc"`
	Type           ColumnType        `json:"type"`
	FloatPrecision uint8             `json:"float_precision"`
	Structure      []ColumnAttribute `json:"structure"`
}

// TableInfo is a table's definition: a name, an optional description, a
// primary type and, for structured tables, the list of columns.
type TableInfo struct {
	ColumnAttribute `json:"column_attribute"`
}

// TagPoint is a single data point in a batch write.
type TagPoint struct {
	Tag       string
	Timestamp int64
	Value     variant.Variant
}

// Point is one timestamped value: Tms is in nanoseconds and V is the value.
type Point struct {
	// Tms is the point's time in nanoseconds since the Unix epoch.
	Tms int64
	// V is the point's value.
	V variant.Variant
}
