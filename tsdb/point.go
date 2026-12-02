package tsdb

import (
	"github.com/mababaNiubi/variant"
)

const (
	AvgFusion = iota
	MinFusion
	MaxFusion
)

type ColumnType uint8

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

type TableInfo struct {
	ColumnAttribute `json:"column_attribute"`
}

// TagPoint is a single data point in a batch write.
type TagPoint struct {
	Tag       string
	Timestamp int64
	Value     variant.Variant
}

type Point struct {
	Tms int64
	V   variant.Variant
}
