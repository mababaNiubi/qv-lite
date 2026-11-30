package tsdb

// On-disk layout of a database directory: the table catalog file, the tag
// dictionary file and the segment file names, plus the fixed limits that
// apply to segments and tag codes.

const (
	tableInfoFile   = "table.json"
	metaFile        = "meta.json"
	dataSuffix      = ".tsb"
	dataPath        = "data"
	indexFileSuffix = ".idx"
	indexMagic      = 0x49445801 // "IDX" + version 1
	maxSegmentSize  = 64 * 1024 * 1024
	maxColumnTag    = 255 * 255 * 255 * 255

	tableCacheSlots = 32
)
