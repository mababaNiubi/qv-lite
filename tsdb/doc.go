// Package tsdb is a lightweight time-series storage engine for edge devices.
//
// # Using the engine
//
// Open creates a database at a directory; Close flushes and releases it. The
// default table is created on first use, and a point is written to one table
// under one tag with a nanosecond timestamp:
//
//	db, err := tsdb.Open(tsdb.Config{Path: "./qvLite-data"}, context.Background())
//	if err != nil { ... }
//	defer db.Close()
//	db.Write("", "sensor_temp", tsdb.Now().UnixNano(), variant.New(25.6))
//
// Queries come in three shapes: Query/QueryAll materialize a range (optionally
// aggregated into fixed-size windows), QueryIter streams without materializing,
// and QueryLatest returns one tag's most recent point. A condition may be passed
// to filter points by value.
//
// A write is accepted into memory and becomes visible to queries after the
// writer's visibility barrier; queries and Close wait for the writes accepted
// before them. Close flushes buffered data and releases the files.
//
// # Where the code lives
//
// The engine is one package. Files are grouped by pipeline stage, so a change
// usually touches one group:
//
//	Public API        db.go (DB, Open), config.go (Config), error.go,
//	                  point.go (data model, iterators), condition.go
//	Table             table.go (the table and how it wires its components),
//	                  table_registry.go (tags and columns),
//	                  table_flush.go (flusher: WAL → segments),
//	                  table_retention.go (expired segment eviction),
//	                  table_query.go (query entry, lock, limits),
//	                  query_window.go (window aggregation), column.go
//	Write path        write_batcher.go + write_batcher_buffer.go (sharded
//	                  buffer), wal.go + wal_write.go + wal_readbuffer.go +
//	                  wal_record.go + wal_recover.go (log), table_meta.go
//	                  (tag dictionary)
//	Read path         point_iter.go (two-phase merge, limits, timeouts),
//	                  point_iter_disk.go, point_iter_wal.go, point_pool.go,
//	                  point_disk_pack.go (block decoding)
//	Segment format    segment.go, segment_header.go, segment_list.go,
//	                  segment_reader.go, segment_writer.go, segment_index.go,
//	                  reader_cache.go, layout.go, timestamp_file.go
//	Codecs            segment_compression*.go, bit.go, block_file.go,
//	                  block_compressor.go
//
// # Objects
//
// A table is an orchestrator over components that each own their state. Nothing
// below the table points back at it; dependencies are injected by newSSTable.
//
//	ssTable ── locks      tableLocks{flush, query}: the pair every component shares
//	       ├─ tags       tagRegistry: tag dictionary (*Meta) + one column per code
//	       ├─ batcher    tableBatcher: sharded write buffer; commits through a
//	       │             commitSink the table implements
//	       ├─ flusher    flusher: WAL → segment encoding, async flush goroutine
//	       │             and its error slot; holds wal, segments, tags, retention
//	       ├─ retention  retention: background or inline expired-segment sweeps
//	       ├─ segments   fileSegmentList: segment files, flush transaction,
//	       │             reader cache
//	       └─ walFile    walFile: the log; walTagIndex keeps each tag's last point
//
// The two locks are table-wide: flush serializes flushes, sweeps and column
// creation; query is read by queries and written by the flush commit. Lock
// order is flush before query, never the reverse.
//
// # Reading a code path
//
// A write enters at DB.Write → ssTable.Write → tableBatcher.add, and leaves the
// caller there; the ordered worker in write_batcher.go resolves tags through
// the sink, then calls ssTable.commit, which makes new tag codes durable,
// appends to the WAL and asks the flusher to encode when the WAL is full. A
// read enters at DB.Query/QueryIter → ssTable.Query*, which takes the query
// lock and drives point_iter.go over the segment files and the WAL tail.
//
// # Adding code
//
// A new codec, index detail or file-format field belongs in the segment/codec
// group. A change to when data becomes visible or to flush policy belongs in
// the flusher or the commit path; a change to table lifecycle belongs in
// table.go. A new query shape belongs in point_iter*.go plus a thin entry in
// table_query.go — and its public signature in db.go. Keep the one-direction
// flow: public API → table → write path / read path → segment format → codecs;
// nothing in a lower group may call back into a higher one.
package tsdb
