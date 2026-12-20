package engine

import (
	"encoding/binary"
	"fmt"
	"strings"
	"unsafe"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/columncodec"
	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/memtable"
	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp"
)

const stringHeaderBytes = memtable.TextHeaderBytes

// 本文件处理所有变长载荷表（String、Unknown、Structure）的入队、WAL 帧编码与回放。
// 内存表里的 Row.Word 存的是 wtexts 下标，真正字节放在 append-only 的 texts 切片里。

func (tbl *Table) enqueuePayload(pts []ValuePoint, cutoff int64) error {
	values := make([]string, len(pts))
	schema := tbl.schema.Load()
	var encoder compoundEncoder
	var scratch []byte
	// Account for the resolved queue rows, parallel string headers and their
	// owned bytes when deciding whether unrelated batches may share a block.
	size := int64(len(pts)) * (int64(unsafe.Sizeof(ingestPoint{})) + stringHeaderBytes)
	for i, p := range pts {
		if cutoff > 0 && p.Timestamp < cutoff {
			return ErrExpired
		}
		if p.Timestamp < 0 {
			return ErrNegativeTime
		}
		if uint64(len(p.Tag)) > maxSeriesName {
			return ErrTagTooLong
		}
		var v string
		var err error
		if tbl.kind == columncodec.String {
			v, err = valueText(p.Value)
		} else {
			scratch, err = encoder.pack(schema, p.Value, scratch[:0])
			if err == nil {
				v = string(scratch)
			}
		}
		if err != nil {
			return fmt.Errorf("point %d: %w", i, err)
		}
		values[i] = v
		size += int64(len(v))
	}
	blk, err := tbl.reserveBatch(len(pts), size)
	if err != nil {
		return err
	}
	for i, p := range pts {
		blk.pts = append(blk.pts, ingestPoint{s: tbl.resolveSeries(p.Tag), TS: p.Timestamp})
		// A substring of a caller's large input should retain only its value
		// bytes while queued, in the memtable or kept by an old query.
		v := values[i]
		if tbl.kind == columncodec.String {
			v = strings.Clone(v)
		}
		blk.texts = append(blk.texts, v)
	}
	blk.textBytes += size
	tbl.acceptBatch(blk, len(pts))
	return nil
}

func (tbl *Table) appendPayloadBatch(m *tableBuffer, pts []ingestPoint, values []string) {
	base := m.AppendTexts(values)
	f := &tbl.write.frame
	f.reset(pts[0].TS, len(pts))
	for i, p := range pts {
		m.Append(&p.s.Series, row{TS: p.TS, Word: uint64(base + i)}, !tbl.noBufCache)
		f.addCoordinates(p.s.ID, p.TS)
		f.rows++
	}
	start := len(tbl.write.walBuf)
	buf := f.appendScalarHeader(tbl.write.walBuf, tbl.kind)
	for _, v := range values {
		buf = binary.AppendUvarint(buf, uint64(len(v)))
		buf = append(buf, v...)
		m.Bytes += int64(len(v))
	}
	binary.LittleEndian.PutUint32(buf[start:], uint32(len(buf)-start-4))
	tbl.write.walBuf = buf
	m.Rows += len(pts)
	m.Bytes += 16 * int64(len(pts))
}

func (tbl *Table) replayPayload(frame []byte) error {
	return tbl.replayPayloadFrame(frame, tbl.schema.Load())
}

func (tbl *Table) replayPayloadFrame(frame []byte, schema *tableSchema) error {
	rp, m := tbl.replay, tbl.write.active
	b, err := rp.scratch.readScalarHeader(frame, tbl.kind)
	if err != nil {
		return err
	}
	for i, id := range rp.scratch.sid {
		size, n := binary.Uvarint(b)
		if n <= 0 || size > uint64(qvp.PayloadLimit(tbl.kind)) || size > uint64(len(b)-n) {
			return errCorrupt
		}
		b = b[n:]
		s := rp.byID[id]
		if s == nil {
			return errCorrupt
		}
		var packed string
		if tbl.kind != columncodec.String {
			packed = string(b[:size])
			if _, err := readTableCell(schema, packed, false); err != nil {
				return err
			}
		}
		if ts := rp.scratch.TS[i]; ts >= rp.cutoff {
			// WAL 解码缓冲会复用。先复制正文，再取得内存表中的文本索引。
			if tbl.kind == columncodec.String {
				packed = string(b[:size])
			}
			idx := m.AppendTexts([]string{packed})
			m.Bytes += int64(size)
			m.appendWord(s, ts, uint64(idx))
		}
		b = b[size:]
	}
	if len(b) != 0 {
		return errCorrupt
	}
	// Recovery is single threaded, before any snapshots escape.
	m.FinishTextReplay()
	return nil
}
