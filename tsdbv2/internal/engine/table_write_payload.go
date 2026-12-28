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

// 本文件处理所有变长载荷表（String / Unknown / Structure）的入队、WAL 子帧编码与回放。
//
// 存储表示与关键限制：
//   - 内存表行（memtable.Row）定宽，因此 Row.Word 只存文本池下标，真正字节追加在 memtable.Table 内部的 wtexts/texts 中；
//   - 变长表禁用 WriteBufferBytes（见 table.go），改用 MemtableBytes 限制单个接入块体积（ingestTextLimit）；
//   - String 载荷入队时必须 strings.Clone，防止调用方切片截出的小字符串一直钉死背后巨大的底层缓冲区。
//
// 阅读顺序：入队 enqueuePayload → 写线程构帧 appendPayloadBatch → 恢复回放 replayPayload/replayPayloadFrame。

const stringHeaderBytes = memtable.TextHeaderBytes

// enqueuePayload 在申请队列空间和序列 ID 之前完成整批校验与编码；
// 任一点不合法都直接返回错误，调用方修正后可安全重交整批。
func (tbl *Table) enqueuePayload(pts []ValuePoint, cutoff int64) error {
	values := make([]string, len(pts))
	schema := tbl.schema.Load()
	var encoder compoundEncoder
	var scratch []byte
	// 估算本批在接入队列里占用的全部内存（ingestPoint + 字符串头 + 正文字节），供 needNewIngestBlock 决定是否换块。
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
		// String 可能是调用方大字符串的子串；复制独立副本，避免队列/内存表/旧查询快照长期钉住整块大内存。
		// Unknown/Structure 已通过 string(scratch) 生成独立字节副本。
		v := values[i]
		if tbl.kind == columncodec.String {
			v = strings.Clone(v)
		}
		blk.texts = append(blk.texts, v)
	}
	tbl.acceptBatch(blk, len(pts), size)
	return nil
}

// appendPayloadBatch 由表写线程调用：把一帧变长点写入内存表未发布区，并追加进 walBuf。
// 子帧头与定长标量帧共用（kind + flags + base + rows + sid deltas + time deltas），值区为 [len uvarint | bytes]*。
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
		m.addPayload(int64(len(v)))
	}
	binary.LittleEndian.PutUint32(buf[start:], uint32(len(buf)-start-4))
	tbl.write.walBuf = buf
	m.Rows += len(pts)
	m.Bytes += 16 * int64(len(pts))
}

func (tbl *Table) replayPayload(frame []byte) error {
	return tbl.replayPayloadFrame(frame, tbl.schema.Load())
}

// replayPayloadFrame 回放一条变长子帧。schema 由调用方按记录头里的修订号传入，确保历史结构表记录按当时模式校验。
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
			// Unknown/Structure 即使已过期也要解码校验字节合法性，防止掩盖日志损坏。
			packed = string(b[:size])
			if _, err := readTableCell(schema, packed, false); err != nil {
				return err
			}
		}
		if ts := rp.scratch.TS[i]; ts >= rp.cutoff {
			// WAL 解码缓冲会被下一条记录复用，String 必须先转 string 拷出正文再写入内存表。
			if tbl.kind == columncodec.String {
				packed = string(b[:size])
			}
			idx := m.AppendTexts([]string{packed})
			m.addPayload(int64(size))
			m.appendWord(s, ts, uint64(idx))
		}
		b = b[size:]
	}
	if len(b) != 0 {
		return errCorrupt
	}
	// 恢复阶段单线程执行，此时尚未有任何读快照暴露出去，可直接推进文本读前缀。
	m.FinishTextReplay()
	return nil
}
