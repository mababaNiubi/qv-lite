package tsdb

import (
	"bufio"
	"encoding/binary"
	"io"
	"os"
	"sort"
	"strconv"
	"strings"

	"github.com/mababaNiubi/variant"
)

// ReadByTime returns the points of tag in [startTime, endTime], sorted by time.
// With CloseBuffer it streams the files instead of using the read cache.
func (ws *walFile) ReadByTime(tag tagCode, starTime int64, endTime int64) ([]Point, error) {
	ws.mutex.Lock()
	defer ws.mutex.Unlock()
	if ws.config.CloseBuffer && len(ws.walFiles) > 0 {
		_ = ws.flushPending()
		if ws.writeBuffer != nil {
			_ = ws.writeBuffer.Flush()
		}
	}
	estCap := 512
	if !ws.config.CloseBuffer {
		total := 0
		for i := range ws.walFiles {
			total += ws.walFiles[i].readBuffer.total
		}
		if ws.lastPoints.tagStateCount > 0 {
			perTag := total / ws.lastPoints.tagStateCount
			if perTag > estCap {
				estCap = perTag
			}
		}
	}
	var err error
	entries := make([]Point, 0, estCap)
	for i := range ws.walFiles {
		if !ws.config.CloseBuffer {
			entries = ws.walFiles[i].readBuffer.appendMatching(entries, tag, starTime, endTime)
		} else {
			err = forEachWalFile(ws.walFiles[i].fileName, func(key tagCode, timestamp int64, value variant.Variant, offset int64) bool {
				if key == tag && timestamp >= starTime && timestamp <= endTime {
					entries = append(entries, Point{Tms: timestamp, V: value})
				}
				return true
			})
		}
	}
	if len(entries) > 0 {
		sort.Slice(entries, func(i, j int) bool { return entries[i].Tms < entries[j].Tms })
	}
	return entries, err
}

// GetWalFileTms lists the timestamps (file names) of the WAL files in filePath,
// in ascending order.
func GetWalFileTms(filePath string) ([]int64, error) {
	if err := os.Mkdir(filePath, 0755); err != nil && !os.IsExist(err) {
		return nil, err
	}
	entries, err := os.ReadDir(filePath)
	if err != nil {
		return nil, err
	}
	var walFileTms = make([]int64, 0)
	for _, entry := range entries {
		if !entry.IsDir() && strings.HasSuffix(entry.Name(), ".wal") {
			tsStr := strings.TrimSuffix(entry.Name(), ".wal")
			ts, err := strconv.ParseInt(tsStr, 10, 64)
			if err != nil {
				continue
			}
			walFileTms = append(walFileTms, ts)
		}
	}
	sort.Slice(walFileTms, func(i, j int) bool {
		return walFileTms[i] < walFileTms[j]
	})
	return walFileTms, nil
}

// getAllData reads a WAL file into a read buffer, stopping at the first
// incomplete record.
func getAllData(filePath string, chunkCap int) (*walReadBuffer, int64, error) {
	if len(filePath) == 0 {
		return nil, 0, ErrorFilePathEmpty
	}
	cacheBuffer := newWalReadBuffer(chunkCap)
	offset := int64(0)
	file, err := os.OpenFile(filePath, os.O_RDONLY, 0644)
	if err != nil {
		return nil, offset, err
	}
	defer file.Close()

	reader := bufio.NewReader(file)
	lengthByte := make([]byte, 4)
	var data []byte

	for {
		if _, err = io.ReadFull(reader, lengthByte); err != nil {
			if err == io.EOF {
				// Clean end of file: the caller must not truncate.
				return cacheBuffer, offset, nil
			}
			return cacheBuffer, offset, err
		}
		length := binary.BigEndian.Uint32(lengthByte)
		if length <= 12 {
			// A record always carries at least a key and a timestamp. Treat a
			// short length as the torn tail it can only be, so the caller
			// truncates it instead of accepting it silently.
			return cacheBuffer, offset, ErrorWALDataCorruption
		}

		if int(length) > cap(data) {
			data = make([]byte, length)
		} else {
			data = data[:length]
		}

		if _, err = io.ReadFull(reader, data); err != nil {
			return cacheBuffer, offset, err
		}
		offset += int64(length) + 4

		value, _, err := unmarshalWalValue(data[12:])
		if err != nil {
			return cacheBuffer, offset, err
		}
		cacheBuffer.append(walDataEntry{
			Key:         tagCode(binary.BigEndian.Uint32(data[0:4])),
			Timestamp:   int64(binary.BigEndian.Uint64(data[4:12])),
			EndPosition: offset,
			Value:       value,
		})
	}
}

// forEachWalFile streams a WAL file's records to fc until it returns false.
func forEachWalFile(fileName string, fc func(tag tagCode, timestamp int64, data variant.Variant, offset int64) bool) error {
	file, err := os.OpenFile(fileName, os.O_RDONLY, 0644)
	if err != nil {
		return err
	}
	defer file.Close()

	reader := bufio.NewReader(file)
	lengthByte := make([]byte, 4)
	var data []byte

	offset := int64(0)
	for {
		_, err := io.ReadFull(reader, lengthByte)
		if err != nil {
			if err == io.EOF {
				break
			}
			return err
		}
		length := binary.BigEndian.Uint32(lengthByte)
		if length <= 12 {
			return ErrorWALDataCorruption
		}

		if int(length) > cap(data) {
			data = make([]byte, length)
		} else {
			data = data[:length]
		}

		_, err = io.ReadFull(reader, data)
		if err != nil {
			return err
		}

		offset += 4 + int64(length)
		value, _, err := unmarshalWalValue(data[12:])
		if err != nil {
			return err
		}
		if !fc(tagCode(binary.BigEndian.Uint32(data[0:4])), int64(binary.BigEndian.Uint64(data[4:12])), value, offset) {
			break
		}
	}
	return nil
}

// readWalRecord 读取一条 WAL 记录帧：[4B 总长][4B key][8B ts][值负载]。读取量
// 受 *remaining 字节预算约束（调用方按快照长度初始化），保证不会越界读到并发
// 写者尚未完成的部分记录。成功时返回 key、ts 与负载切片；负载由 *dataBuf
// 复用，仅在下次调用前有效。
// 仅供冷路径使用（collectFile 乱序回退）：热路径 nextFromFile 刻意内联帧循环
// （实测函数调用每记录慢约 3.5ns，见 nextFromFile 注释）。
func readWalRecord(br *bufio.Reader, remaining *int64, dataBuf *[]byte) (tagCode, int64, []byte, error) {
	var lenBuf [4]byte
	if _, err := io.ReadFull(br, lenBuf[:]); err != nil {
		return 0, 0, nil, err
	}
	*remaining -= 4
	length := binary.BigEndian.Uint32(lenBuf[:])
	if length <= 12 {
		return 0, 0, nil, ErrorWALDataCorruption
	}
	if int(length) > cap(*dataBuf) {
		*dataBuf = make([]byte, length)
	}
	data := (*dataBuf)[:length]
	if _, err := io.ReadFull(br, data); err != nil {
		return 0, 0, nil, err
	}
	*remaining -= int64(length)
	key := tagCode(binary.BigEndian.Uint32(data[0:4]))
	ts := int64(binary.BigEndian.Uint64(data[4:12]))
	return key, ts, data[12:], nil
}

// unmarshalWalValue 解码 WAL 值负载（二进制或 JSON 两种格式）。
func unmarshalWalValue(payload []byte) (variant.Variant, int, error) {
	if variant.IsBinaryFormat(payload) {
		return variant.UnmarshalBinary(payload)
	}
	v, err := variant.UnmarshalJSON(payload)
	return v, 0, err
}
