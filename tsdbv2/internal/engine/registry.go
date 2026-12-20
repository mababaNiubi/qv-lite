package engine

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/disk"
)

// 本文件实现实例级 CATALOG 与库级 TABLES 共用的追加式 JSON 登记表（namedRegistry）。
//
// 生命周期与限制：
//   - openNamedRegistry 获取文件独占锁（兼作实例锁或库锁）→ 创建文件头或全量回放（截断半截尾记录）；
//   - 运行期仅 DDL（建库 / 建表 / AddFields）会同步追加；
//   - 关闭由持有者直接释放 owner 锁（Store.Close / Database.close）。
//
// 文件格式（所有整数均为小端，校验和均为 CRC32C）：
//
//	CATALOG（实例级，登记数据库）：
//	  [8B 文件头: "QVDB0002"] [记录]...
//
//	TABLES（库级，登记表定义及结构表加字段增量）：
//	  [32B 文件头: "QVTB0002"(8B) | 库ID u32(4B) | 库随机身份 Identity(16B) | 前28B CRC(4B)] [记录]...
//
//	每条记录（CATALOG 与 TABLES 共用）：
//	  [正文长度 u32(4B)] [正文 CRC u32(4B)] [前8B帧头 CRC u32(4B)] [JSON 正文]
//
// 单独校验前 8B 帧头，避免损坏的长度字段伪装成“写了一半的尾记录”而误截后续合法记录。
const (
	catalogHeaderMagic       = "QVDB0002"
	tablesHeaderMagic        = "QVTB0002"
	registryRecordHeaderSize = 12
)

var (
	ErrCatalogName     = errors.New("tsdbv2: invalid catalog name")
	ErrCatalogExists   = errors.New("tsdbv2: catalog name already exists")
	ErrCatalogNotFound = errors.New("tsdbv2: catalog name not found")
)

// catalogDefinition 是写入 CATALOG 或 TABLES 的 JSON 记录体。
// 同一个结构体承载三种记录，未用到的字段通过 omitempty 省略并在回放时校验互斥：
//   - 数据库记录（CATALOG）：ID、Name、Identity（16B）
//   - 建表记录（TABLES）：ID、Name、Kind、Schema(=1)、Precision（仅浮点表）、Partition、Fields（仅结构表）
//   - 加字段增量（TABLES）：ID、Name、Schema（旧版本+1）、Added
type catalogDefinition struct {
	ID        uint32        `json:"id"`
	Name      string        `json:"name"`
	Kind      string        `json:"kind,omitempty"` // 表的逻辑类型；Schema 标识结构修订号
	Schema    uint32        `json:"schema,omitempty"`
	Precision int           `json:"precision,omitempty"`
	Partition time.Duration `json:"partition_ns,omitempty"`
	Identity  []byte        `json:"identity,omitempty"` // 库随机身份，同时写入父 CATALOG 和子 TABLES 文件头
	Fields    []Field       `json:"fields,omitempty"`   // 结构表的初始字段定义
	Added     []Field       `json:"added,omitempty"`    // 结构表 AddFields 的增量字段
}

// namedRegistry 管理 CATALOG 或 TABLES 追加式登记表。
// 该文件同时兼作实例或数据库的独占进程锁，只有 DDL 会向它追加记录。
type namedRegistry struct {
	file    *os.File
	owner   io.Closer
	entries map[string]catalogDefinition
	lastID  uint32
	tables  bool
	failed  error
}

func validCatalogName(name string) bool {
	return name != "" && name != "." && name != ".." && utf8.ValidString(name) && !strings.ContainsAny(name, "/\\\x00")
}

// registryHeader 生成 CATALOG 的 8B 文件头，或绑定父库 ID 与随机身份的 32B TABLES 文件头。
func registryHeader(tables bool, parent *catalogDefinition) []byte {
	if !tables {
		return []byte(catalogHeaderMagic)
	}
	hdr := make([]byte, 0, len(tablesHeaderMagic)+4+len(parent.Identity)+4)
	hdr = append(hdr, tablesHeaderMagic...)
	hdr = binary.LittleEndian.AppendUint32(hdr, parent.ID)
	hdr = append(hdr, parent.Identity...)
	return binary.LittleEndian.AppendUint32(hdr, crc32c(hdr))
}

// encodeRegistryRecord 把一条定义编码为“12B 帧头 + JSON 正文”。
func encodeRegistryRecord(d catalogDefinition) ([]byte, error) {
	body, err := json.Marshal(d)
	if err != nil {
		return nil, err
	}
	if uint64(len(body)) > math.MaxUint32 {
		return nil, ErrCatalogName
	}
	buf := make([]byte, registryRecordHeaderSize+len(body))
	le := binary.LittleEndian
	le.PutUint32(buf[0:4], uint32(len(body)))
	le.PutUint32(buf[4:8], crc32c(body))
	le.PutUint32(buf[8:12], crc32c(buf[0:8])) // 单独保护长度和正文 CRC
	copy(buf[registryRecordHeaderSize:], body)
	return buf, nil
}

// decodeRegistryRecord 从 data 开头解析一条记录，返回消耗字节数。
// 若长度超过剩余字节但帧头 CRC 合法，则视为崩溃留下的半截尾记录（incomplete=true）。
func decodeRegistryRecord(data []byte) (d catalogDefinition, consumed int, incomplete bool, err error) {
	le := binary.LittleEndian
	if crc32c(data[0:8]) != le.Uint32(data[8:12]) {
		return catalogDefinition{}, 0, false, errCorrupt
	}
	bodyLen := uint64(le.Uint32(data[0:4]))
	if bodyLen > uint64(len(data)-registryRecordHeaderSize) {
		return catalogDefinition{}, 0, true, nil
	}
	end := registryRecordHeaderSize + int(bodyLen)
	body := data[registryRecordHeaderSize:end]
	if crc32c(body) != le.Uint32(data[4:8]) || json.Unmarshal(body, &d) != nil || !validCatalogName(d.Name) {
		return catalogDefinition{}, 0, false, errCorrupt
	}
	return d, end, false, nil
}

func openNamedRegistry(dir, name string, create bool, parent *catalogDefinition) (*namedRegistry, error) {
	path := filepath.Join(dir, name)
	flags := os.O_RDWR
	if create {
		flags |= os.O_CREATE | os.O_EXCL
	}
	f, err := os.OpenFile(path, flags, 0644)
	if err != nil {
		return nil, err
	}
	owner, err := lockExclusiveFile(f)
	if err != nil {
		f.Close()
		return nil, &os.PathError{Op: "lock", Path: path, Err: err}
	}
	r := &namedRegistry{file: f, owner: owner, entries: make(map[string]catalogDefinition), tables: name == "TABLES"}
	header := registryHeader(r.tables, parent)
	if create {
		if _, err = f.Write(header); err == nil {
			err = f.Sync()
		}
		if err == nil {
			err = disk.SyncDir(dir)
		}
	} else {
		err = r.read(header)
	}
	if err != nil {
		owner.Close()
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return r, nil
}

func (r *namedRegistry) read(header []byte) error {
	data, err := io.ReadAll(r.file)
	if err != nil {
		return err
	}
	if len(data) < len(header) || !bytes.Equal(data[:len(header)], header) {
		repaired, repairErr := r.repairEmptyCatalogHeader(header, data)
		if repaired || repairErr != nil {
			return repairErr
		}
		return errCorrupt
	}
	pos := len(header)
	for len(data)-pos >= registryRecordHeaderSize {
		d, n, incomplete, decErr := decodeRegistryRecord(data[pos:])
		if decErr != nil {
			return decErr
		}
		if incomplete {
			break
		}
		if err = r.restoreDefinition(d); err != nil {
			return err
		}
		pos += n
	}
	if pos < len(data) {
		// 丢弃末尾未写完的半条记录，避免后续追加紧跟在残骸后面。
		if err = r.file.Truncate(int64(pos)); err != nil {
			return err
		}
		if _, err = r.file.Seek(int64(pos), io.SeekStart); err != nil {
			return err
		}
		return r.file.Sync()
	}
	return nil
}

// repairEmptyCatalogHeader 处理首次创建空 CATALOG 时文件头只写了一半就崩溃的情况。
// 文件头尚未落盘前不可能已发布任何数据库，因此只有目录里仅存在 CATALOG 文件时才安全补齐。
func (r *namedRegistry) repairEmptyCatalogHeader(header, existing []byte) (bool, error) {
	if r.tables || len(existing) >= len(header) || !bytes.HasPrefix(header, existing) {
		return false, nil
	}
	dir := filepath.Dir(r.file.Name())
	entries, err := os.ReadDir(dir)
	if err != nil {
		return false, err
	}
	if len(entries) != 1 || entries[0].Name() != "CATALOG" {
		return false, nil
	}
	if _, err = r.file.Write(header[len(existing):]); err == nil {
		err = r.file.Sync()
	}
	if err == nil {
		err = disk.SyncDir(dir)
	}
	return true, err
}

// allocate 为新库或新表分配递增 ID 并创建子目录。
// 创建中断可能会留下未登记目录，重启后也会跳过已存在的 ID，避免旧数据被新名字误认。
func (r *namedRegistry) allocate(dir, prefix, name string) (catalogDefinition, string, error) {
	if r.failed != nil {
		return catalogDefinition{}, "", r.failed
	}
	if !validCatalogName(name) {
		return catalogDefinition{}, "", ErrCatalogName
	}
	if _, ok := r.entries[name]; ok {
		return catalogDefinition{}, "", ErrCatalogExists
	}
	for r.lastID < math.MaxUint32 {
		r.lastID++
		path := catalogChild(dir, prefix, r.lastID)
		err := os.Mkdir(path, 0755)
		if os.IsExist(err) {
			continue
		}
		if err != nil {
			return catalogDefinition{}, "", err
		}
		return catalogDefinition{ID: r.lastID, Name: name}, path, nil
	}
	return catalogDefinition{}, "", errors.New("tsdbv2: exhausted catalog IDs")
}

func catalogChild(dir, prefix string, id uint32) string {
	return filepath.Join(dir, fmt.Sprintf("%s-%d", prefix, id))
}

// restoreDefinition 按记录类型回放一条已通过校验的定义。
func (r *namedRegistry) restoreDefinition(d catalogDefinition) error {
	old, exists := r.entries[d.Name]
	if len(d.Added) > 0 {
		return r.restoreAddFields(old, exists, d)
	}
	if exists || d.ID <= r.lastID {
		return errCorrupt
	}
	if r.tables {
		return r.restoreTableEntry(d)
	}
	return r.restoreDatabaseEntry(d)
}

func (r *namedRegistry) restoreAddFields(old catalogDefinition, exists bool, d catalogDefinition) error {
	if !r.tables || !exists || old.Kind != string(StructureKind) || old.ID != d.ID ||
		old.Schema == math.MaxUint32 || d.Schema != old.Schema+1 ||
		d.Kind != "" || len(d.Fields) > 0 || d.Precision != 0 || d.Partition != 0 || len(d.Identity) != 0 {
		return errCorrupt
	}
	next, err := extendFields(old.Fields, d.Added, d.Schema)
	if err != nil {
		return err
	}
	old.Fields, old.Schema = next, d.Schema
	r.entries[d.Name] = old
	return nil
}

func (r *namedRegistry) restoreTableEntry(d catalogDefinition) error {
	kind := TableKind(d.Kind)
	_, kindErr := kind.codecKind()
	if kindErr != nil || d.Schema != initialSchemaRevision ||
		d.Precision < 0 || d.Precision > maxManagedPrecision ||
		(kind != FloatKind && d.Precision != 0) || d.Partition <= 0 ||
		len(d.Identity) != 0 || (kind != StructureKind && len(d.Fields) != 0) {
		return fmt.Errorf("unsupported table definition %d (%s)", d.ID, d.Kind)
	}
	if kind == StructureKind {
		fields, err := extendFields(nil, d.Fields, d.Schema)
		if err != nil {
			return err
		}
		d.Fields = fields
	}
	r.entries[d.Name] = d
	r.lastID = d.ID
	return nil
}

func (r *namedRegistry) restoreDatabaseEntry(d catalogDefinition) error {
	if d.Kind != "" || d.Schema != 0 || d.Precision != 0 || d.Partition != 0 || len(d.Identity) != 16 || len(d.Fields) != 0 {
		return errCorrupt
	}
	r.entries[d.Name] = d
	r.lastID = d.ID
	return nil
}

func (r *namedRegistry) publish(d catalogDefinition) error {
	// 发布名称前先确保新建子目录的目录项已经落盘。
	if err := disk.SyncDir(filepath.Dir(r.file.Name())); err != nil {
		r.failed = err
		return err
	}
	if err := r.appendRecord(d); err != nil {
		return err
	}
	r.entries[d.Name] = d
	return nil
}

func (r *namedRegistry) extend(name string, rev uint32, add, merged []Field) error {
	d := r.entries[name]
	if err := r.appendRecord(catalogDefinition{ID: d.ID, Name: name, Schema: rev, Added: add}); err != nil {
		return err
	}
	d.Fields, d.Schema = merged, rev
	r.entries[name] = d
	return nil
}

func (r *namedRegistry) appendRecord(d catalogDefinition) error {
	if r.failed != nil {
		return r.failed
	}
	buf, err := encodeRegistryRecord(d)
	if err != nil {
		return err
	}
	if _, err = r.file.Write(buf); err == nil {
		err = r.file.Sync()
	}
	if err != nil {
		r.failed = err
		return err
	}
	return nil
}
