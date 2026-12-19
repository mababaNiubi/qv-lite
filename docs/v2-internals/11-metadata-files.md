# 11 元数据文件格式

[上一章：恢复与关闭](10-recovery-and-close.md) · [返回索引](README.md) · 下一章：[代码地图](12-code-map.md)

前几章重点在 WAL、内存表和 QVP；本章补齐其余持久文件的字节布局：`CATALOG`、`TABLES`、`SERIES`、`MANIFEST`、`HEAD`。这些文件决定“有哪些库/表/序列、哪些数据区可见、哪些日志可回收”，读代码时经常需要在它们和内存状态之间来回对照。

相关源码：`catalog_registry.go`、`catalog.go`、`manifest.go`、`shared_wal_recovery.go`、`table_metadata.go`。

## 1. 文件与所有者

| 文件 | 所有者 | 记录/结构 | 写入时机 |
|---|---|---|---|
| `CATALOG` | `Store` | 8 B 头 + 追加 JSON 记录 | `CreateDatabase` |
| `TABLES` | `Database` | 32 B 头 + 追加 JSON 记录 | `CreateTable`、`AddFields` |
| `SERIES` | `DB.catalog` | 可选 16 B 头 + 追加二进制记录 | 新 tag 首次写入、提交前同步 |
| `MANIFEST` | `DB.manifest` | 追加二进制记录，无文件头 | 提交、合并、过期、隔离坏区 |
| `HEAD` | 共享 WAL | 两个 16 B 槽 | 回收日志段时 |
| `*.wal` | 共享/独立 WAL | 20 B 段头 + 记录 | 写入时 |
| `*.qvp` | `archiveStore` | QVA1 + QVP2 | 提交/合并时 |

所有多字节整数小端；`uvarint`/`varint` 与 Go `encoding/binary` 一致；CRC 均为 CRC32C。

## 2. CATALOG（根目录）

### 2.1 头

```text
偏移 0  8 B  "QVDB0001"
```

`openNamedRegistry(dir, "CATALOG", create, nil)` 在创建时写入并 `Sync`，然后 `syncDir(root)`。打开时头必须完全匹配；唯一例外是“目录里只有 CATALOG 且内容是头的真前缀”，视为首次创建中断，补写剩余字节并同步。

### 2.2 记录

```text
u32 length | u32 crc(body) | u32 crc(first 8 bytes) | JSON body
```

- `length` 是 JSON body 长度；第二个 CRC 覆盖 body；第三个 CRC 覆盖 `length` 和第一个 CRC，用于区分“完整头但 body 损坏”和“尾部未写完”。
- 每条记录写完后立即 `fsync`；`publish` 之前先 `syncDir` 子目录，保证目录项先于名字持久。
- 尾部的残缺记录（不足 12 B 或长度越界）在打开时截掉；完整记录 CRC/JSON 错误直接失败。

### 2.3 JSON

库记录只使用：

```json
{"id":1,"name":"plant","identity":"<16 字节 base64>"}
```

| 字段 | 含义 |
|---|---|
| `id` | 库 ID，创建时分配，从 1 开始 |
| `name` | 库名，不能为空、`.`、`..`、含 `/` `\` NUL，必须是合法 UTF-8 |
| `identity` | 16 B 随机身份，写入 `TABLES` 头，防止目录被错误复制/顶替 |

其余字段（`kind/schema/precision/partition_ns/fields/added`）在库记录中必须为零；`restoreDefinition` 会校验。重复名称、ID 不递增都算损坏。

## 3. TABLES（库目录）

### 3.1 头（32 B）

```text
0   8 B   "QVTB0001"
8   4 B   parent.ID（u32）
12  16 B  parent.Identity
28  4 B   CRC32C(0..27)
```

`openNamedRegistry` 用父库定义拼出这个头并逐字节比较；库 ID 或身份不匹配会拒绝打开。这保证 `db-<id>/TABLES` 不会被另一个库的目录误用。

### 3.2 记录

与 `CATALOG` 相同的帧：

```text
u32 length | u32 crc(body) | u32 crc(first 8) | JSON body
```

记录有两种：

**初始定义**

```json
{
  "id": 1,
  "name": "temperature",
  "kind": "float",
  "schema": 1,
  "precision": 2,
  "partition_ns": 3600000000000,
  "fields": [...]
}
```

校验（`restoreDefinition`）：

- `id > lastID`，名称不重复；
- `kind` 必须是 `float/int/bool/string/unknown/structure` 之一；
- `schema` 必须等于 `sharedScalarSchema = 1`；
- `precision` 在 `0..19`，且只有 Float 表可以非零；
- `partition_ns > 0`；
- 非 Structure 表不能有 `fields`；
- Structure 表的 `fields` 经 `extendFields(nil, fields, 1)` 校验后保存。

**加字段增量**

```json
{"id":1,"name":"status","schema":2,"added":[{"name":"running","kind":"bool"}]}
```

校验：

- 原表必须存在、是 Structure、ID 相同；
- `schema == old.Schema+1`，不能溢出；
- 记录不能带 `kind/fields/precision/partition/identity`；
- `added` 经 `extendFields(old.Fields, added, newRev)` 合并；现有字段可以只带 `StructureKind` + 新子字段来扩展嵌套结构。

### 3.3 字段编号

`Field` 的 JSON 只写：

```json
{"name":"running","kind":"bool","precision":0,"fields":[...]}
```

- 字段在父对象中的**位置**就是稳定编号：第 1 个字段 ID=1，追加只能加在末尾。
- `introduced` 是未导出字段，不直接落盘；恢复时用记录里的 `schema` 重新标记：本次新增的字段 `introduced=rev`，已有字段保留旧值。
- `tableSchema.atRevision(rev)` 用 `introduced` 截出历史字段列表，供 WAL 回放旧记录。
- `extendFields` 拒绝空名、重复名、循环引用、非法 kind、非 Float 带 precision、非 Structure 带 children。

## 4. SERIES

### 4.1 托管表的头（16 B）

```text
0  4 B  00 00 00 00
4  4 B  "QVS1"          // 合起来 8 B magic
8  4 B  table ID（u32）
12 4 B  CRC32C(0..11)
```

`seriesHeaderOffset` 的判断：

- 前 7 B 等于 `00 00 00 00 Q V S` 且第 8 B 是 `1` → 托管头；
  - `id == 0` → `ErrManagedTable`（托管表不能用独立入口打开）；
  - 头长度不足、表 ID 不符、CRC 错 → `errCorrupt`；
  - 返回偏移 16。
- 没有 magic：
  - `id != 0` 且文件非空 → “缺少托管 SERIES 头”损坏；
  - 否则按独立表格式，从偏移 0 开始。

独立浮点表的 `SERIES` 没有头，直接从记录开始。

### 4.2 记录

```text
u32 length | u32 CRC32C(body) | body
body: u32 sid | name bytes
```

- `length = 4 + len(name)`，包含 sid。
- CRC 覆盖 `sid + name`。
- 托管表额外要求：`length >= 4`、`sid == nextID`（从 0 连续）、名称不重复、清单的 `seriesBytes` 不能落在记录中间。
- 独立表遇到长度越界/CRC 错就停止并截断；托管表直接失败。
- `fileBytes` 是有效前缀长度；`flushPending` 把新增记录写到 OS，`sync` 做 fsync。

### 4.3 与 WAL 的顺序

新 tag 的 SERIES 记录必须先于引用它的 WAL 记录到达 OS：

- 独立表：`drain` 里先 `cat.flushPending()`，再 `wal.append`；
- 托管表：worker 在 `appendShared` 之前没有单独 flush，但 SERIES 记录在 `catalog.create` 时进入 `pending`；提交时 `cat.flushPending + cat.sync` 保证检查点引用的名称持久。WAL 记录本身携带新序列声明，所以恢复不依赖 SERIES 已包含该名称。

## 5. MANIFEST

### 5.1 文件结构

没有文件头或 magic，文件就是若干条记录：

```text
u32 bodyLen | u32 CRC32C(body) | body
```

`readManifestFile` 从偏移 0 顺序读；尾部不足 8 B 或 `bodyLen` 越界视为撕裂，记 `tornAt`。托管表对**完整记录**的 CRC/解码错误直接失败；独立表遇到第一条坏记录停止。

### 5.2 记录体

`manRecord.encode`：

```text
uvarint watermark
uvarint addCount
  uvarint partID | uvarint pid    × addCount
uvarint removeCount
  uvarint partID | uvarint pid    × removeCount
[可选] uvarint expireBefore
[可选] uvarint seriesBytes
```

- `expireBefore` 在 `> 0` 或 `seriesBytes != 0` 时写；`seriesBytes` 在 `!= 0` 时写。
- 解码允许记录在 `removes` 后结束（旧记录没有过期线/序列长度），也允许只多一个字段；`seriesBytes` 必须 `>= 16` 且消费完剩余字节，`expireBefore` 必须 `<= MaxInt64`。
- 重放语义：`adds` 加入 live 集，`removes` 删除；`watermark/seriesBytes/expireBefore` 取所有记录的最大值。
- 合并/过期记录通常只带 `watermark`（保持不变）和 `removes`/`expireBefore`，不写 `seriesBytes`。
- 记录数超过 `manifestRewriteAt = 1024` 时，`openAppend` 把 live 集压成一条记录：写 `MANIFEST.tmp`、fsync、rename、syncDir。

### 5.3 记录类型与字段来源

| 记录来源 | watermark | adds | removes | expireBefore | seriesBytes |
|---|---|---|---|---|---|
| 提交 `publishFlush` | `m.maxSeq` | 本次数据区 | 无 | 无 | `cat.fileBytes` |
| 合并 | 当前 watermark | 合并后数据区（可能空） | 输入数据区 | 无 | 无 |
| 过期 `Expire` | 当前 watermark | 无 | 整分区数据区 | `t` | 无 |
| 隔离坏区 | 当前 watermark | 无 | 损坏数据区 | 无 | 无 |

`watermark` 是“该 LSN 及之前的数据已经包含在数据区里”；恢复用它跳过 WAL 回放。`seriesBytes` 是“清单记录持久时 SERIES 的有效长度”；恢复要求 SERIES 至少这么长。

## 6. HEAD

HEAD 的完整格式和写入顺序见[第 03 章](03-wal-format.md)，这里只列布局：

```text
偏移 0  16 B 槽 0: "QJH1" | first u64 | CRC32C(0..11)
偏移 16 16 B 槽 1: 同上
```

- 两个槽交替写，打开时取有效槽中 `first` 最大者；
- 没有 HEAD 文件时 `first=1`；
- 文件不足 16 B 且没有有效槽 → 按首次创建处理；正好 33 B 或更多 → 损坏；
- HEAD 是恢复根：低于 `first` 的段已不再需要。

## 7. WAL 与 QVP

为避免重复，这里只给入口：

- WAL 段头、共享记录头、载荷、HEAD 写入顺序：第 03 章。
- QVA1/QVP2、目录、帧、行组：第 06 章。
- QVC/QCX1 值列：第 07 章。

## 8. 元数据之间的顺序约束

```text
CATALOG 记录        → 库目录/TABLES 头已持久
TABLES 记录         → 表目录/SERIES/MANIFEST 已存在并同步
SERIES 记录         → 引用它的 WAL 记录（独立表）或清单检查点（托管表）
归档区段            → MANIFEST 记录
MANIFEST 记录       → WAL 检查点/段回收
HEAD                → 旧段删除
```

违反任意一条，恢复都可能看到“名字存在但数据不在”或“数据存在但没人引用”。第 09、10 章分别从提交和恢复两个方向解释这些顺序。

## 9. 不变量

1. `CATALOG`/`TABLES` 的记录只追加；ID 单调、名称唯一。
2. `TABLES` 头绑定父库 ID 和 16 B 身份；不匹配即拒绝打开。
3. SERIES 的 sid 在托管表中从 0 连续，记录按 sid 顺序追加。
4. MANIFEST 的 `watermark`、`seriesBytes`、`expireBefore` 只增不减（取历史最大）。
5. MANIFEST 的 live 集 = `adds` 应用后再应用 `removes` 的结果，与记录顺序无关（同一记录内先加后删）。
6. HEAD 的有效槽只有一个“最新”，另一个是上一次的备份。
7. `CATALOG`/`TABLES` 的完整记录 CRC/JSON 失败会拒绝打开；`MANIFEST` 在托管表上同样拒绝，在独立表上则把坏记录当作日志尾并截断；`SERIES` 在托管表上拒绝，在独立表上截断。只有长度不足以构成记录或长度越界才无条件视为撕裂。

下一章按文件/函数给出代码地图。
