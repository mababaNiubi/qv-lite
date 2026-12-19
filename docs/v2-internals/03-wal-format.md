# 03 WAL 格式与回收

[上一章：写入路径](02-write-path.md) · [返回索引](README.md) · 下一章：[内存表](04-memtable.md)

V2 有两种 WAL：托管表共享的库级 WAL（`Database.journal`）和独立浮点表的私有 `wal`。两者共用段头、帧序号和 CRC32C 约定，但记录头不同。本章以共享 WAL 为主，最后列出独立表的差异。

相关源码：`shared_wal.go`、`shared_wal_recovery.go`、`wal.go`、`wal_recovery.go`、`db_journal.go`。

## 1. 文件与序号

```text
db-<id>/wal/
  00000000000000000001.wal     ← 文件名 = 段内第一条记录的 LSN，20 位十进制
  00000000000000001234.wal
  HEAD                          ← 回收后新的首段号，两个 16 B 槽
```

- LSN 在**库内**连续递增，一条记录一个 LSN；同一张表的记录可以跳号（中间可能夹着别的表）。
- 段按文件名排序扫描；名字必须是 `walName(seq)` 的规范形式（20 位、`.wal`）。
- `nextSeq` 是“下一条未写记录的 LSN”。写线程追加时从 `log.nextSeq` 起分配，最后一条记录的 LSN = `nextSeq-1`。
- `syncedThrough` 是“最高已成功 fsync 的记录 LSN”；`durableLSN` 是共享 WAL 视角下“文件和数据目录都已持久”的尾部。

## 2. 段头（20 B）

`wal.create`（[wal.go:129](../../tsdbv2/wal.go#L129)）写：

| 偏移 | 长度 | 字段 | 说明 |
|---:|---:|---|---|
| 0 | 4 | magic | `QVW2` |
| 4 | 1 | version | `1` |
| 5 | 1 | flags | 当前为 0 |
| 6 | 2 | reserved | 0 |
| 8 | 8 | first sequence | 本段第一条记录的 LSN，u64 小端 |
| 16 | 4 | CRC32C | 对偏移 `0..15` 计算 |

段头是 20 B；新段在第一次追加前创建，创建后立即写入。空段也可以存在（第一次打开、或回收后刚轮转），恢复时按 `first == nextSeq` 判断是否使用。

## 3. 共享记录（29 B 头 + 载荷）

`sharedWAL.append`（[shared_wal.go:84](../../tsdbv2/shared_wal.go#L84)）为每个 `sharedRecord` 写一帧：

| 偏移 | 长度 | 字段 | 说明 |
|---:|---:|---|---|
| 0 | 4 | `n` | 记录头之后到记录末的字节数，即 `len(frame)-8`；等于 `21 + len(payload)` |
| 4 | 4 | CRC32C | 对偏移 `8` 到记录末计算（类型、LSN、表/模式、反码长度、载荷） |
| 8 | 1 | type | `3`（`sharedFrameType`） |
| 9 | 8 | LSN | 库内连续序号 |
| 17 | 4 | table ID | 表 ID |
| 21 | 4 | schema revision | 本记录使用的表定义修订 |
| 25 | 4 | `^n` | `n` 的按位取反，用于快速发现撕裂/错位 |
| 29 | `n-21` | payload | 见下节 |

记录总长度 = `29 + len(payload)`。校验范围从类型字节开始，**不包括**长度和 CRC 本身；因此长度字段被破坏时，先由 `n != ^n` 或越界检查发现，CRC 负责内容。

一条记录对应一个摄取块（一个 worker 调用 `appendShared` 一次），记录内所有帧属于同一张表、同一模式修订。库写线程可以把多个表的记录拼进一次 `Write`，但每条记录仍有独立头、独立 CRC 和独立 LSN。

## 4. 载荷布局

```text
payload:
  ┌──────────────────────────────────────────────┐
  │ frame 0: u32 length | frame bytes            │
  │ frame 1: u32 length | frame bytes            │
  │ ...                                          │
  ├──────────────────────────────────────────────┤
  │ series declarations（可空）:                 │
  │   u32 sid | u32 nameLen | name bytes         │
  │   ...                                        │
  ├──────────────────────────────────────────────┤
  │ u32 declarations-section length              │
  └──────────────────────────────────────────────┘
```

`finishShared`/`finishScalar`/`appendTextBatch` 写每个帧的 `u32 length`；最后一个 `u32` 是声明区长度。恢复时先读最后一个 `u32` 得到声明区，再把它前面的字节当帧序列（[shared_table.go:177](../../tsdbv2/shared_table.go#L177)）：

```go
end := len(payload) - 4
n := binary.LittleEndian.Uint32(payload[end:])
split := end - int(n)
restoreSharedNames(payload[split:end])   // 先恢复 sid → name
for frames := payload[:split]; ...       // 再解码帧
```

这样做是因为帧里只有 sid，没有名称；必须先建好 `byID` 映射才能回放。声明区放在末尾，使写端可以逐帧追加、最后一次性补长度。

### 4.1 帧长度覆盖什么

- 浮点帧：`finishShared` 写 `u32 length`，后接 `base varint | rows uvarint | flags | ...`。长度 = 列内容字节数，不含这 4 B。
- 标量/文本帧：`finishScalar`/`appendTextBatch` 先写 4 B 占位，再写 `kind u8 | flags u8 | base varint | rows uvarint | sids | times | values`，最后回填长度。
- 在共享载荷内，两种帧都不含 WAL 的 17 B/29 B 记录头，也不含 CRC；CRC 在记录层只算一次。

### 4.2 声明区

每个新 sid 首次出现在 WAL 时写一条：

```text
u32 sid | u32 nameLen | name bytes
```

约束（`appendShared`）：

- 本块触达的 series 按首次追加顺序排列；`sid < nextDeclared` 的已声明项跳过。
- 若 `sid != nextDeclared`，说明准入顺序和 worker 处理顺序不一致，直接失败。
- `nextDeclared` 在写成功后自增；声明区随记录一起持久，所以恢复可以在解码帧前重建映射。

## 5. HEAD（两个 16 B 槽）

`HEAD` 记录回收后的首段号，格式（[shared_wal_recovery.go:35](../../tsdbv2/shared_wal_recovery.go#L35)）：

| 槽内偏移 | 长度 | 字段 |
|---:|---:|---|
| 0 | 4 | `QJH1` |
| 4 | 8 | first segment LSN，u64 |
| 12 | 4 | CRC32C（偏移 0..11） |

- 两个槽交替写：`persistHead` 选择 `(headSlot+1)%2`，`WriteAt` 后 `Sync`，成功后更新 `headSlot`。
- 打开时读取最多 33 B；有效槽中取 `first` 最大者。没有有效槽且文件不足 16 B 时按 `first=1`；文件正好 33 B 或更大则视为损坏。
- 更新顺序是“先同步新首段文件 → 再持久 HEAD → 再删除旧段”，所以 HEAD 之后崩溃最多留下多余旧文件，不会指向已删除的段。

## 6. 轮转与回收

### 6.1 段索引

`sharedSegment` 记录：

```go
type sharedSegment struct {
    first  uint64
    size   int64
    tables map[uint32]sharedSpan // 每张表在本段的最小/最大 LSN
}
```

`blocker(checkpoints)` 返回“在本段有记录且最大 LSN 超过该表检查点”的表；若有多张，返回最早出现的那张。段能否回收，取决于**段内每张表**是否都被自己的检查点覆盖。

### 6.2 回收流程

`sharedWAL.checkpoint(table, through)`（[shared_wal.go:200](../../tsdbv2/shared_wal.go#L200)）：

```text
1. checkpoints[table] = max(old, through)
2. 从最旧段开始，找连续可回收前缀 cut：
     每段的 blocker == 0
3. 若所有段都可回收，且最后一段有记录、大小 >= min(256 KiB, maxSize)：
     轮转活动段，追加一个空段摘要
   否则 cut--（保留活动段，等待下次）
4. 若 cut == 0：返回
5. first = segments[cut].first
6. 同步 segments[cut] 对应的段文件
7. persistHead(first)                 // 先写 HEAD
8. log.truncateBefore(first-1)        // 删除更旧的段文件（已关闭的）
9. 丢弃 segments[:cut]，扣减 retained
```

关键点：

- **只回收连续前缀。** 后面的段即使全部覆盖，只要前面有一段被冷表阻塞，就不能跳过。
- **活动段通常保留。** 所有段都可回收时，只有活动段达到 `min(256 KiB, 段目标)` 才主动轮转；否则 `cut--` 把它留下继续追加，避免每提交一次就换文件。
- **删除失败不使提交失败。** `truncateBefore` 把删不掉的段放进 `undone`，下次重试；数据已经由清单保证。
- 段文件删除前，`syncedThrough`/`durableLSN` 不直接决定；真正的前提是 HEAD 和表检查点已经持久。

### 6.3 预算

`databaseWALLimits`（[db_journal.go:10](../../tsdbv2/db_journal.go#L10)）：

```text
hard    = WALBudgetBytes，未设置时 4 * 64 MiB = 256 MiB
segment = max(1, min(64 MiB, hard/4))
soft    = hard - hard/4          // 默认 75%
```

`retained` 统计“当前保留的段头 + 记录字节”，由 `sharedSegment.size` 累加；`hard` 是**准入阈值**，不是物理上限：

- 已接收但未写出的记录、正在合并的一次多表追加、尚未删除的旧文件，都可能让占用短时超过它。
- 达到 `soft` 时 `flushUnderPressure` 在最早受阻的段里挑一张有未提交记录的表，主动 `Flush`，即使它已经停止写入。
- 达到 `hard` 且仍有阻塞表时，新 `WriteBatch` 在 `admit` 等待；没有阻塞表时放行。

## 7. 崩溃恢复扫描

`openSharedWAL`（[shared_wal_recovery.go:102](../../tsdbv2/shared_wal_recovery.go#L102)）在库打开时执行：

```text
1. readSharedHead → first、slot
2. 列出 *.wal：
     name < walName(first)  → obsolete，稍后删除
     其余必须从 first 开始连续，不能缺号
3. 逐段 scanSegment：
     段头 CRC/magic/version/first seq 校验
     逐记录：类型、n/^n、完整性、CRC、LSN 连续、表存在、schema != 0
     若 LSN > 该表检查点 → replay(record)
     更新 nextSeq、段内 span、latest
4. 最后一段末尾记录长度不足以构成完整记录 → 截断到最后一个完整记录
   最后一段只有段头/0 字节 → 原地重建段头；段头首序号不接续时删除该空段
   CRC、类型、反码长度、LSN、表或 schema 错误 → 即使最后一段也报错
5. 检查每个表 checkpoint < nextSeq（不能超过已验证的日志尾）
6. 打开最后一段追加，dirty = true
```

扫描只看**记录边界**，不解析数据区。只有“长度不足以构成一条完整记录”才算尾部撕裂；一条长度完整但 CRC/格式/序号错误的记录不会被当作尾部丢弃，而是直接失败。

恢复回调由 `Database.openDatabase` 提供（[database.go:85](../../tsdbv2/database.go#L85)）：

```go
def, ok := defs[r.TableID]           // 必须是已登记表
if r.Schema == 0 || r.Schema > def.Schema { error }
t := d.load(def)                     // 首次遇到才打开表
schema := history[{table,rev}]       // 历史修订按需编译并缓存
t.applySharedRecordWithSchema(...)
```

这意味着：

- 冷表在扫描前只读 `MANIFEST` 和 `SERIES` 头得到 watermark；只有存在 `LSN > watermark` 的记录时才真正打开。
- 记录携带的 `Schema` 允许结构表用旧字段布局解码；`atRevision` 从当前字段表截出旧修订（[schema.go:79](../../tsdbv2/schema.go#L79)）。
- 表检查点已覆盖的记录直接跳过，不加载表，也不解码。

## 8. 独立浮点表的私有 WAL

`DB.wal`（[wal.go:34](../../tsdbv2/wal.go#L34)）复用段头、序号和 CRC 约定，但：

| 项目 | 共享 WAL | 独立 WAL |
|---|---|---|
| 记录头 | 29 B：长度/CRC/type/LSN/表/模式/反码长度 | 17 B：长度/CRC/type/LSN |
| type | `3` 共享块 | `1` 旧式 runs；`2` 列式帧 |
| 载荷 | 帧 + 声明 + 声明长度 | 直接是帧内容 |
| 序列名 | 记录内声明 | 写帧前先 `cat.flushPending()`，名字在 SERIES |
| 追加者 | 库写线程合并多表 | worker 直接 `wal.append` |
| 回收 | 库级检查点/HEAD | `truncateBefore(watermark)` 删除已覆盖的关闭段 |
| 同步 | `journal.syncThrough` | `wal.syncAfter(cat.sync)` |

独立表的一帧（`finish`，[frame.go:147](../../tsdbv2/frame.go#L147)）布局：

| 偏移 | 长度 | 字段 |
|---:|---:|---|
| 0 | 4 | 长度 = `len(frame)-8`（覆盖 type+seq+列内容） |
| 4 | 4 | CRC32C（偏移 8..） |
| 8 | 1 | type = 2（列式）或 1（旧式 runs） |
| 9 | 8 | 帧序号（等于其首个/唯一 LSN） |
| 17 | ... | 列内容 |

独立表的 `nextSeq` 从 `MANIFEST.watermark+1` 开始；恢复时只回放 `seq > watermark` 的帧。旧式 type 1 帧仍由 `decodeFramePayload` 读取（[wal.go:57](../../tsdbv2/wal.go#L57)）。

## 9. 字节算例

假设库内已无新序列，一个浮点块有 3 行：

```text
sid = 0,1,1；ts = 1000,1010,1020；值 = 21.25,21.26,21.27；表精度 2 位
```

列内容（`appendColumns`）：

| 字段 | 字节 | 计算 |
|---|---:|---|
| base（1000） | 2 | `varint` ZigZag：2000 → `d0 0f` |
| rows | 1 | `uvarint(3)` = `03` |
| flags | 1 | `colScaled = 2` |
| scale | 1 | `2` |
| sid 差 | 3 | `0,+1,0` → ZigZag `00 02 00` |
| 时间差 | 3 | `0,10,20` → `00 14 28` |
| 缩放值 | 6 | `2125,2126,2127` → `9a 21 9c 21 9e 21` |
| **列内容合计** | **17** | |

加帧长度 4 B = 21 B；无声明区，加声明区长度 4 B = 25 B 载荷。记录 = 29 + 25 = **54 B**。若是新段，再加 20 B 段头；若多表合并写，各记录相加。

如果三行时间相同（`colTimeSame`），时间列整列省略，flags 置上 `colTimeSame` 位，帧少 3 B；如果值都能缩放且没有原始值，位图也省略。

## 10. 常见误区

1. **“一条 WAL 记录 = 一批 API 写入”。** 不成立。记录对应一个摄取块；块内可以包含多次 API 批次，并合并成多个帧（每帧最多把小批并到 256 行）。
2. **“同一张表的 LSN 连续”。** 不成立。LSN 是库级序号，中间可以夹其他表。
3. **“检查点覆盖到 LSN 就能删任意旧段”。** 必须从最旧段起连续满足；冷表会挡住后面所有段。
4. **“HEAD 是可选缓存”。** 它是恢复根；删掉 HEAD 会让系统从 1 开始找段，可能遇到已删除的缺口。
5. **“WAL 里的值和 QVP 里一样”。** 不同：WAL 帧是逐块、按到达顺序的轻量列编码；QVP 是刷出时按 `(sid, ts)` 重排、逐 run 的 QVC 编码。详见第 05、06 章。

下一章进入内存表：为什么 `publishAll` 只改切片长度、读者为什么能在不持锁的情况下读。
