# 02 · 存储底层原语：`disk` / `memtable` / `wal`

[← 端到端四条主流程](01-end-to-end-flows.md) · [返回总目录](README.md) · [值列编码 columncodec →](03-tsdb-columncodec.md)

## 文件清单

| 文件 | 行数 | 一句话职责 | 建议优先级 |
| --- | ---: | --- | --- |
| [tsdb/disk/errors.go](../../tsdb/disk/errors.go) | 6 | 定义共享损坏错误 `ErrCorrupt` | 查字典 |
| [tsdb/disk/checksum.go](../../tsdb/disk/checksum.go) | 13 | Castagnoli CRC32C 计算与流式续算 | 查字典 |
| [tsdb/disk/directory.go](../../tsdb/disk/directory.go) | 21 | 目录项落盘（Windows 直接返回 `nil`） | 顺带看 |
| [tsdb/disk/time_block.go](../../tsdb/disk/time_block.go) | 205 | 时间戳块三种编码、`RunOrder` 与窗口定位 | 必精读 |
| [tsdb/memtable/index.go](../../tsdb/memtable/index.go) | 211 | 连续 SID 前缀直映、分页槽、块分配与首行分离 | 必精读 |
| [tsdb/memtable/table.go](../../tsdb/memtable/table.go) | 393 | 内存表写入、乱序 run 跟踪、无锁读发布与文本池 | 必精读 |
| [tsdb/memtable/budget.go](../../tsdb/memtable/budget.go) | 101 | 固定 2 倍扩容、预算预收结算 `Settle` 与封表退差 `SealBudget` | 必精读 |
| [tsdb/wal/wal_recovery.go](../../tsdb/wal/wal_recovery.go) | 21 | 序列/格式错误定义与 20 位零填充段文件名校验 | 查字典 |
| [tsdb/wal/wal_sync_other.go](../../tsdb/wal/wal_sync_other.go) | 7 | 非 Windows 平台的活动 WAL 刷盘（直接 `writer.Sync()`） | 顺带看 |
| [tsdb/wal/wal_sync_windows.go](../../tsdb/wal/wal_sync_windows.go) | 49 | Windows 下用 `ReOpenFile` 另开独立同步句柄避免与写句柄串行 | 必精读 |
| [tsdb/wal/wal.go](../../tsdb/wal/wal.go) | 150 | `QVW2` 20B 段头、段日志追加、轮转与异步延迟删除 | 必精读 |
| [tsdb/wal/wal_sync.go](../../tsdb/wal/wal_sync.go) | 64 | 快照水位后释放写锁再同步，处理轮转交接的句柄关闭权 | 必精读 |
| [tsdb/wal/shared_wal.go](../../tsdb/wal/shared_wal.go) | 338 | 共享 WAL 29B 帧头、按表跨度追踪、合并刷盘与检查点推进 | 必精读 |
| [tsdb/wal/shared_wal_recovery.go](../../tsdb/wal/shared_wal_recovery.go) | 348 | 双槽 `HEAD`、启动扫描、尾撕裂截断/空段头重写与流式回放 | 必精读 |

> 合计 14 个文件，1927 行。这三个包不依赖 `engine` 或网络层，谁先读懂它们，后面看刷盘、合并、查询都不会在字节和指针上卡壳。

---

## 一、先建立直觉（这层干嘛的、上下游是谁）

你可以把 `disk`、`memtable`、`wal` 当成发动机里的三个机械件，上层的表引擎把它们拼在一起跑写入和查询：

- **`tsdb/disk`**：最底层的公共工具。给所有落盘文件统一用 CRC32C（Castagnoli 多项式）做校验，提供跨平台 `SyncDir`，外加一套紧凑的时间戳块编解码（`time_block.go`）。没有它，WAL 和数据文件各写一套校验和同步逻辑，时间列也会在查询时全量解压白白烧 CPU。
- **`tsdb/memtable`**：单张表的内存蓄水池。所有写入先落到写线程独占的 `wrows` / `wtexts`，等到 WAL 追加成功后，才通过一次 `Publish()` 把可见前缀切给读者。封表时只交换 `*Table` 指针，旧表留在原地给刷盘和正在跑的查询读完。
- **`tsdb/wal`**：整个库所有表**共用**的一条顺序日志。每条记录自带 `tableID` 和 `schemaRev`；不同表各自向 `Shared.Checkpoint` 报水位，只有最老段里所有表都刷盘并持久化 `MANIFEST` 之后，才敢推进 `HEAD` 并删除旧 `.wal` 文件。

举个具体的写入例子：假设表 3（`schemaRev=2`）一次性来了 1000 个点，覆盖 200 个序列，其中 10 个是第一次出现的序列。

1. 上层把数据先塞进 `memtable.Table` 的写线程私有区（`BeginBlock` -> 逐行 `Append` -> `AppendTexts`），同时在帧缓冲前面留出 29 字节空位，编好载荷。
2. 调用 `wal.Shared.AppendFramed(3, 2, frame)` 原地填 29B 帧头和 CRC32C，拿到连续的 `lsn`（比如 `42`），写进当前 `00000000000000000001.wal`。
3. WAL 写成功后，再调用 `memtable.Table.Publish()`。读者这下能同时看到新的行前缀、新的乱序 run 数组和新的文本下标；如果第 2 步失败，第 3 步不执行，那 1000 个点对读者就跟没来过一样。
4. 后台刷盘把封存的旧 `memtable` 编码落盘：时间列走 `disk.AppendTimeBlock`，校验走 `disk.CRC32C`，目录项走 `disk.SyncDir`，最后调 `wal.Shared.Checkpoint(3, 42)` 汇报表 3 的检查点。

```mermaid
flowchart LR
    Engine["表引擎写路径 / 查询 / 刷盘"]
    subgraph Mem["tsdb/memtable"]
        MIndex["index.go 索引与块分配"]
        MTable["table.go 私有区与无锁发布"]
        MBudget["budget.go 预算结算"]
    end
    subgraph Wal["tsdb/wal"]
        SLog["shared_wal.go 共享日志与跨度追踪"]
        SRec["shared_wal_recovery.go HEAD 与回放"]
        Seg["wal.go / wal_sync*.go 段文件与同步"]
    end
    subgraph Disk["tsdb/disk"]
        DTime["time_block.go 时间戳块"]
        DUtil["checksum.go / directory.go / errors.go"]
    end

    Engine -->|"BeginBlock / Append / Publish / Settle"| MTable
    MTable --> MIndex
    MTable --> MBudget
    Engine -->|"AppendFramed / Append / SyncThrough / Checkpoint"| SLog
    Engine -->|"OpenSharedLimited / Replay"| SRec
    SLog --> Seg
    SRec --> Seg
    SLog --> DUtil
    SRec --> DUtil
    Engine -->|"AppendTimeBlock / DecodeTimeWindow"| DTime
    Engine -->|"CRC32C / SyncDir"| DUtil
```

---

## 二、先拆最容易看晕的雷

### 雷 1：`time_block.go` 的三种时间编码和“不解压定位窗口”

`tsdb/disk/time_block.go` 把同一个 run 的时间戳编成一个独立字节块。为了省字节，首时间戳不是直接存绝对值，而是存 `ts[0] - base`（相对组基准，用 ZigZag 有符号 `varint`）。

```text
flag = 0 (timeDeltas，不规则时间差):
+------+-------------+--------------------+----------------------+-----+----------------------+
| 0x00 | n (uvarint) | ts[0]-base (varint)| ts[1]-ts[0] (varint) | ... | ts[n-1]-ts[n-2]      |
+------+-------------+--------------------+----------------------+-----+----------------------+

flag = 1 (timeRLE，恒定步长):
+------+-------------+--------------------+---------------+
| 0x01 | n (uvarint) | ts[0]-base (varint)| step (varint) |
+------+-------------+--------------------+---------------+

flag = 2 (timeSingle，仅 1 行):
+------+--------------------+
| 0x02 | ts[0]-base (varint)|
+------+--------------------+
```

举例：如果 `base = 1700000000`，有 1000 个每秒采集一次的点（`ts[0]=1700000005`, `step=1`），`timeRLE` 整个块只要 `1 + 2 + 1 + 1 = 5` 字节（`0x01` + `uvarint(1000)` 2B + `varint(5)` 1B + `varint(1)` 1B）。

查询 `[start, end]` 窗口时，`DecodeWindow` 只有遇到 `flag == timeRLE` 才会走 O(1) 快速路径：直接用公式算出 `lo` 和 `hi` 下标，只往 `dst` 里填命中的那几行时间戳；如果是 `timeSingle` 或 `timeDeltas`，还是老老实实调用 `DecodeTimeBlock` 整块解出来再 `sort.Search` 二分。

最容易看晕的是 `timeRLE` 的溢出和边界算术（[time_block.go:164-180](../../tsdb/disk/time_block.go#L164-L180)）：

```go
uint64(step) > (uint64(math.MaxInt64)-uint64(first))/uint64(rows-1)
```

为什么全转 `uint64`？假设 `first = -10`、`last = 10`、`rows = 2`，在二补码下 `uint64(math.MaxInt64) - uint64(-10)` 正好等于数学上的 `2^63 + 9`；甚至 `first = MinInt64`、`last = MaxInt64`、`rows = 2` 时，两点之差超过 `MaxInt64`，用 `int64` 存 `step` 是 `-1`，转 `uint64(-1)` 恰好就是 `2^64 - 1`，除法算出的距离依然是对的。

再看 `hi` 和 `lo`：
- `hi = 1 + int((uint64(end)-uint64(first))/uint64(step))`（取 `<= end` 的最大下标再加 1，变成开区间上界）。
- `lo = 1 + int((uint64(start)-uint64(first)-1)/uint64(step))`（减 1 再整除再加 1，等价于 `ceil((start - first) / step)`）。
- 万一 `step == 0` 且 `o == nil`（允许重复时间的独立用法）：此时 `first == last`。要是没在前面 `last < start || first > end` 提前返回，就说明 `start <= first == last <= end`，那么 `end < last` 和 `start > first` 两个 `if` 都是 `false`，根本不会触发除以 0。

### 雷 2：`memtable` 的三层指针把戏（GC 零扫描、读写分离、预算多退少补）

读 `memtable` 前先记住三条不变量，否则看到 `first` / `multi` / `wrows` / `rows` / `overflowReserved` / `overflowAllocated` 会直接绕晕：

**1. 首行与槽位分离（省 GC 扫描）**
`Buffer` 结构体里全是指针（`*Series`、`*[1]Row`、`*multiRows`），大小为 32B；`Row` 只有 `TS int64` 和 `Word uint64`，16B，不含任何指针。`memSeries.alloc` 每次按块同时申请 `[]Buffer` 和 `[][1]Row` 两个**独立底层数组**。单点序列读视图 `View()` 直接返回 `slot.first[:]`，它只指向无指针的 `noscan` 内存块——旧读者借走这一行后，GC 不会扫它，也不会顺着 `Buffer` 保活整张表。

**2. 连续 SID 前缀直映 + 分页槽（`seriesPage`）**
- 只要 `pagedSeries == 0` 且新来的 ID 恰好等于 `base + dense`，就放进连续前缀，查询时 `uint64(id) - uint64(base)` 算偏移，`bits.Len` 直接定位到对应分块（块大小按 `1, 2, 4, 8, ..., chunkSize` 增长）。
- **一旦中间出现过哪怕一次缺口**，`dense` 前缀就永久冻结，以后就算把洞补上了也走 `pages[id/8]` 哈希页表。
- 每个 `seriesPage` 只有 1 个成员时直接存 `single *Buffer`，第 2 个成员撞进同一页（`id/8` 相同）才分配 `*[8]*Buffer`。

**3. 写入、升级、发布与预算结算时序**

| 阶段 | 行数据存放处 | 索引缓存 `Series.cur` | 预算账本（`writeChunkSlots > 0`） |
| --- | --- | --- | --- |
| 第 1 行 | `slot.first[0]`（独立 `[1]Row`） | 不缓存 | `writeAlloc += SlotBytes`（仅新分配块时） |
| 第 2 行（`promote`） | 成块切出 `[4]Row` 切片（`len=1, cap=4`）再 append 第 2 行 | 若 `cache=true`，`s.cur.Store(b)` | `writeAlloc += SmallBytes`（仅新分配块时） |
| 第 3~4 行 | 留在 `[4]Row` 小数组里 | 命中 `s.cur` 跳过查表 | 不增加 |
| 第 5 行（首次溢出） | `appendBudgeted` 2 倍扩成 `cap=8` | 命中 `s.cur` | `overflowReserved += 128`（2×64B），`overflowAllocated += 128`（8×16B） |
| 第 6~8 行 | 留在 `cap=8` 数组里 | 命中 `s.cur` | 每行 `overflowReserved += 64`，`overflowAllocated` 不动 |
| 第 9 行（二次溢出） | 2 倍扩成 `cap=16` | 命中 `s.cur` | `overflowReserved += 64`（累计 384），`overflowAllocated += 256`（累计 384） |
| 首次时间戳回退 | 新建 `runState`，记 `wruns = [n]` | 不变 | `writeAlloc += orderBytes + bufferRunBytes` |
| 回退超过 64 次 | `wruns = nil, wild = true` | 不变 | `orderCapacity` 扣回，`writeAlloc` 不扣 |
| `Publish()` | `b.rows = b.wrows[:n:n]`（三下标锁死 cap） | 不变 | 若 `cap > 4` 且剩余空位 ≤ 本次新增，置 `nearGrowth=true` 计入 `growthBytes` |
| `SealBudget()` | 封存不再写 | `Detach()` 用 CAS 清 `s.cur` | 退回 `overflowReserved - overflowAllocated` |

注意看第 5~9 行的数学巧合（这就是为什么 `budget.go` 的 `bufferOverflowBytes = 4 * rowBytes = 64`）：每行预收 64B，首行多收 64B。到第 `C+1` 行（即将从 `C` 扩成 `2C`）时，累计预收恰好等于 `16 * (8 + 16 + ... + 2C)`，一分不多一分不少覆盖旧读者可能还在引用的**历代所有旧数组**；封表时把多收但没触发下一次翻倍的那截差额退回去。

### 雷 3：WAL 三种持久化二进制格式（全部小端序，CRC32C 校验）

**（1）段文件头（`QVW2`，固定 20B，文件名 `%020d.wal`）**

```text
Offset:  0       4       5       6         8                16          20
        +-------+-------+-------+---------+----------------+-----------+
Field:  |"QVW2" |ver=1  |flags=0|reserved | firstLSN (u64) |  CRC32C   |
        +-------+-------+-------+---------+----------------+-----------+
Bytes:      4       1       1        2            8              4
                                          |<--- CRC 覆盖 [0:16] ------>|
```

**（2）共享 WAL 记录帧头（`SharedFrameHeaderSize = 29B`，其中前 `FrameHeaderSize = 17B` 为通用帧头）**

```text
Offset:  0       4       8       9           17          21           25        29
        +-------+-------+-------+-----------+-----------+------------+---------+-------------+
Field:  | n(u32)|CRC32C |type=3 | lsn (u64) |tableID u32|schemaRev u32| ^n(u32) |   payload   |
        +-------+-------+-------+-----------+-----------+------------+---------+-------------+
Bytes:      4       4       1         8           4            4          4       len = n-21
        |               |<--------------- CRC32C 覆盖 [8:] 直到载荷结束 ------------------->|
        n = 帧总字节数 - 8 = 21 + len(payload)
```

为什么要多写一个 `^n`（按位取反）？因为如果写崩导致帧头半残或字节翻转，`n` 可能变成一个离谱的巨大整数，把后续好记录全当成载荷吞掉；先核对 `n == ^invN` 可以当场拦住损坏头。

**（3）双槽 `HEAD` 文件（固定最多 32B = 16B × 2）**

```text
Slot 0 (Offset 0..15):                   Slot 1 (Offset 16..31):
+-------+----------------+-----------+   +-------+----------------+-----------+
|"QJH1" | firstLSN (u64) |  CRC32C   |   |"QJH1" | firstLSN (u64) |  CRC32C   |
+-------+----------------+-----------+   +-------+----------------+-----------+
    4           8              4             4           8              4
|<--- CRC 覆盖 [0:12] -->|               |<--- CRC 覆盖 [16:28] ->|
```

每次推进回收起点，只 `WriteAt` 写进 `(headSlot + 1) % 2` 那个**非当前槽**并 `Sync`。万一写到一半掉电，另一槽里上一份合法的 `firstLSN` 还在；恢复时两个槽都校验，哪个合法且 `firstLSN` 更大就选哪个。

### 雷 4：WAL 的锁顺序与崩溃恢复精确边界

`Shared` 和内部的 `segmentLog` 一共有 5 把锁，顺序搞反立刻死锁。画成图最清楚：

```mermaid
flowchart TD
    subgraph SharedLocks["Shared 外层锁（不嵌套在 mu 里）"]
        R["Shared.retire（串行化 Checkpoint 回收与 Close）"]
        B["Shared.barrier（合并重叠的 SyncThrough 与 Close）"]
    end
    M["Shared.mu（LSN 分配、段摘要、状态字段）"]
    subgraph LogLocks["segmentLog 内层锁"]
        SM["segmentLog.syncMu（同步、回收、Close）"]
        LM["segmentLog.mu（段列表、当前写句柄 f）"]
    end

    R -->|"先拿 retire，再拿 barrier（仅 Close）"| B
    R -->|"Checkpoint 短暂加锁算 cut 后释放"| M
    R -->|"释放 Shared.mu 后调 log.retire"| SM
    B -->|"SyncThrough 短暂读状态后释放"| M
    B -->|"释放 Shared.mu 后调 log.syncFiles"| SM
    M -->|"Append / rotateLocked / SetSegmentBytes"| LM
    SM -->|"先拿 syncMu，再拿 mu"| LM
```

关键设计点：`Shared.mu` 绝不在调用 `log.syncFiles` 或 `log.retire` 时持有，所以前台 `Append` 只会被极短的内存操作阻塞，**不会被 `fsync` 或 `os.Remove` 挡住**；而轮转时若旧文件正在 `syncFiles` 里刷盘，`rotateLocked` 不关闭旧句柄，等 `syncFiles` 刷完自己关。

再把恢复阶段（`OpenSharedLimited` + `scanSegment`）遇到各种残缺文件的处理行为钉死在一张表里：

| 磁盘异常情况 | 是最后一段吗？ | 代码行为 | 位置 |
| --- | --- | --- | --- |
| `HEAD` 不存在 | — | 返回 `first=1, slot=-1`（新库允许空目录） | [shared_wal_recovery.go:41-43](../../tsdb/wal/shared_wal_recovery.go#L41-L43) |
| `HEAD` 长度 `< 16` 且无完整合法槽 | — | 当作首次建 `HEAD` 中途崩了，回退 `first=1, slot=-1` | [shared_wal_recovery.go:72-74](../../tsdb/wal/shared_wal_recovery.go#L72-L74) |
| `HEAD` 长度 `>= 33` 或（长度 `>= 16` 且两槽全坏） | — | 直接报错 `ErrCorrupt` | [shared_wal_recovery.go:53-55](../../tsdb/wal/shared_wal_recovery.go#L53-L55) |
| 目录无段文件且 `first > 1` | — | 直接报错 `ErrWALSequence` | [shared_wal_recovery.go:147-149](../../tsdb/wal/shared_wal_recovery.go#L147-L149) |
| 段文件号不等于期望的 `nextSeq`（跳号/缺段） | 任意 | 直接报错 `ErrWALSequence` | [shared_wal_recovery.go:154-156](../../tsdb/wal/shared_wal_recovery.go#L154-L156) |
| 段长度 `< 20B`（空文件或残缺段头） | 否（中间段） | 报错 `interior torn WAL segment: ErrCorrupt` | [shared_wal_recovery.go:174-179](../../tsdb/wal/shared_wal_recovery.go#L174-L179) |
| 段长度 `< 20B`（空文件或残缺段头） | 是（最后一段） | 原地 `os.WriteFile` 重写合法 20B 头（保留文件名供 `HEAD` 引用），补记空段，标记 `dirty=true` | [shared_wal_recovery.go:187-199](../../tsdb/wal/shared_wal_recovery.go#L187-L199) |
| 段尾剩余 `1..28B`（不够一个 29B 帧头） | 否 / 是 | 中间段报错 `ErrCorrupt`；最后一段 `os.Truncate` 截断回 `s.size` | [shared_wal_recovery.go:244](../../tsdb/wal/shared_wal_recovery.go#L244) |
| 29B 帧头合法（`type=3`、`n==^invN`），但载荷没写完（`n+8 > 剩余`） | 否 / 是 | 中间段报错 `ErrCorrupt`；最后一段 `os.Truncate` 截断回 `s.size` | [shared_wal_recovery.go:255-257](../../tsdb/wal/shared_wal_recovery.go#L255-L257) |
| 29B 帧头中 `type != 3` | 任意 | **直接报 `ErrUnsupportedWALFormat`（不截断）** | [shared_wal_recovery.go:249-251](../../tsdb/wal/shared_wal_recovery.go#L249-L251) |
| 29B 帧头中 `n != ^invN` 或 `n < 21` | 任意 | **直接报 `ErrCorrupt`（不截断）** | [shared_wal_recovery.go:252-254](../../tsdb/wal/shared_wal_recovery.go#L252-L254) |
| 完整帧的 CRC32C 不匹配 | 任意 | 直接报 `ErrCorrupt` | [shared_wal_recovery.go:289-291](../../tsdb/wal/shared_wal_recovery.go#L289-L291) |
| `checkpoints[t] >= nextSeq`（检查点超前日志尾） | — | 直接报 `ErrWALSequence` | [shared_wal_recovery.go:181-185](../../tsdb/wal/shared_wal_recovery.go#L181-L185) |

---

## 三、逐文件精读

建议按“底层工具 → 内存表 → WAL 日志”的顺序往下读。

### 1. [tsdb/disk/errors.go](../../tsdb/disk/errors.go)（6 行）

只干一件事：导出哨兵错误 `ErrCorrupt = errors.New("tsdbv2: corrupt or truncated data")`（[errors.go:6](../../tsdb/disk/errors.go#L6)）。`disk` 和 `wal` 碰到损坏、截断、格式溢出都用 `errors.Is` 判断它。

### 2. [tsdb/disk/checksum.go](../../tsdb/disk/checksum.go)（13 行）

包级变量 `castagnoli = crc32.MakeTable(crc32.Castagnoli)` 在初始化时建好查找表（[checksum.go:5](../../tsdb/disk/checksum.go#L5)）。
- `CRC32C(data)`（[checksum.go:8](../../tsdb/disk/checksum.go#L8)）：一次性算整段字节的校验值。
- `ExtendCRC32C(sum, data)`（[checksum.go:11-13](../../tsdb/disk/checksum.go#L11-L13)）：给 `wal` 的流式回放用的——先对 29B 帧头从偏移 8 开始算得到 `sum`，再分块喂 payload 进去续算，省得把超大记录整块读进内存。

### 3. [tsdb/disk/directory.go](../../tsdb/disk/directory.go)（21 行）

`SyncDir(path)`（[directory.go:10-21](../../tsdb/disk/directory.go#L10-L21)）：
- `runtime.GOOS == "windows"` 直接 `return nil`。Windows 上新建/改名目录项靠数据文件句柄自身的刷盘保证，Go 也没法像 POSIX 那样 `open` 目录再 `fsync`。
- 其他平台 `os.Open(path)`、`defer f.Close()`、`return f.Sync()`。

### 4. [tsdb/disk/time_block.go](../../tsdb/disk/time_block.go)（205 行）

**谁调它**：刷盘/合并写时间戳列时调 `AppendTimeBlock`；查询读块时调 `DecodeTimeWindow` 或 `(*RunOrder).DecodeWindow`；全量解块调 `DecodeTimeBlock`。

**关键类型与常量**：
- `MaxBlockRows = 1 << 32`（[time_block.go:10](../../tsdb/disk/time_block.go#L10)）：单块行数上限。
- `timeDeltas = 0`、`timeRLE = 1`、`timeSingle = 2`（[time_block.go:14-18](../../tsdb/disk/time_block.go#L14-L18)）。
- `RunOrder`（[time_block.go:140-143](../../tsdb/disk/time_block.go#L140-L143)）：`last int64`、`have bool`。用来跨多个 run 校验时间戳严格递增，换一条序列必须重置。

**核心函数拆解**：
1. `AppendTimeBlock(dst, ts, base)`（[time_block.go:20-49](../../tsdb/disk/time_block.go#L20-L49)）
   - `n == 1`：写 `0x02` + `AppendVarint(ts[0]-base)`。
   - `n >= 2`：先算 `d := ts[1] - ts[0]`，扫一遍 `ts[2:]`。全相等就走 `timeRLE`（`0x01` + `uvarint(n)` + `varint(ts[0]-base)` + `varint(d)`）。
   - 否则走 `timeDeltas`（`0x00` + `uvarint(n)` + `varint(ts[0]-base)` + 逐个 `varint(ts[i]-prev)`）。
2. `DecodeTimeBlock(src, base, rows, dst)`（[time_block.go:51-99](../../tsdb/disk/time_block.go#L51-L99)）
   - 空切片报 `ErrCorrupt`。按 `flag = src[0]` 分发。
   - `timeSingle`：要求 `rows == 1` 且 `binary.Varint` 成功（`k > 0`）。
   - `timeRLE`：调 `readRegular`（[time_block.go:101-118](../../tsdb/disk/time_block.go#L101-L118)）检查 `n >= 2 && n <= MaxBlockRows && n == uint64(rows)`，再 `appendRegular` 循环累加 `first += step`（[time_block.go:119-126](../../tsdb/disk/time_block.go#L119-L126)）。
   - `timeDeltas`：除了校验 `n == uint64(rows)`，多卡了一道 `n > uint64(len(src))`（[time_block.go:78](../../tsdb/disk/time_block.go#L78)）——因为后面至少每行占 1 字节差值，恶意损坏的巨大 `n` 提前被拦住。然后逐行累加 `prev += d` 并输出 `prev + base`。
   - 返回 `(dst, rest, err)`，允许外层缓冲里后面紧跟着别的数据。
3. `DecodeTimeWindow`（[time_block.go:155-157](../../tsdb/disk/time_block.go#L155-L157)）只是用 nil 接收者调 `(*RunOrder)(nil).DecodeWindow(...)`。
4. `(*RunOrder).DecodeWindow(src, base, rows, dst, start, end, lastOnly)`（[time_block.go:159-205](../../tsdb/disk/time_block.go#L159-L205)）
   - **RLE 快路径**（[time_block.go:160-185](../../tsdb/disk/time_block.go#L160-L185)）：调 `readRegular` 后，要求 `len(rest) == 0` 且不溢出（前文雷 1 的 `uint64` 公式）。算出 `last = first + int64(rows-1)*step`。若 `o != nil`，还要求 `step != 0` 且 `o.accept(first, last)` 为真——**注意即使本次查询窗口 `[start, end]` 落在块外面或 `lastOnly == true`，`o.last` 也会更新**，防止跳过空窗口漏掉乱序块。最后算 `lo/hi`，若 `lastOnly && hi > lo` 则 `lo = hi - 1`，只生成 `[lo, hi)` 这段时间戳返回。
   - **通用路径**（[time_block.go:186-204](../../tsdb/disk/time_block.go#L186-L204)）：调用 `DecodeTimeBlock(src, base, rows, dst[:0])`。校验 `len(rest) == 0`、`len(ts) == rows`、`rows >= 1`；`o == nil` 时检查 `slices.IsSorted(ts)`（允许重复），`o != nil` 时检查 `StrictTimes(ts)`（[time_block.go:129-136](../../tsdb/disk/time_block.go#L129-L136)）且 `o.accept(ts[0], ts[rows-1])`。窗口有交集时用 `sort.Search` 找 `>= start` 的 `lo` 和 `> end` 的 `hi`。

**读这里最容易问号脸的代码**：
- `AppendTimeBlock` 没有检查 `len(ts) == 0`（[time_block.go:21-26](../../tsdb/disk/time_block.go#L21-L26)）。如果调用方传空切片进去，`ts[1]` 直接 panic——调用契约默认每个 run 至少 1 行。
- 通用路径返回 `lo, ts[lo:hi], nil`（[time_block.go:204](../../tsdb/disk/time_block.go#L204)）。返回的切片不一定从 `dst[0]` 开始，它可能指在调用方 `dst` 工作区的中间某个位置。
- `readRegular` 没检查 `step` 是否为 0 或负数，因为独立编解码允许重复或非单调；真正卡死严格递增的是 `(*RunOrder).DecodeWindow`。另外 `readRegular` 的 `first` 已加上 `base`，`DecodeTimeBlock` 里 `timeDeltas` 却是在 `prev` 里保留相对值、每次 `append` 时才 `prev + base`——两者等价，但别看花眼。

### 5. [tsdb/memtable/index.go](../../tsdb/memtable/index.go)（211 行）

**谁调它**：被 `table.go` 内部调用，管理单张表内“SID -> `*Buffer`”索引和槽位/小数组的批量分配。

**关键结构体字段表**：

| 结构体 / 字段 | 存什么 | 谁改 / 谁保护 |
| --- | --- | --- |
| `seriesPage.single` | 页内唯一成员的 `*Buffer`（省 64B 指针数组） | `memSeries.add`，写线程在 `Table.mu` 写锁下改 |
| `seriesPage.slots` | 页内有 >=2 个成员时才分配的 `*[8]*Buffer` | 同上 |
| `memSeries.lastID` / `unorderedIDs` | 上次登记的 ID；一旦 `id < lastID` 就置 `true` | `add`；`sorted` 读取判断是否要排序 |
| `memSeries.base` / `dense` | 连续前缀的起始 ID 和当前长度 | 仅在 `pagedSeries == 0` 且紧接着上一个 ID 时 `dense++` |
| `memSeries.fullStart` / `fullIndex` / `chunkSize` | 决定 `at(i)` 从哪一块开始改为定长 `chunkSize` 切分 | 首次 `alloc` 初始化，之后不变 |
| `memSeries.pages` / `pagedSeries` / `pageBytes` | 离散页表（键 `id/8`）、分页序列数、稀疏页预算估值 | `add` 在写锁下改 |
| `memSeries.chunks` / `spare` / `seeds` | 按分配顺序保存的 `[]Buffer` 分块、当前块剩余槽、对应的无指针 `[1]Row` 剩余块 | `alloc` 改（`chunks` 在写锁下挂入，读锁下读） |

**核心函数拆解**：
1. `get(id)`（[index.go:31-46](../../tsdb/memtable/index.go#L31-L46)）
   - 先算 `offset := uint64(id) - uint64(x.base)`，如果 `< uint64(x.dense)`，直接走 `at(int(offset))` 无哈希定位。用 `uint64` 是为了当 `id < x.base` 时下溢成一个巨大的正数，避免 `uint32` 回绕误判。
   - 否则查 `x.pages[id/8]`：有 `slots` 取 `slots[id%8]`；没有则比对 `p.single != nil && p.single.s.ID == id`。
2. `at(i)`（[index.go:50-57](../../tsdb/memtable/index.go#L50-L57)）
   - 前面几块容量是 `1, 2, 4, ..., 2^(fullIndex-1)`，总和 `fullStart = (1<<fullIndex) - 1`。
   - `i < fullStart` 时，`k := bits.Len(uint(i+1)) - 1` 算出块号，`i+1-(1<<k)` 算出块内下标。
   - `i >= fullStart` 时，后面每块大小固定为 `chunkSize`，直接 `chunks[fullIndex + (i-fullStart)/chunkSize][(i-fullStart)%chunkSize]`。
3. `add(b)`（[index.go:60-92](../../tsdb/memtable/index.go#L60-L92)）
   - 维护 `unorderedIDs`。首个成员定下 `x.base = id`。
   - `x.pagedSeries == 0 && uint64(id) == uint64(x.base)+uint64(x.dense)` 时 `x.dense++` 并直接返回。
   - 一旦落入分页路径：`pagedSeries++`，页空则存 `single` 并 `pageBytes += bufferSparseBytes`（96B）；页里已有 `single` 则升级为 `new([8]*Buffer)` 并 `pageBytes += indexPageBytes`（64B）。
4. `sorted(yield)`（[index.go:97-139](../../tsdb/memtable/index.go#L97-L139)）与 `buffers(yield)`（[index.go:141-152](../../tsdb/memtable/index.go#L141-L152)）
   - 全程按递增 ID 插入时（`!x.unorderedIDs`），`chunks` 分配顺序本来就是升序，直接 `buffers(yield)` 零分配遍历（注意最后一块要裁掉 `len(x.spare)` 个未用槽）。
   - 若有乱序插入，只把 `x.pages` 的页号拷出来 `slices.Sort(keys)`。因为分页成员不可能落在 `[base, base+dense)` 区间里，只要第一次遇到 `b.s.ID > x.base`，就把整个连续前缀一次性吐出来；如果所有分页成员都 `< x.base`，循环结束后再调 `emitDense()`。
5. `alloc(m, s)`（[index.go:161-186](../../tsdb/memtable/index.go#L161-L186)）
   - `SmallRows = 4`、`ChunkSlots = 128`（[index.go:158-159](../../tsdb/memtable/index.go#L158-L159)）。
   - `spare` 用完就申请新块。`chunkSize` 默认 128，启用预算时 `min(128, m.writeChunkSlots)`；每次块大小 `n := min(x.dense+x.pagedSeries+1, x.chunkSize)`。
   - 同时分配 `make([]Buffer, n)` 和 `make([][1]Row, n)`，分别推进 `slotCapacity` 和 `writeAlloc`，启用预算时 `x.chunks` 用 `appendBudgeted` 固定 2 倍扩容。
   - 从头部切出一个槽，把 `first` 指向 `&x.seeds[0]`（独立无指针内存），`spare`/`seeds` 各前进一格。
6. `promote(first)`（[index.go:191-211](../../tsdb/memtable/index.go#L191-L211)）
   - 当一个序列写入第 2 行时调用。`spareRows` 用完就一次性按 `n := min(m.promoted+1, ChunkSlots)`（受预算时再 `min(..., m.writeChunkSlots)`）分配 `[]multiRows` 和 `[]Row`（长度 `n*4`）。
   - 用**三下标切片** `m.spareRows[:1:SmallRows]` 把每条序列的小数组 `cap` 严格锁在 4，绝不会串写到邻居序列，把首行 `first` 拷进 `rows[0]` 后挂给 `b.wrows`。

**读这里最容易问号脸的代码**：
- `fullIndex = bits.Len(uint(x.chunkSize - 1))` 在 `chunkSize` 不是 2 的幂时也成立吗（[index.go:168-169](../../tsdb/memtable/index.go#L168-L169)）？算一下 `chunkSize = 5`：`bits.Len(4) = 3`，`fullStart = 7`。第 1/2/3 次分别分 1/2/4 块（累计 7 槽），第 4 次开始 `min(8, 5) = 5`，正好从第 3 块（`fullIndex=3`）以定长 5 切分。若 `chunkSize = 1`，`bits.Len(0) = 0`，`fullStart = 0`，每块都是 1，`at(i)` 直接 `chunks[i][0]`。
- `seriesPage` 从 `single` 升级成 `slots` 时，`pageBytes` 在原本加过 96B（`bufferSparseBytes`）的基础上**又加了** 64B（`indexPageBytes`），合计 160B（[index.go:84-91](../../tsdb/memtable/index.go#L84-L91)）。这不是算重了，代码注释和 `budget.go` 把 96B 当作页目录项估值，64B 是实实在在刚 `new` 出来的指针数组。

### 6. [tsdb/memtable/table.go](../../tsdb/memtable/table.go)（393 行）

**谁调它**：表引擎写线程调 `BeginBlock` / `Append` / `AppendTexts` / `Publish` / `Touched` / `Detach`；启动回放调 `Restore` / `RestoreFloat` / `FinishTextReplay`；查询和刷盘调 `Lookup` / `Texts` / `Series` / `View`；引用管理调 `Retain` / `Release`。

**关键结构体字段表**：

| 结构体 | 关键字段 | 含义与保护方式 |
| --- | --- | --- |
| `Row` | `TS int64`, `Word uint64` | 16B 无指针定宽行。`Word` 可放 `float64` 位、`int64` 位、`bool` 0/1 或 `wtexts` 下标 |
| `Buffer` | `s`, `first`, `multi`, `block`, `filled`, `visible`, `publishedMany` | 地址在本代内存表内不变。写线程独占 `filled` 和升级；读者只在 `visible` 后读 `first`，在 `publishedMany` 后才读 `multi` |
| `multiRows` | `rows` / `wrows`, `order`, `unordered`, `dup`, `wDup`, `nearGrowth`, `probed` | `wrows`/`wDup`/`probed`/`nearGrowth` 归写线程；`rows`/`dup`/`unordered` 在 `Table.mu` 写锁内由 `publishMany` 切换 |
| `runState` | `runs` / `wruns`, `wild` | `wruns` 存每个新递增 run 的起始下标；超过 `MaxRuns=64` 置 `wild=true` 并清掉 `wruns` |
| `Table` | `mu sync.RWMutex`, `bufs memSeries`, `pubTouched`, `wtexts`/`texts`, `Rows`, `Bytes`, `block`, 各类容量与预算字段, `writeChunkSlots`, `writeRefs atomic.Int32`, `writeAlloc`, `writeBytes` | 活动期 `mu` 保护索引、已发布前缀和 `texts`；封表后全只读；`writeRefs` 原子管理引用计数 |
| `Series` | `ID uint32`, `Tag string`, `cur atomic.Pointer[Buffer]` | 稳定序列身份。`cur` 只缓存已经升级到多行（`multi != nil`）的当前代 `Buffer` |

**核心函数拆解**：
1. `multiRows.appendRow(r)`（[table.go:46-88](../../tsdb/memtable/table.go#L46-L88)）——三条分支：
   - **快路径**：还有空余容量，且（还在小数组内 OR 未启用预算）时，直接 `append`。
   - **预算溢出路径**（`len >= 4 && writeChunkSlots > 0`）：每行加 64B `overflowReserved`，恰好 `len == 4`（首行溢出）再多加 64B。调 `appendBudgeted` 强制 2 倍扩容；如果真的发生了扩容，记 `growRows(oldCap, newCap)`，若此前标过 `nearGrowth=true`，顺手从 `growthBytes` 减掉 `oldCap * 16` 并清标记。
   - **默认表 48 行容量档**（`writeChunkSlots == 0`、`cap == 32 || cap == 48`、`序列数 > 64`）：在高基数表里避免 Go 默认 `32 -> 64` 多浪费 16 槽，插入 `32 -> 48 -> 64`。注意这条分支**末尾没有 `return`**，会落到第 86 行执行最后的 `b.wrows = append(b.wrows, r)`。其余情况走普通 `append` 并调 `growRows`。
2. `multiRows.noteBreak(n)`（[table.go:94-120](../../tsdb/memtable/table.go#L94-L120)）与 `appendValue(r)`（[table.go:122-132](../../tsdb/memtable/table.go#L122-L132)）
   - 若 `r.TS < prev`，调 `noteBreak(len(wrows))`：首次回退才 `new runState`（计 `orderBytes=56`）；已有 `MaxRuns`（64）个断点则放弃跟踪，扣减 `orderCapacity`、置 `wruns=nil, wild=true`（不扣 `writeAlloc`）。启用预算时给 `wruns` 每条加 `bufferRunBytes`（16B）并用 `appendBudgeted` 扩容。
   - 若 `r.TS == prev`，置 `wDup = true`。
3. `Buffer.publish()` / `publishMany()`（[table.go:146-173](../../tsdb/memtable/table.go#L146-L173)）
   - 单点只置 `slot.visible = true`，方便编译器内联。
   - 多点把 `slot.publishedMany = true`，清零 `b.probed = 0`；启用预算且 `cap > 4` 且剩余容量 `cap(wrows) - n <= n - len(rows)`（再来同样大的增量就会扩容）时，置 `nearGrowth = true` 并加 `growthBytes += cap * 16`。
   - 用 `b.rows = b.wrows[:n:n]` 和 `o.runs = o.wruns[:len:len]` 锁死已发布前缀，让后续扩容绝不原地改动读者看到的数组。
4. `buffer(s, cache)`（[table.go:255-274](../../tsdb/memtable/table.go#L255-L274)）与 `Append(s, r, cache)`（[table.go:305-320](../../tsdb/memtable/table.go#L305-L320)）
   - `cache=true` 时先原子读 `s.cur.Load()`，校验 `cached != nil && cached.multi.m == m` 直接复用，省掉索引查找。
   - 未命中走 `m.bufs.get(s.ID)`；还是 `nil` 就加写锁 `alloc + add`（并在锁外 `m.Bytes += 96`）；如果存在且 `b.multi != nil`（比如启动回放建出来的多行槽），补写 `s.cur.Store(b)`。
   - `Append` 里判断 `promoting := b.filled && b.multi == nil`，写入升级后若 `promoting && cache` 就把 `b` 写入 `s.cur`。
   - 每个块每条序列靠 `b.block != m.block` 去重，只进一次 `pubTouched`。
5. `BeginBlock()`（[table.go:323-332](../../tsdb/memtable/table.go#L323-L332)）：`m.block++`；`uint32` 回绕到 0 时把所有槽的 `b.block` 归零，再置 `m.block = 1`。然后清空 `m.pubTouched = m.pubTouched[:0]`。
6. `Publish()`（[table.go:235-244](../../tsdb/memtable/table.go#L235-L244)）：持一次 `m.mu.Lock()`，同时切 `m.texts = m.wtexts[:len:len]` 和所有 `pubTouched` 里的 `b.publish()`。
7. `Lookup(sid, locked)`（[table.go:220-231](../../tsdb/memtable/table.go#L220-L231)）与 `View()`（[table.go:346-358](../../tsdb/memtable/table.go#L346-L358)）：活动表传 `locked=true` 加读锁拿到切片快照即可解锁；封存表传 `false` 零锁读取。`View()` 先看 `visible`，再看 `publishedMany`（假则返 `slot.first[:]`），最后看 `unordered`（真则返回 `b.order.runs`）。
8. `Detach()`（[table.go:277-283](../../tsdb/memtable/table.go#L277-L283)）：遍历本表所有槽，凡 `b.multi != nil`，用 `b.s.cur.CompareAndSwap(b, nil)` 摘除缓存——用 CAS 是防止把已经切到下一张新表的 `s.cur` 误清空。
9. `RestoreFloat` / `Restore`（[table.go:286-302](../../tsdb/memtable/table.go#L286-L302)）与 `FinishTextReplay`（[table.go:369](../../tsdb/memtable/table.go#L369)）：单线程启动回放专用，不加锁，写一行立刻 `b.publish()`，并且更新 `m.Rows++`、`m.Bytes += 16`（建槽另加 96）。
10. `Retain()` / `Release()`（[table.go:372-380](../../tsdb/memtable/table.go#L372-L380)）：`writeRefs.Add(1)` / `Add(-1)`，减到 0 时返回 `m.writeBytes` 供上层归还全局写预算；非 0 返回 0。
11. `Allocation()`（[table.go:385-391](../../tsdb/memtable/table.go#L385-L391)）与 `TextCapacityBytes()`（[table.go:393](../../tsdb/memtable/table.go#L393)）：分别返回槽数组容量与 `writeAlloc + overflowReserved`，以及 `cap(wtexts) * 16`。

**读这里最容易问号脸的代码**：
- `cached.multi.m == m`（[table.go:258](../../tsdb/memtable/table.go#L258)）看起来没判 `cached.multi != nil`，其实不会 panic：整个包里只有两处调 `s.cur.Store(b)`（[table.go:271](../../tsdb/memtable/table.go#L271) 和 [table.go:310](../../tsdb/memtable/table.go#L310)），都保证 `b.multi != nil`。单行槽绝不进 `s.cur`。
- 为什么 `Append` 不更新 `m.Rows` 和行字节 `m.Bytes`，而 `Restore` 更新了？因为在线 `Append` 路径里，每行计数和大小统计由上层调用方按批维护，只有创建新槽时 `buffer()` 顺手加了 `m.Bytes += 96`（[table.go:268](../../tsdb/memtable/table.go#L268)）。读的时候别误以为 `m.Rows` 一定会跟着 `Append` 涨。
- 当回退超过 `MaxRuns=64` 次后，读者收到的结果是 `unordered == true` 且 `runs == nil`（[table.go:106-110](../../tsdb/memtable/table.go#L106-L110) 和 [table.go:171](../../tsdb/memtable/table.go#L171)）。上层查表看到 `unordered && len(runs) == 0`，含义就是“乱序太多放弃二分，直接全扫”。

### 7. [tsdb/memtable/budget.go](../../tsdb/memtable/budget.go)（101 行）

**谁调它**：表引擎在启用 `WriteBufferBytes` 预算时，每块写完调 `Settle()` 扣差额，写前检查扩容调 `GrowthHint()` / `CountGrowth()`，封表调 `SealBudget()` 退差额，观测容量调 `CapacityBytes()`。

**64 位平台下的常量算账**（[budget.go:8-26](../../tsdb/memtable/budget.go#L8-L26)）：

| 常量 | 表达式 | 64 位字节数 | 覆盖什么 |
| --- | --- | ---: | --- |
| `SlotBytes` | `Sizeof(Buffer{}) + Sizeof(Row{})` | 32 + 16 = 48 | 1 个槽 + 1 个独立首行 |
| `SmallBytes` | `Sizeof([4]Row{}) + Sizeof(multiRows{})` | 64 + 72 = 136 | 1 个 4 行小数组 + `multiRows` |
| `orderBytes` | `Sizeof(runState{})` | 56 | 乱序跟踪头 |
| `indexPageBytes` | `Sizeof([8]*Buffer{})` | 64 | 页内 2 个成员时分配的指针数组 |
| `bufferChunkBytes` | `4 * Sizeof([]Buffer(nil))` | 96 | 2 倍扩容的 `chunks` 切片头（含旧数组） |
| `bufferRunBytes` | `4 * Sizeof(int32(0))` | 16 | 2 倍扩容的 `wruns`（含旧数组） |
| `bufferTouchedBytes` | `2 * Sizeof(*Buffer)` | 16 | `pubTouched` 扩容预留 |
| `bufferSparseBytes` | 固定值 | 96 | 页目录项估值 |
| `bufferOverflowBytes` | `4 * rowBytes` | 64 | 溢出数组每行预收额 |
| `ReservationPerRow` | `16 + max(48+96+96, 56+16+max(136, 128))` | **256** | 单行最坏同时触发建槽或乱序+扩容 |
| `TextHeaderBytes` | `Sizeof("")` | 16 | 单个 string 头（不含正文） |

**核心函数拆解**：
- `Settle()`（[budget.go:28-36](../../tsdb/memtable/budget.go#L28-L36)）：汇总 `writeAlloc + overflowReserved + pageBytes + len(chunks)*bufferChunkBytes + cap(pubTouched)*8`，返回相对上次 `m.writeBytes` 的增量 `delta` 并更新 `m.writeBytes`。**注意它没把 `TextCapacityBytes()` 算进去**。
- `appendBudgeted[T](items, v)`（[budget.go:40-47](../../tsdb/memtable/budget.go#L40-L47)）：满了就显式 `make(..., len, max(1, 2*cap))` 拷贝后追加，避免 Go 运行时 `growslice` 启发式扩容超过预算模型。
- `growRows(old, next)`（[budget.go:49-59](../../tsdb/memtable/budget.go#L49-L59)）：启用预算时累加 `overflowAllocated += next * 16`（记下历代每一次分配）；但 `overflowCapacity` 只记当前数组容量（`old <= 4` 时归零，不减去小数组，因为小数组单独记在 `smallCapacity` 里）。
- `GrowthHint()` / `CountGrowth(s)`（[budget.go:61-82](../../tsdb/memtable/budget.go#L61-L82)）：前者返回 `m.growthBytes` 给写线程做快速筛选；后者在追加前按行计数 `b.probed++`，只在**第一次跨过剩余容量**那一行（`probed == cap(wrows)-len(wrows)+1`）返回 `cap(wrows) * 16`，避免同一批里反复虚报。
- `SealBudget()`（[budget.go:87-92](../../tsdb/memtable/budget.go#L87-L92)）：封表最后一次 `Settle` 之后调，`refund := overflowReserved - overflowAllocated`，把 `overflowReserved` 压回真实分配值，扣减 `m.writeBytes` 并返回 `refund`。
- `CapacityBytes()`（[budget.go:96-101](../../tsdb/memtable/budget.go#L96-L101)）：仅用于封表观测的结构容量估计，包含了 `TextCapacityBytes()`，不包含旧快照和字符串正文。

**读这里最容易问号脸的代码**：
- `Settle()` 用的是 `len(m.bufs.chunks) * bufferChunkBytes`（[budget.go:31](../../tsdb/memtable/budget.go#L31)），不是 `cap(chunks)`！因为 `bufferChunkBytes` 已经是 `4 * sizeof([]Buffer)`，每多一个元素就预收够覆盖整个 2 倍扩容历史。而 `CapacityBytes()` 用的是 `cap(chunks) * sizeof([]Buffer)`（[budget.go:99](../../tsdb/memtable/budget.go#L99)）。
- 算一笔 `overflowReserved` 的实账：假设一条序列写了 10 行（溢出 6 行，触发 `cap` `4->8->16`）。第 5 行收 `128`，第 6~10 行收 `5*64=320`，`overflowReserved = 448`；实际分配 `8*16 + 16*16 = 384`；若此时封表，`SealBudget()` 退回 `448 - 384 = 64` 字节。

### 8. [tsdb/wal/wal_recovery.go](../../tsdb/wal/wal_recovery.go)（21 行）

定义两个哨兵错误：`ErrWALSequence`（LSN 不连续/重复/检查点超前）和 `ErrUnsupportedWALFormat`（校验合法但版本或帧类型不认识）。以及 `IsSegmentName(name)`（[wal_recovery.go:15-21](../../tsdb/wal/wal_recovery.go#L15-L21)）：不仅要求长度 24 且以 `.wal` 结尾、前 20 位能 `ParseUint`，还要求 `name == SegmentName(seq)`，把 `+0000...` 之类的非规范名字挡掉。

### 9. [tsdb/wal/wal_sync_other.go](../../tsdb/wal/wal_sync_other.go)（7 行）

`//go:build !windows` 分支。`syncActiveWAL(writer)` 只有一行：`return writer.Sync()`（[wal_sync_other.go:7](../../tsdb/wal/wal_sync_other.go#L7)）。

### 10. [tsdb/wal/wal_sync_windows.go](../../tsdb/wal/wal_sync_windows.go)（49 行）

`//go:build windows` 分支。Windows 下直接对写句柄调 `FlushFileBuffers` 或用 `DuplicateHandle`，内核还是会和正在追加写的前台 I/O 在同一个文件对象上串行化。
- `openWALSyncHandle(writer)`（[wal_sync_windows.go:14-36](../../tsdb/wal/wal_sync_windows.go#L14-L36)）：懒加载 `kernel32.dll` 的 `ReOpenFile`（[wal_sync_windows.go:10](../../tsdb/wal/wal_sync_windows.go#L10)），经 `writer.SyscallConn().Control` 拿到原始 `fd`，用 `GENERIC_WRITE` + `READ|WRITE|DELETE` 共享模式重新开一个独立的内核文件对象，包成 `*os.File` 返回。
- `syncActiveWAL(writer)`（[wal_sync_windows.go:38-49](../../tsdb/wal/wal_sync_windows.go#L38-L49)）：优先调独立句柄的 `f.Sync()` 再 `f.Close()`（保留第一个错误）；如果文件系统拒绝 `ReOpenFile`，降级退回 `writer.Sync()`，结果依然可靠。

### 11. [tsdb/wal/wal.go](../../tsdb/wal/wal.go)（150 行）

**关键常量与错误**：`walMagic = "QVW2"`、`walVersion = 1`、`HeaderSize = 20`、`FrameHeaderSize = 17`、`DefaultSegmentBytes = 64 << 20`（64 MiB）、`CoveredRotateSize = 256 << 10`（256 KiB）。错误：`ErrClosed`、`ErrFrameTooLarge`（定义在此，供上层限制帧大小使用，本组 14 个文件里没有返回它）。

**关键结构体 `segmentLog`**（[wal.go:44-57](../../tsdb/wal/wal.go#L44-L57)）：`syncMu` / `mu`、`dir`、`maxSize`、`f`（当前写句柄）、`syncing`（正在刷盘的写句柄）、`size`、`nextSeq`、`syncedThrough`、`segments []walSegment`（最老在前，末尾为活动段）、`undone []walSegment`（删不掉留待重试的段）、`dirty atomic.Bool`。

**核心函数拆解**：
- `Append(frames, lastSeq)`（[wal.go:60-77](../../tsdb/wal/wal.go#L60-L77)）：仅持 `w.mu`。如果 `w.f == nil || w.size >= w.maxSize`，先调 `rotateLocked()`。写入后无论成败都 `w.size += int64(n)`；**只有 `err == nil`** 才更新末尾段 `maxSeq = lastSeq`、`nextSeq = lastSeq + 1`、`dirty.Store(true)`。
- `rotateLocked()`（[wal.go:79-88](../../tsdb/wal/wal.go#L79-L88)）与 `create(seq)`（[wal.go:90-111](../../tsdb/wal/wal.go#L90-L111)）：`O_CREATE|O_EXCL` 创建新段，写入 20B `"QVW2"` 头（失败则关句柄并 `os.Remove`），切 `w.f` 和 `w.size`，往 `w.segments` 追加 `{name: name}`（`maxSeq` 初始为 0）。只有当 `previous != nil && previous != w.syncing` 时才关闭旧句柄；否则把关闭权留给正在 `syncFiles` 里的协程。
- `retire(watermark)`（[wal.go:115-137](../../tsdb/wal/wal.go#L115-L137)）：先 `syncMu` 再 `mu`。扫到 `i < len(w.segments)-1 && w.segments[i].maxSeq <= watermark`（**绝不删除最后一段**）。把 `w.undone` 和 `w.segments[:i]` 合成 `doomed`，`w.segments` 左移，**释放 `mu` 和 `syncMu` 之后**才做 `os.Remove`。忽略 `os.IsNotExist`，删除失败（比如 Windows 上正被占用）的段重新加锁塞回 `w.undone` 下次重试。
- `Close()`（[wal.go:139-150](../../tsdb/wal/wal.go#L139-L150)）：先 `syncMu` 再 `mu`，关闭 `w.f` 并置 `nil`。

**读这里最容易问号脸的代码**：
- 为什么 `retire` 摘出 `doomed` 时写 `append(w.undone, w.segments[:i]...)` 后面紧跟 `w.segments = append(w.segments[:0], w.segments[i:]...)` 不会互相覆盖？如果 `w.undone` 是空切片，`append(nil, ...)` 会新开底层数组；如果非空，`doomed` 写进的是 `w.undone` 的底层数组，都跟 `w.segments` 无关。

### 12. [tsdb/wal/wal_sync.go](../../tsdb/wal/wal_sync.go)（64 行）

- `syncFiles(syncSegments)`（[wal_sync.go:9-44](../../tsdb/wal/wal_sync.go#L9-L44)）：
  1. 全程持 `syncMu`，短暂持 `mu` 拍快照：`current := w.f`、`through := w.nextSeq - 1`、`closed := w.segments[:len(w.segments)-1]`，标记 `w.syncing = current` 后立刻解锁 `mu`。
  2. 锁外执行 `syncSegments(closed, current)`（此时 `Append` 依然能往 `current` 追加，甚至触发轮转）。
  3. 刷完再锁 `mu`，看 `rotated := current != w.f`，清 `w.syncing = nil` 并解锁。如果发生过轮转，负责把 `current.Close()` 掉（保留先发生的错误）。
  4. 无错则锁 `mu` 更新 `w.syncedThrough = through`，并设 `w.dirty.Store(w.nextSeq-1 > through)`。
- `syncSegments(closed, current)`（[wal_sync.go:46-64](../../tsdb/wal/wal_sync.go#L46-L64)）：跳过 `seg.maxSeq <= w.syncedThrough` 的已同步旧段（这里无 `mu` 读 `syncedThrough` 是安全的，因为整个 `syncFiles` 都持着 `syncMu`，只有它改这个字段）；其余旧段 `O_RDWR` 打开 `Sync` 后关闭；最后对活动句柄调 `syncActiveWAL(current)`。

### 13. [tsdb/wal/shared_wal.go](../../tsdb/wal/shared_wal.go)（338 行）

**谁调它**：表引擎写入时调 `AppendFramed`（单表热路径零拷贝）或 `Append`（批量多记录）；刷盘前确保持久调 `Sync` / `SyncThrough` / `DurableThrough`；表检查点落盘后调 `Checkpoint`；背压查询调 `RetainedSize` / `Pressure`；改配置调 `SetSegmentBytes`；停机调 `Close`。

**关键结构体字段表**：

| 结构体 / 字段 | 存什么 | 锁与更新时机 |
| --- | --- | --- |
| `Record` | `TableID`, `Schema`, `LSN`, `Payload`, `Large *io.SectionReader` | `Large` 仅在 `OpenSharedLimited` 超限时由回放回调借用 |
| `sharedSegment` | `first uint64`, `size int64`, `tables map[uint32]sharedSpan` | `track` 记录该表在本段的首尾 LSN；元数据只按“表 × 段”增长 |
| `Shared.checkpoints` / `latest` | 每张表已报告的检查点水位 / 已写入最高 LSN | `mu` 保护 |
| `Shared.retained` | 所有未回收段（含 20B 段头）总字节数 | `atomic.Int64` |
| `Shared.headSlot` | 当前生效的 `HEAD` 槽号（`-1`、`0` 或 `1`） | `retire` 保护 |
| `Shared.buf` | `Append` 复用的拼帧缓冲（超过 1 MiB 不留住） | `mu` 保护 |
| `Shared.err` / `closed` | 粘性错误（一旦失败后续全拒）/ 关闭标记 | `mu` 保护 |
| `Shared.dirEpoch` / `syncedDirEpoch` | 新建段的目录代次 / 已 `SyncDir` 的代次 | `mu` 改 `dirEpoch`；`barrier` 下改 `syncedDirEpoch` |
| `Shared.durableLSN` | 数据与目录项均已落盘的最高 LSN | `atomic.Uint64`，在 `barrier` 下推进 |

**核心函数拆解**：
1. `sharedSegment.track` 与 `blocker`（[shared_wal.go:44-63](../../tsdb/wal/shared_wal.go#L44-L63)）：`track` 只在 `span.first == 0` 时写 `first`，每次更新 `last`。`blocker` 遍历 `s.tables`，挑出所有 `span.last > checkpoints[t]`（本段仍有未检查点记录）的表里 `span.first` 最小（最老）的那个表 ID；全覆盖则返回 `0`。
2. `AppendFramed(tableID, schema, frame)`（[shared_wal.go:112-140](../../tsdb/wal/shared_wal.go#L112-L140)）：调用方已在 `frame` 前面留好 29B。锁 `mu`，校验 `tableID != 0`、`schema != 0`、载荷不超过 `MaxUint32 - 21`（约 4 GiB）、`lsn != MaxUint64`。原地调 `encodeSharedFrameHeader`（[shared_wal.go:99-107](../../tsdb/wal/shared_wal.go#L99-L107)）填头和 CRC。先记下 `newSegment := j.log.f == nil || j.log.size >= j.log.maxSize`，调 `j.log.Append(frame, lsn)`，失败就 `j.err = err` 永久置错。新建段时调 `newSegment(lsn, HeaderSize)`（计入 20B 并 `dirEpoch++`），最后更新 `track`、`latest`、`retained`、`s.size`。
3. `Append(records)`（[shared_wal.go:142-192](../../tsdb/wal/shared_wal.go#L142-L192)）：批量版。检查 `uint64(len(records)) <= MaxUint64 - first` 以及总长不溢出 `math.MaxInt`。复用 `j.buf` 拼好连续帧，写成功后回填每条 `records[i].LSN`。末尾若 `len(buf) <= 1<<20`（1 MiB）保留 `j.buf = buf[:0]`，否则丢掉让 GC 回收超大缓冲。
4. `Pressure()`（[shared_wal.go:196-205](../../tsdb/wal/shared_wal.go#L196-L205)）：从最老段往新扫，返回 `(RetainedSize(), 首个 blocker 表 ID)`；都覆盖则返回 0。
5. `SyncThrough(required)`（[shared_wal.go:218-251](../../tsdb/wal/shared_wal.go#L218-L251)）：锁 `barrier` 合并并发刷盘请求。短暂锁 `mu` 读 `status`、`epoch`、`tail = nextSeq - 1`。若 `required > tail` 报 `ErrWALSequence`。**如果 `required != 0 && required <= durableLSN.Load()` 直接短路返回 `nil`**（前面等锁的协程刷完刚好覆盖了自己）。脏或 `epoch != syncedDirEpoch` 时依次调 `syncFiles` 和 `disk.SyncDir`；成功后只存开头捕获的那个 `tail` 到 `durableLSN`。
6. `Checkpoint(table, through)`（[shared_wal.go:255-315](../../tsdb/wal/shared_wal.go#L255-L315)）：锁 `retire`，短暂锁 `mu`。检查 `table != 0 && through <= j.latest[table]`。单调推进 `checkpoints[table] = max(old, through)`。算出从头开始连续 `blocker == 0` 的段数 `cut`。
   - 如果连当前活动段都全部覆盖了（`cut == len(j.segments)`）：只有当活动段非空且 `active.size >= min(CoveredRotateSize(256KiB), maxSize)` 时，才立刻轮转并建空段，把旧活动段也一起回收；否则 `cut--` 留着活动段。
   - 若 `cut == 0` 直接解锁返回。否则取新头段起点 `first := j.segments[cut].first`，**释放 `mu` 后**严格按三步落盘：
     1. `j.syncHeadSegment(first)`（新头段 `Sync` + `SyncDir`）
     2. `j.persistHead(first)`（写非当前 `HEAD` 槽 + `Sync`；若首次建文件再 `SyncDir`）
     3. `j.log.retire(first - 1)`（删旧段）
   - 重新锁 `mu`：出错则 `j.err = err`；成功则扣减 `j.retained`，调 `clear(j.segments[:cut])` 释放 map 引用，左移 `j.segments`。
7. `Close()`（[shared_wal.go:317-329](../../tsdb/wal/shared_wal.go#L317-L329)）：依次拿 `retire`、`barrier`、`mu`，置 `closed = true` 并调 `j.log.Close()`。
8. `SetSegmentBytes(n)`（[shared_wal.go:332-338](../../tsdb/wal/shared_wal.go#L332-L338)）：锁 `mu` 再锁 `log.mu` 改 `maxSize`，下次追加生效。

**读这里最容易问号脸的代码**：
- `SyncThrough` 结尾为什么存的是开头捕获的 `tail`，而不是刷盘后的 `j.log.nextSeq - 1`（[shared_wal.go:248](../../tsdb/wal/shared_wal.go#L248)）？因为锁外刷盘期间可能又追加并轮转了新段，新段的目录项还没 `SyncDir`；只能声明开头确认过 `epoch` 的那个 `tail` 是真正耐久的。
- `SyncThrough` 里 `j.log.Append` 失败会永久置 `j.err`（[shared_wal.go:128](../../tsdb/wal/shared_wal.go#L128)），`SyncThrough` 或 `Checkpoint` 失败也会永久置 `j.err`。这意味着 WAL 一旦遇到 I/O 错误就会进入“只读拒绝”状态，不会继续冒险往下写。
- 为什么新库空跑一次 `Sync()` 不会出错？`nextSeq` 初始为 1，`tail = 0`，`dirty = false`，`epoch == syncedDirEpoch == 0`，直接跳过 I/O 把 `durableLSN` 写成 0。

### 14. [tsdb/wal/shared_wal_recovery.go](../../tsdb/wal/shared_wal_recovery.go)（348 行）

**关键函数拆解**：
1. `syncHeadSegment(first)`（[shared_wal_recovery.go:24-37](../../tsdb/wal/shared_wal_recovery.go#L24-L37)）：`O_RDWR` 打开新头段 `Sync` 后关句柄，再 `disk.SyncDir`。
2. `readSharedHead(dir)`（[shared_wal_recovery.go:39-76](../../tsdb/wal/shared_wal_recovery.go#L39-L76)）：`HEAD` 不存在返 `(1, -1, nil)`。故意开 `[2*16 + 1]byte`（33B）缓冲 `io.ReadFull`，只要读满 33B 就说明文件异常变长，直接报 `ErrCorrupt`。遍历 0 和 1 两个槽，校验 `"QJH1"` 和 CRC32C，挑 `firstLSN` 更大的那个（因为 `first` 初始 0，真实起点从 1 起算，所以 `n > first` 总是取最新推进的值）。如果一槽都没通过但文件不到 16B，当成首次创建 `HEAD` 中途崩了，回退 `(1, -1, nil)`；否则报 `ErrCorrupt`。
3. `persistHead(first)`（[shared_wal_recovery.go:78-101](../../tsdb/wal/shared_wal_recovery.go#L78-L101)）：目标槽 `(j.headSlot + 1) % 2`（初始 `-1` 时写入槽 0）。`WriteAt` 写 16B 并 `Sync`；如果 `j.headSlot < 0`（首次创建 `HEAD`），补一次 `disk.SyncDir`，最后更新 `j.headSlot = slot`。
4. `OpenShared` 与 `OpenSharedLimited`（[shared_wal_recovery.go:105-218](../../tsdb/wal/shared_wal_recovery.go#L105-L218)）：
   - `maxSize <= 0` 回落 64 MiB。建目录并对**父目录**调 `disk.SyncDir`。
   - 读 `HEAD` 得 `(first, slot)`。复制调用方传来的 `checkpoints` 到 `j.checkpoints` 和 `j.latest`。
   - `os.ReadDir` 按文件名升序扫目录：跳过非 `IsSegmentName`；非常规文件报错；小于 `SegmentName(first)` 的放 `obsolete` 最后删；其余放 `names`。
   - 若 `len(names) == 0 && first > 1` 报错（`HEAD` 指向的段丢了）。
   - 按序校验每个文件名必须精确等于 `SegmentName(j.log.nextSeq)`，调 `scanSegment`。如果 `good < info.Size() || good == 0`：不是最后一个段直接报 `interior torn WAL segment`；是最后一个段则记下 `truncatePath, truncateTo`。
   - 全部扫完后校验每张表的 `checkpoints[t] < j.log.nextSeq`。
   - 修复最后一段：`truncateTo == 0` 时用 `os.WriteFile` 原地重写 20B `"QVW2"` 段头（不删文件，保持目录项和 `HEAD` 对应），再补调 `j.newSegment` 和 `j.log.segments = append(...)`；`truncateTo > 0` 时 `os.Truncate(truncatePath, truncateTo)`。
   - 只要还有段，就用 `O_WRONLY|O_APPEND` 重新打开最后一段，并设 `j.log.dirty.Store(true)`（修复的截断/头重写以及崩溃前没 sync 的尾巴全靠下次刷盘兜底）。
   - 尝试删除 `obsolete` 旧段，删不掉的放进 `j.log.undone`。
5. `scanSegment(f, size, scratch, replay)`（[shared_wal_recovery.go:220-316](../../tsdb/wal/shared_wal_recovery.go#L220-L316)）：
   - `size < 20` 直接返回 `(0, nil)`，不调 `newSegment`、不往 `j.log.segments` 追加。
   - 读 20B 段头：先验 CRC，再验 magic `"QVW2"` 和 `version == 1`，再验 `firstLSN == nextSeq`（注意代码没有单独校验 `flags` 和 `reserved` 字节是否为 0，仅由 CRC 覆盖）。
   - 循环条件 `size - s.size >= 29`：读 29B 帧头，先验 `head[8] == 3`（否则 `ErrUnsupportedWALFormat`），再验 `n == ^invN && n >= 21`（否则 `ErrCorrupt`），再验 `int64(n)+8 <= size-s.size`（不够则 `break` 当作尾部未写完截断）。
   - **有限内存流式校验**（[shared_wal_recovery.go:264-288](../../tsdb/wal/shared_wal_recovery.go#L264-L288)）：查 `limit := j.replayLimits[rec.TableID]`。
     - 当 `limit > 0 && length > limit`：把 `*scratch = nil`（释放大缓冲），把 `rec.Large` 设为 `io.NewSectionReader(f, s.size+29, length)`，按 `bufio.Reader` 的默认块长（`r.Size()` = 4096B）循环 `Peek` + `ExtendCRC32C` + `Discard`，不把超大载荷装进内存。
     - 否则：若 `limit == 0` 用 `slices.Grow` 复用 `*scratch`；若 `limit > 0` 则只在不够大时精确 `make([]byte, int(length))`，避免 2 倍翻倍超限。读完 payload 续算 CRC。
   - 校验 CRC、校验 `rec.LSN == nextSeq && rec.LSN != MaxUint64`、校验 `rec.TableID` 在 `checkpoints` 里已登记且 `TableID != 0 && Schema != 0`。
   - 只对 `rec.LSN > through` 的记录调 `replay(rec)`（如果 `replay == nil` 则报错）。最后推进 `last`、`nextSeq`、`s.track`、`j.latest`、`s.size`、`j.retained`。
6. `Replay(visit)`（[shared_wal_recovery.go:320-348](../../tsdb/wal/shared_wal_recovery.go#L320-L348)）：在启动写线程前二次遍历已校验的段。构造一个独立的局部变量 `scan := Shared{...}`，不改动原 `j` 的活动段、`retained` 和回收水位；每段校验实际扫描字节 `n == seg.size`，全部扫完再核对 `scan.log.nextSeq == j.log.nextSeq`。

**读这里最容易问号脸的代码**：
- 尾帧刚好写了一半时，`scanSegment` **未必**会截断它（[shared_wal_recovery.go:249-257](../../tsdb/wal/shared_wal_recovery.go#L249-L257)）。因为代码先检查 `head[8] != 3`（报 `ErrUnsupportedWALFormat`），再检查 `n != ^invN`（报 `ErrCorrupt`），最后才判断 `int64(n)+8 > size-s.size`（`break` 截断）。也就是说：剩余 `1..28B` 或“帧头完好但载荷缺失”会安静截断恢复；29B 帧头里要是恰好把 `type` 或 `n/^n` 写花了一半，会直接拒启报错，不会吞掉可疑损坏。
- `OpenSharedLimited` 里修复截断或重写 20B 段头后，并没有马上调 `f.Sync()`（[shared_wal_recovery.go:187-201](../../tsdb/wal/shared_wal_recovery.go#L187-L201)），而是靠后面第 210 行的 `j.log.dirty.Store(true)`，等下次 `Sync` / `SyncThrough` 时一并落盘。

---

## 四、合上代码自测

1. **为什么 `memtable.Buffer.first` 要单独用 `make([][1]Row, n)` 分配，而不是直接把 `first Row` 内嵌在 `Buffer` 结构体里？**
   - 答：因为 `Buffer` 含 `*Series`、`*multiRows` 等指针，而 `[1]Row` 是纯 16B 整数（无指针）。单点序列 `View()` 返回 `slot.first[:]` 时，旧读者只保活那块无指针的 `[][1]Row` 内存，GC 零扫描，也不会顺着 `Buffer` 保活整张内存表。

2. **如果一条启用预算（`writeChunkSlots > 0`）的序列先写入 1 个点、升级成多行、一路写到第 10 行后封表，`overflowReserved`、`overflowAllocated` 和 `SealBudget()` 退回值分别是多少？**
   - 答：第 1~4 行在 `SmallRows=4` 的小数组内（不计溢出）；第 5 行（触发 `cap: 4->8`）收 `64+64=128B`，`overflowAllocated` 记 `8*16=128B`；第 6~8 行各收 `64B`（累计 `320B`）；第 9 行（触发 `cap: 8->16`）收 `64B`（累计 `384B`），`overflowAllocated` 加 `16*16=256B`（累计 `384B`）；第 10 行收 `64B`（累计 `448B`）。封表调 `SealBudget()` 退回 `448 - 384 = 64B`。

3. **在 `memtable` 中，序列 ID 依次按 `10, 11, 13, 12` 登记进 `memSeries`，哪个 ID 在连续前缀里？哪个在 `pages` 里？`sorted` 怎么把它们排成 `10, 11, 12, 13`？**
   - 答：`10, 11` 在连续前缀（`base=10, dense=2`）。`13` 进来时出现缺口，`pagedSeries` 变成 1，前缀永久冻结；之后补进来的 `12` 仍走 `pages`。`sorted` 发现 `unorderedIDs == true`（因为 `12 < 13`），把 `pages` 的页号（`12/8=1`、`13/8=1`，同一页已升级成 `*[8]*Buffer`）排序，按槽序先遇到 `12 > base(10)`，于是先 `emitDense()` 吐出 `10, 11`，再吐出 `12, 13`。

4. **`(*RunOrder).DecodeWindow` 对一个 `timeRLE` 块做查询，当查询区间 `[start, end]` 完全落在这个块前面（`end < first`）时，它还会做什么检查和状态更新？**
   - 答：仍会执行 `readRegular`、检查 `len(rest) == 0`、无符号溢出检查、校验 `step != 0` 以及调用 `o.accept(first, last)` 校验跨 run 严格递增并把 `o.last` 更新为本块 `last`。不能因为窗口为空就跳过乱序校验。

5. **共享 WAL 的 `Checkpoint` 发现最老两个段都已经完全被各表检查点覆盖了，在调用 `os.Remove` 删除旧段之前，必须先完成哪两步？若此时 `HEAD` 写到一半掉电怎么办？**
   - 答：先 `syncHeadSegment(first)`（`Sync` 新的头段并 `SyncDir`），再 `persistHead(first)`（写入并 `Sync` 双槽 `HEAD` 中非当前那个 16B 槽，首次建文件还要 `SyncDir`），最后才 `j.log.retire(first - 1)` 删旧段。写 `HEAD` 掉电时，因为改的是另一个槽，上一槽里的旧 `firstLSN` 校验依然通过，且对应旧段此时还没删，恢复时仍能完整扫描。
