# 09 提交、合并与过期

[上一章：查询路径](08-read-path.md) · [返回索引](README.md) · 下一章：[恢复与关闭](10-recovery-and-close.md)

封表只是把内存表移到队列；真正让它持久的是 `commit`。提交把内存表按分区编码成数据区、追加进归档、写一条清单记录、换快照，最后推进 WAL 检查点。本章按执行顺序拆开这六步，列出每步崩溃后的磁盘状态，再讲合并与过期如何复用同一套“清单 + 快照”机制。

相关源码：`commit.go`、`flush.go`、`flush_rows.go`、`part_writer.go`、`archive.go`、`manifest.go`、`shared_wal.go`、`merge.go`、`merge_rows.go`、`expiry.go`。

## 1. 触发

封表条件：

| 触发 | 位置 | 条件 |
|---|---|---|
| 内存表达到字节阈值 | `ingestBlock`（[write.go:102](../../tsdbv2/write.go#L102)） | `m.bytes >= MemtableBytes`（默认 32 MiB） |
| 显式 `Flush` | `Flush`（[flush.go:55](../../tsdbv2/flush.go#L55)） | 调用方封当前表并等全部提交 |
| 按时间 | `ageLoop`（[flush.go:120](../../tsdbv2/flush.go#L120)） | 活动表有数据且 `time.Since(created) >= FlushInterval`（默认 120 s） |
| WAL 压力 | `flushUnderPressure`（[db_journal.go:224](../../tsdbv2/db_journal.go#L224)） | 保留量 >= soft（默认 192 MiB），挑最早阻塞表 |

封表后进入 `sealedQ`，`flushLoop` 一次取一张，调用 `commit`。

## 2. 提交六步

`DB.commit`（[commit.go:26](../../tsdbv2/commit.go#L26)）：

```text
StepSealed
  ① 持久化 SERIES 前缀（托管表）
  ② 按分区编码 QVP2 到 partImage
StepPartsWritten
  ③ 每个 writer 追加进归档（QVA1 + 正文）
StepPartsRenamed
  ④ 托管表：确保共享 WAL 已同步到 m.maxSeq
  ⑤ 写 MANIFEST 记录，换快照
StepSnapshotSwapped
  ⑥ detach 内存表，推进检查点/回收 WAL
StepWALTruncated
  ⑦ 按分区检查是否需要合并
```

`CommitStep` 常量就是这些边界（[commit.go:5](../../tsdbv2/commit.go#L5)），`CommitHook` 在每一步后被调用，测试用它注入“此处崩溃”。步骤名沿用旧实现的 rename 阶段；当前实现是在 `StepPartsRenamed` 处完成“归档追加”，并不重命名文件。

### 2.1 ① 持久化序列名

```go
if db.synced() {
    if db.shared != nil { db.cat.flushPending() }  // 把 pending 记录写到 OS
    db.cat.sync()                                   // fsync SERIES
}
```

- 托管表的 `synced()` 恒为 true（`shared != nil`），因为清单/检查点必须能独立恢复。
- 独立表只有 `Sync == Synced` 时执行。
- 这一步必须在清单记录之前：清单会写 `seriesBytes`，恢复时要求 `SERIES` 至少有这么长，且新 sid 的名称已持久。
- `cat.flushPending` 在写入路径的 `drain` 里已经调用过；这里处理的是封表后、提交前又准入的新标签。

### 2.2 ② 编码数据区

`encodeMemtable`（[flush_rows.go:12](../../tsdbv2/flush_rows.go#L12)）：

```text
按 sid 升序遍历 m.bufs.sorted()
  对每个序列 rowsForFlush：必要时排序/去重，跳过过期前缀
  按 partitionOf(ts) 切成连续段
  每个 pid 一个 partWriter（首次遇到时创建）
  addMemRows -> groupBuilder -> 行组/帧/目录
```

- 普通刷出行组上限 512，合并 4096；组编码达到 32 KiB 提前关闭。
- 帧目标 16 KiB（未合并且 run < 16）或 64 KiB；整组不拆帧。
- 值列按表类型走 QVC/QCX1（第 07 章）。
- `partWriter.finish` 写目录和尾，回填 `QVP2` 头；`partImage` 在 4 MiB 内留内存，超过后落 `.qv-extent-*.tmp`。
- 一个提交可以产生多个 writer（多个分区），每个 writer 一个数据区。

### 2.3 ③ 追加归档

`writer.seal`（[part_writer.go:157](../../tsdbv2/part_writer.go#L157)）→ `archive.append`（[archive.go:87](../../tsdbv2/archive.go#L87)）：

```text
回填 QVA1 头（正文长度、id、pid、CRC）
锁 archive
选文件：fresh、无活动文件、或 end+size > 64 MiB → 新建 p<pid>-<serial>.qvp
把整个 image 追加到文件末尾（含 QVA1 头）
durable 时 fsync；新建文件时再 syncDir
登记 span{off=start+32, size=body} 到 index
返回 *part：f = SectionReader，dir/foff 已就绪
```

到这里数据区已经**在磁盘上**，但还没有任何清单记录引用它；读者看不到，恢复也不会把它当有效数据。

### 2.4 ④ 同步共享 WAL

```go
if db.shared != nil {
    db.shared.owner.journal.syncThrough(m.maxSeq)
}
```

原因：清单记录会声明 `watermark = m.maxSeq`，表示“这个 LSN 及之前的数据已包含在数据区里”。如果日志尾部没有真正持久，重启后可能既没有数据区（清单尚未写）也没有日志记录，数据就丢了。`syncThrough` 会 fsync 到至少 `m.maxSeq`，并保证新段目录项也持久（`dirEpoch`）。

独立表没有这一步；它的归档/清单是否 fsync 由 `parts.durable`（`Sync == Synced`）决定。

### 2.5 ⑤ 清单记录与快照

`publishFlush`（[commit.go:117](../../tsdbv2/commit.go#L117)）在 `mergeMu` 下：

```go
rec := &manRecord{watermark: m.maxSeq}
if shared { rec.seriesBytes = db.cat.fileBytes }

kept := []
for _, p := range parts {
    if p.maxTs < cutoff {       // 编码期间过期线可能推进
        p.remove()              // 直接退役，不写清单
        continue
    }
    kept = append(kept, p)
    rec.adds = append(rec.adds, partRef{p.id, p.pid})
}
db.man.append(rec, db.synced()) // 托管表 durable=true，fsync
db.hook(StepManifestCommitted)

db.swap(func(s *snapshot) {
    s.sealed = removeMemtable(s.sealed, m)
    s.parts = insertParts(s.parts, kept)
    s.commitGen++
})
```

- 重启后一个数据区可见，当且仅当清单记录已持久；进程内读者还要等随后的快照切换。
- `insertParts` 后重新排序：分区升序、同分区新代在前。
- `commitGen` 递增让末值缓存的旧条目失效。
- 如果编码/追加期间 `Expire` 推进了过期线，`maxTs < cutoff` 的数据区直接删除，避免发布即过期。

### 2.6 ⑥ 检查点与 WAL 回收

```go
m.detach()                       // 清 series.cur，释放旧内存表
if shared {
    journal.checkpoint(tableID, m.maxSeq)
} else {
    wal.truncateBefore(m.maxSeq)
}
```

托管表的 `checkpoint`：

- 更新该表检查点，找连续可回收前缀；
- 必要时轮转活动段；
- 先同步新首段、再持久 HEAD、再删除旧段（第 03 章）。

独立表的 `truncateBefore` 直接删除 `maxSeq <= watermark` 的关闭段；活动段达到 256 KiB 且已覆盖时轮转。

### 2.7 ⑦ 合并

```go
for _, p := range published {
    db.mergeIfNeeded(p.pid)
}
```

同一分区超过 `MaxParts`（默认 32）时合并；见第 4 节。

## 3. 崩溃窗口

表按“崩溃发生在某步之后”列出磁盘状态。`CommitHook` 返回错误会中止提交并让 DB 失败，效果类似进程在该点退出；测试通过重新打开目录验证。

| 崩溃点 | 归档 | 清单 | 内存表 | 重启后 |
|---|---|---|---|---|
| `StepSealed` 后 | 无 | 无 | 封表仍在内存 | WAL 回放；临时 image 无 |
| 编码中 | 可能有 `.qv-extent-*.tmp` | 无 | 同上 | `removeOrphans` 删除 tmp；WAL 回放 |
| `StepPartsWritten` 后 | 已编码到暂存 image（内存或临时文件），未追加归档 | 无 | 同上 | tmp 删除；WAL 回放 |
| 归档追加后、清单前 | 有未引用的 QVA1 区段 | 无 | 同上 | `discover` 只索引清单引用；`reconcile` 把没有 live 引用的文件删除，或把文件截到最后一个 live 区段末尾 |
| `StepManifestCommitted` 后、快照前 | 有 | 有记录 | 进程内读者仍看不到 | 打开时按清单加载；WAL 记录被 watermark 跳过 |
| 快照后、检查点前 | 有 | 有 | 读者可见 | 同上；WAL 段暂时保留，下次提交回收 |
| `StepWALTruncated` 后 | 有 | 有 | 已 detach | 完全从数据区恢复 |
| 合并中 | 新数据区可能已追加 | 旧记录仍在 | 旧快照仍可读 | 清单未变则旧代有效；未引用新代被截掉/删除 |
| 合并清单后、快照前 | 新旧都在 | 记录已切换 | 进程内仍读旧 | 打开时只加载新代；旧代随文件退役 |

关键顺序：

```text
SERIES 持久 → 数据区追加 → 共享 WAL 同步到 watermark → 清单持久 → 换快照 → 回收 WAL
```

任何一步提前，都会出现“引用了不存在的数据”或“删除了唯一副本”。反过来的中间状态都是可恢复的：未引用的归档后缀可截，未覆盖的 WAL 记录可回放。

## 4. 合并

### 4.1 触发与范围

`mergeIfNeededLocked`（[merge.go:10](../../tsdbv2/merge.go#L10)）：

```go
snap := acquire()                    // 防止过期释放输入
parts := snapshot 中该 pid 的所有数据区
if len(parts) <= MaxParts { return }
merged, written := mergeParts(pid, parts, snap.expireBefore)
rec := {watermark: current, removes: 所有旧 ref, adds: merged?}
man.append(rec, durable)
swap: 旧 part unlinked；加入 merged；排序
release(snap)
```

- 合并的是**整个分区**的所有数据区，不只是超出 `MaxParts` 的部分；这样输出代际简单，不产生“部分合并”的碎片。
- 合并与过期都持 `mergeMu`，避免过期释放合并正在读的输入。
- 旧数据区先标记 `unlinked`，等最后一个快照引用释放后由 `part.release` 删除；归档文件在最后一个数据区退役时删除。

### 4.2 归并算法

`mergeParts`（[merge.go:70](../../tsdbv2/merge.go#L70)）：

```text
w := newWriter(pid); w.merged = true; w.groupRows = 4096
mergeRows(w, parts, cutoff)
if w.rows == 0 && w.g.rows == 0 { return nil }   // 全部过期，不产生空数据区
w.finish(); w.seal()
```

`mergeRows`（[merge_rows.go:58](../../tsdbv2/merge_rows.go#L58)）：

- 每个输入数据区一个 `partCursor`，顺序读行组（部件本身按 `(sid, ts)` 写入，游标是顺序的）。
- 小根堆排序键：`sid` → 当前时间戳 → 数据区 ID **越大越优先**（新代在前）。
- `prefix` 一次取走当前 run 中“到下一个竞争时间戳之前”的整段；若下一时间戳相同，只取一行，让堆去处理平局。
- 平局时新代先出；`mergeOutput.add` 发现当前时间戳等于上一条输出时，跳过旧代的那一行（`values = slice(values,1,...)`）。
- cutoff 之前的行用二分跳过；输出按 sid 聚合成新的 run，每组合并成一个 QVC 列。
- 同一序列相邻输入段如果首尾相接，`mergeOutput` 会拼成一个 run，减少 run 数。

### 4.3 合并后的文件

- 合并写入新数据区（`fresh=true`），归档分配新文件，不与旧代混写。
- 清单记录只保留 `watermark` 不变（合并不推进检查点），`removes` 旧代、`adds` 新代。
- 如果全部输入都过期，记录只有 `removes`，不产生空数据区。
- `Stats.Merges`/`MergeBytes` 记录次数和写入字节。

## 5. 过期

`Expire(t)`（[expiry.go:11](../../tsdbv2/expiry.go#L11)）：

```text
mergeMu
if t <= snap.expireBefore: return
firstKept := partitionOf(t)
n := 二分查找第一个 pid >= firstKept 的位置
retired := snap.parts[:n]              // 整个分区都早于 t
rec := {watermark: current, expireBefore: t, removes: retired}
man.append(rec, durable)
swap:
    retired 标记 unlinked
    s.parts = s.parts[n:]
    s.expireBefore = t
    s.commitGen++
```

要点：

- 只按**整分区**退役。`pid < partitionOf(t)` 的数据区最大时间戳一定 `< t`；跨过期线的数据区保留，由查询用 `start = max(start, expireBefore)` 过滤。
- `expireBefore` 写进清单并持久，重开后仍生效；即使当前没有数据区可退役，过期线也会推进。
- 提交时 `publishFlush` 用最新 `cutoff` 丢弃刚编码好但已全过期的数据区。
- 合并会顺带把跨线数据区里的旧行过滤掉（`mergeRows` 的 cutoff），所以空间最终由合并释放。
- `Retention` 在打开时把 `cutoff = max(man.expireBefore, now-retention)`，回放跳过旧行，然后调用 `Expire(cutoff)`。

## 6. 统计与观测

`Stats`（[engine.go:39](../../tsdbv2/engine.go#L39)）：

| 字段 | 增加位置 | 含义 |
|---|---|---|
| `Commits` | `commit` | 成功进入发布阶段的提交数 |
| `PartsWritten` | `commit` | 写出的数据区数（多分区多次） |
| `PartBytes` | `commit` | 数据区正文 + QVA1 头的字节 |
| `Merges` | `mergeIfNeededLocked` | 合并次数 |
| `MergeBytes` | 同上 | 合并写出字节 |
| `DamagedParts` | `restoreParts` | 打开时隔离的损坏数据区 |

`flushTiming` 另外记录封表等待、刷出开始/结束、排序耗时；这些只在测试/性能分析中使用，不影响提交语义。

## 7. 不变量

1. 清单记录是数据区可见的唯一开关；归档里有字节不等于可见。
2. 清单的 `watermark` 之前，数据区必须已追加且 WAL 已同步；`seriesBytes` 之前，SERIES 必须已同步。
3. 快照只能通过 `swap` 整体替换；读者持有的旧快照仍能安全读旧数据区。
4. 合并/过期的清单记录与提交共用 `mergeMu`，不会交错发布。
5. 旧数据区只有在最后一个快照引用释放后才删除文件；删除失败留待重试。
6. 过期只退役整分区；跨线数据区靠查询下界和后续合并处理。
7. 空提交（全是过期行）仍要推进 `maxSeq`，否则 WAL 永远无法回收。

下一章从磁盘状态反推恢复顺序，并说明关闭时哪些队列必须先排干。
