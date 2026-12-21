package engine

import (
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp/archive"
)

func makeFakeParts(specs ...struct {
	id, seq, rows uint64
}) []*part {
	out := make([]*part, len(specs))
	for i, s := range specs {
		out[i] = &part{id: s.id, pid: 0, seq: s.seq, rows: s.rows}
	}
	return out
}

func waitAsyncMerges(t *testing.T, tbl *Table, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		tbl.merge.mu.Lock()
		idle := !tbl.merge.running && len(tbl.merge.pending) == 0
		err := tbl.merge.err
		tbl.merge.mu.Unlock()
		if err != nil {
			t.Fatalf("async merge error: %v", err)
		}
		if idle {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for async mergeLoop to settle")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestTieredSelectionContiguousAndRules(t *testing.T) {
	type spec = struct{ id, seq, rows uint64 }

	checkContiguous := func(t *testing.T, all, got []*part, wantLo, wantHi int) {
		t.Helper()
		if wantLo < 0 {
			if len(got) != 0 {
				t.Fatalf("expected nil selection, got len=%d", len(got))
			}
			return
		}
		want := all[wantLo:wantHi]
		if len(got) != len(want) {
			t.Fatalf("got len=%d want len=%d", len(got), len(want))
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("selection[%d] mismatch: got id=%d want id=%d", i, got[i].id, want[i].id)
			}
		}
	}

	// 1. 8×1 → 选中全部 8 个
	p1 := makeFakeParts(
		spec{8, 8, 100}, spec{7, 7, 100}, spec{6, 6, 100}, spec{5, 5, 100},
		spec{4, 4, 100}, spec{3, 3, 100}, spec{2, 2, 100}, spec{1, 1, 100},
	)
	checkContiguous(t, p1, pickMergeParts(p1, 32), 0, 8)

	// 2. 1碎 + 7×1 → w[3]=100, w[7]=100 <= 4*100 → 选中（不被碎表毒化）
	p2 := makeFakeParts(
		spec{8, 8, 1}, spec{7, 7, 100}, spec{6, 6, 100}, spec{5, 5, 100},
		spec{4, 4, 100}, spec{3, 3, 100}, spec{2, 2, 100}, spec{1, 1, 100},
	)
	checkContiguous(t, p2, pickMergeParts(p2, 32), 0, 8)

	// 3. 7×1 + 1×8（L1）→ w[3]=100, w[7]=800 > 4*100 → 不选，防止把大区拉进 L0 批
	p3 := makeFakeParts(
		spec{8, 8, 100}, spec{7, 7, 100}, spec{6, 6, 100}, spec{5, 5, 100},
		spec{4, 4, 100}, spec{3, 3, 100}, spec{2, 2, 100}, spec{1, 1, 800},
	)
	checkContiguous(t, p3, pickMergeParts(p3, 32), -1, -1)

	// 4. 4×1 + 4×8 → w[3]=100, w[7]=800 > 4*100 → 不选
	p4 := makeFakeParts(
		spec{8, 8, 100}, spec{7, 7, 100}, spec{6, 6, 100}, spec{5, 5, 100},
		spec{4, 4, 800}, spec{3, 3, 800}, spec{2, 2, 800}, spec{1, 1, 800},
	)
	checkContiguous(t, p4, pickMergeParts(p4, 32), -1, -1)

	// 5. 8×8 → 选中
	p5 := makeFakeParts(
		spec{8, 8, 800}, spec{7, 7, 800}, spec{6, 6, 800}, spec{5, 5, 800},
		spec{4, 4, 800}, spec{3, 3, 800}, spec{2, 2, 800}, spec{1, 1, 800},
	)
	checkContiguous(t, p5, pickMergeParts(p5, 32), 0, 8)

	// 6. 7×8 + 1×64 → w[3]=800, w[7]=6400 > 4*800 → 不选
	p6 := makeFakeParts(
		spec{8, 8, 800}, spec{7, 7, 800}, spec{6, 6, 800}, spec{5, 5, 800},
		spec{4, 4, 800}, spec{3, 3, 800}, spec{2, 2, 800}, spec{1, 1, 6400},
	)
	checkContiguous(t, p6, pickMergeParts(p6, 32), -1, -1)

	// 7. 超过硬上限 MaxParts=8 且无均衡窗口 → 选总行数最小的连续 8 区窗口（此处 [1:9]）
	p7 := makeFakeParts(
		spec{9, 9, 10000},
		spec{8, 8, 100}, spec{7, 7, 100}, spec{6, 6, 100}, spec{5, 5, 100},
		spec{4, 4, 1}, spec{3, 3, 1}, spec{2, 2, 1}, spec{1, 1, 1000},
	)
	checkContiguous(t, p7, pickMergeParts(p7, 8), 1, 9)

	// 8. 小 MaxParts (< 8)：超过才返回整切片
	small := makeFakeParts(spec{3, 3, 1}, spec{2, 2, 2}, spec{1, 1, 3})
	checkContiguous(t, small, pickMergeParts(small, 3), -1, -1)
	checkContiguous(t, small, pickMergeParts(small, 2), 0, 3)
}

func TestAsyncMergeSeqOrderingAndReopen(t *testing.T) {
	dir := t.TempDir()
	opts := Options{FlushInterval: -1, MaxParts: 32, Sync: Synced}
	tbl, err := openTestTable(dir, opts)
	if err != nil {
		t.Fatal(err)
	}

	// 连续刷出 3 个重叠时间戳的 part（seq 1 < 2 < 3）。
	for _, v := range []float64{10, 20, 30} {
		if err := tbl.Write("s", 100, v); err != nil {
			t.Fatal(err)
		}
		if err := tbl.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	snap := tbl.acquire()
	parts := slices.Clone(snap.parts) // [seq=3, seq=2, seq=1]
	tbl.release(snap)
	if len(parts) != 3 {
		t.Fatalf("expected 3 parts, got %d", len(parts))
	}

	// 模拟后台合并慢于新刷盘：只合并旧的 [seq=2, seq=1]，合并产物获得更大的 part.id，但必须继承 seq=2。
	oldPair := []*part{parts[1], parts[2]}
	merged, _, err := tbl.mergePartsWithOptions(0, oldPair, 0, false, nil)
	if err != nil || merged == nil {
		t.Fatalf("merge oldPair: %v", err)
	}
	merged.seq = oldPair[0].seq // 2 (< parts[0].seq=3)
	if merged.id <= parts[0].id {
		t.Fatalf("expected merged.id (%d) > newest.id (%d)", merged.id, parts[0].id)
	}

	tbl.mergeMu.Lock()
	rec := &manRecord{
		watermark: tbl.man.currentWatermark(),
		removes:   []partRef{{ID: oldPair[0].id, Partition: 0}, {ID: oldPair[1].id, Partition: 0}},
		adds:      []partEntry{{Ref: partRef{ID: merged.id, Partition: 0}, Seq: merged.seq}},
	}
	if err := tbl.publishCheckpointLocked(rec, 0, func(s *snapshot) {
		out := make([]*part, 0, 2)
		out = append(out, parts[0], merged)
		sortParts(out)
		s.parts = out
	}); err != nil {
		tbl.mergeMu.Unlock()
		t.Fatal(err)
	}
	tbl.mergeMu.Unlock()

	check := func(label string, cur *Table) {
		t.Helper()
		got, err := cur.Query("s", 0, 200)
		if err != nil || !slices.Equal(got, []Sample{{100, 30}}) {
			t.Fatalf("%s Query: got=%v err=%v want=[{100 30}]", label, got, err)
		}
		last, ok, err := cur.QueryLatest("s")
		if err != nil || !ok || last != (Sample{100, 30}) {
			t.Fatalf("%s QueryLatest: got=%v ok=%v err=%v", label, last, ok, err)
		}
	}
	check("before reopen", tbl)

	// 再把 [seq=3, merged(seq=2)] 合并一次，确认 cursorHeap 按 seq desc 让 30 胜出。
	snap2 := tbl.acquire()
	all := slices.Clone(snap2.parts)
	tbl.release(snap2)
	folded, _, err := tbl.mergePartsWithOptions(0, all, 0, false, nil)
	if err != nil || folded == nil {
		t.Fatalf("fold: %v", err)
	}
	gotFold, err := folded.read(tbl.series.resolve("s").ID, 0, 200, nil, new(readBuf))
	if err != nil || !slices.Equal(gotFold, []Sample{{100, 30}}) {
		t.Fatalf("folded winner wrong: got=%v err=%v", gotFold, err)
	}

	// 验证 Close + manifest.compact() + 重开后 seq 顺序仍完整保留。
	if err := tbl.Close(); err != nil {
		t.Fatal(err)
	}
	manPath := filepath.Join(testTableDir(dir), "MANIFEST")
	m, err := readManifest(manPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.compact(); err != nil {
		t.Fatal(err)
	}
	reopened, err := openTestTable(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	check("after compact & reopen", reopened)
}

func TestAsyncMergeConcurrentExpireAndCloseCancel(t *testing.T) {
	t.Run("concurrent_expire", func(t *testing.T) {
		dir := t.TempDir()
		opts := Options{FlushInterval: -1, MaxParts: 32, PartitionInterval: time.Hour, Sync: Synced}
		tbl, err := openTestTable(dir, opts)
		if err != nil {
			t.Fatal(err)
		}
		defer tbl.Close()

		var wg sync.WaitGroup
		stopExpire := make(chan struct{})
		wg.Add(1)
		go func() {
			defer wg.Done()
			cut := int64(0)
			for {
				select {
				case <-stopExpire:
					return
				default:
					cut += int64(time.Hour)
					_, _ = tbl.Expire(cut)
					time.Sleep(time.Millisecond)
				}
			}
		}()

		const hours = 6
		for h := range hours {
			base := int64(h) * int64(time.Hour)
			for f := range 10 {
				if err := tbl.Write("k", base+int64(f+1), float64(h*100+f)); err != nil {
					break
				}
				if err := tbl.Flush(); err != nil {
					break
				}
			}
		}
		close(stopExpire)
		wg.Wait()
		waitAsyncMerges(t, tbl, 10*time.Second)

		// 确保没有任何早于当前 expireBefore 的点被后台合并复活。
		snap := tbl.acquire()
		cutoff := snap.expireBefore
		tbl.release(snap)
		rows, err := tbl.Query("k", 0, math.MaxInt64)
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range rows {
			if r.Tms < cutoff {
				t.Fatalf("expired point resurrected: row=%+v cutoff=%d", r, cutoff)
			}
		}
	})

	t.Run("close_cancels_inflight_merge", func(t *testing.T) {
		dir := t.TempDir()
		opts := Options{FlushInterval: -1, MaxParts: 32, MemtableBytes: 8 << 20, Sync: Synced}
		tbl, err := openTestTable(dir, opts)
		if err != nil {
			t.Fatal(err)
		}
		// 写入 10 次刷盘（触发至少 1 轮 8→1 后台合并），最后一次 Flush 后立刻 Close。
		batch := make([]Point, 1000)
		for f := range 10 {
			for base := 0; base < 20_000; base += len(batch) {
				for i := range batch {
					seq := base + i
					batch[i] = Point{Tag: fmt.Sprintf("d%d", seq%500), Timestamp: int64(f*100_000 + seq + 1), Value: float64(f*100_000 + seq)}
				}
				if err := tbl.WriteBatch(batch); err != nil {
					t.Fatal(err)
				}
			}
			if err := tbl.Flush(); err != nil {
				t.Fatal(err)
			}
		}
		if err := tbl.Close(); err != nil {
			t.Fatal(err)
		}
		reopened, err := openTestTable(dir, opts)
		if err != nil {
			t.Fatal(err)
		}
		defer reopened.Close()
		got, err := reopened.Query("d0", 0, math.MaxInt64)
		if err != nil || len(got) != 400 {
			t.Fatalf("after cancel-close reopen: len=%d err=%v want=400", len(got), err)
		}
	})
}

func TestAsyncMergeTieredArchiveSeparation(t *testing.T) {
	dir := t.TempDir()
	opts := Options{FlushInterval: -1, MaxParts: 32, Sync: Synced}
	tbl, err := openTestTable(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer tbl.Close()

	// 先刷 8 次触发第 1 轮 L0→L1（产物 activate=false，不设为 a.active[pid]）。
	for f := range 8 {
		if err := tbl.Write("s", int64(f+1), float64(f+1)); err != nil {
			t.Fatal(err)
		}
		if err := tbl.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	waitAsyncMerges(t, tbl, 10*time.Second)
	filesAfter1 := archiveFiles(t, dir)
	if len(filesAfter1) != 1 {
		t.Fatalf("expected 1 L1 file after first tier merge, got %v", filesAfter1)
	}
	l1Path := filesAfter1[0]

	// 再刷 8 次：必须新建 L0 归档文件而不是追加进 l1Path，且第 2 轮合并后旧 L0 文件必须物理回收！
	for f := 8; f < 16; f++ {
		if err := tbl.Write("s", int64(f+1), float64(f+1)); err != nil {
			t.Fatal(err)
		}
		if err := tbl.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	waitAsyncMerges(t, tbl, 10*time.Second)
	filesAfter2 := archiveFiles(t, dir)
	// l1Path 仍只含 1 个 L1；新 8 个 L0 被合进另一个新 L1 文件；旧 L0 文件必须已被删除（共 2 个文件）。
	if len(filesAfter2) != 2 {
		t.Fatalf("expected 2 separate L1 files (old L0 reclaimed), got %v", filesAfter2)
	}
	if !slices.Contains(filesAfter2, l1Path) {
		t.Fatalf("original L1 file missing: %s not in %v", l1Path, filesAfter2)
	}
	got, err := tbl.Query("s", 0, 100)
	if err != nil || len(got) != 16 {
		t.Fatalf("query after 2 tier merges: len=%d err=%v", len(got), err)
	}
}

func TestAsyncMergePowerLossWithMaxSeq(t *testing.T) {
	dir := t.TempDir()
	opts := Options{FlushInterval: -1, MaxParts: 32, Sync: Synced}
	tbl, err := openTestTable(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	for f := range 9 {
		if err := tbl.Write("p", int64(f+1), float64(f+1)); err != nil {
			t.Fatal(err)
		}
		if err := tbl.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	waitAsyncMerges(t, tbl, 10*time.Second)
	if err := tbl.Close(); err != nil {
		t.Fatal(err)
	}

	dataDir := filepath.Join(testTableDir(dir), "data")
	// (1) 半截未填头的新 .qvp
	partial := filepath.Join(dataDir, archive.Name(0, 7777))
	if err := os.WriteFile(partial, make([]byte, 4096), 0o644); err != nil {
		t.Fatal(err)
	}
	// (2) 未删的旧 .qvp
	orphan := filepath.Join(dataDir, archive.Name(0, 7778))
	if err := os.WriteFile(orphan, bytesCopyHeader(0, 8888, 64), 0o644); err != nil {
		t.Fatal(err)
	}
	// (3) MANIFEST 末尾半条记录
	manPath := filepath.Join(testTableDir(dir), "MANIFEST")
	rawMan, err := os.ReadFile(manPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(manPath, append(rawMan, 0x0c, 0x00, 0x00, 0x00, 0xde, 0xad), 0o644); err != nil {
		t.Fatal(err)
	}

	reopened, err := openTestTable(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	for _, gone := range []string{partial, orphan} {
		if _, err := os.Stat(gone); !os.IsNotExist(err) {
			t.Fatalf("orphan %s not removed: %v", gone, err)
		}
	}
	got, err := reopened.Query("p", 0, 100)
	if err != nil || len(got) != 9 {
		t.Fatalf("after power-loss reopen: got=%v err=%v", got, err)
	}
	// 新写入的 part.seq 必须严格大于恢复前的 maxSeq。
	beforeSeq := reopened.man.maxSeq
	if err := reopened.Write("p", 10, 10); err != nil {
		t.Fatal(err)
	}
	if err := reopened.Flush(); err != nil {
		t.Fatal(err)
	}
	if reopened.man.maxSeq <= beforeSeq {
		t.Fatalf("seq did not advance after reopen: before=%d after=%d", beforeSeq, reopened.man.maxSeq)
	}
}
