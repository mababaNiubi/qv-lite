package engine

import (
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/columncodec"
	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp"
	"github.com/mababaNiubi/qv-lite/tsdbv2/internal/qvp/archive"
)

func TestMergeDirectWriteNoTempFileAndPowerLossRecovery(t *testing.T) {
	dir := t.TempDir()
	opts := Options{FlushInterval: -1, MaxParts: 4, MemtableBytes: 8 << 20, Sync: Synced}
	tbl, err := openTestTable(dir, opts)
	if err != nil {
		t.Fatal(err)
	}

	// 验证 merged writer 确实走 DirectWriter 而非 archive.Image。
	mw := tbl.parts.newMergedWriter(0, nil, true)
	if mw.direct == nil || mw.image != nil || !mw.merged || mw.groupRows != qvp.MergeGroupRows {
		mw.abort()
		t.Fatalf("unexpected merged writer state: direct=%v image=%v merged=%v groupRows=%d",
			mw.direct != nil, mw.image != nil, mw.merged, mw.groupRows)
	}
	mw.abort()

	// 写入超过 4 MiB 的不可压缩噪声浮点（跨 5 次刷盘触发 1 次合并），验证不产生 .qv-extent-*.tmp。
	dataDir := filepath.Join(testTableDir(dir), "data")
	stopPoll := make(chan struct{})
	tmpSeen := make(chan string, 1)
	go func() {
		for {
			select {
			case <-stopPoll:
				return
			default:
				entries, err := os.ReadDir(dataDir)
				if err == nil {
					for _, e := range entries {
						if strings.HasSuffix(e.Name(), ".tmp") {
							select {
							case tmpSeen <- e.Name():
							default:
							}
							return
						}
					}
				}
			}
		}
	}()

	rng := rand.New(rand.NewPCG(42, 99))
	const partsCount = 5
	const ptsPerPart = 140_000 // 5 * 140k * 8B ≈ 5.6 MiB 噪声，远超 4 MiB 阈值
	want := make(map[string][]Sample, 4)
	batch := make([]Point, 1000)
	for p := range partsCount {
		baseTs := int64(p) * 1_000_000
		for off := 0; off < ptsPerPart; off += len(batch) {
			for i := range batch {
				seq := off + i
				tag := fmt.Sprintf("s%d", seq%4)
				ts := baseTs + int64(seq)
				val := rng.Float64()
				batch[i] = Point{Tag: tag, Timestamp: ts, Value: val}
				if seq%4 == 0 && (seq < 40 || seq >= ptsPerPart-40) {
					want[tag] = append(want[tag], Sample{Tms: ts, V: val})
				}
			}
			if err := tbl.WriteBatch(batch); err != nil {
				close(stopPoll)
				tbl.Close()
				t.Fatal(err)
			}
		}
		if err := tbl.Flush(); err != nil {
			close(stopPoll)
			tbl.Close()
			t.Fatal(err)
		}
	}
	close(stopPoll)
	select {
	case name := <-tmpSeen:
		tbl.Close()
		t.Fatalf("merge created temporary spill file: %s", name)
	default:
	}
	if tbl.Stats().Merges < 1 {
		tbl.Close()
		t.Fatalf("expected merge to trigger, got stats %+v", tbl.Stats())
	}
	// 确认至少生成了 > 4 MiB 的归档文件。
	var maxFile int64
	liveFiles := archiveFiles(t, dir)
	for _, fp := range liveFiles {
		st, err := os.Stat(fp)
		if err != nil {
			tbl.Close()
			t.Fatal(err)
		}
		maxFile = max(maxFile, st.Size())
	}
	if maxFile <= 4<<20 {
		tbl.Close()
		t.Fatalf("expected merged archive > 4 MiB, got max=%d", maxFile)
	}
	wantLatest, ok, err := tbl.QueryLatest("s0")
	if err != nil || !ok {
		tbl.Close()
		t.Fatalf("latest before reopen: %v %v", ok, err)
	}
	if err := tbl.Close(); err != nil {
		t.Fatal(err)
	}

	// 模拟三类掉电残留现场：
	// (1) 半截未填头的新 .qvp（模拟合并写入中途掉电）；
	partialQVP := filepath.Join(dataDir, archive.Name(0, 9001))
	if err := os.WriteFile(partialQVP, make([]byte, 8192), 0o644); err != nil {
		t.Fatal(err)
	}
	// (2) 未被 MANIFEST 引用的旧 .qvp（模拟提交后删旧文件前掉电）；
	orphanQVP := filepath.Join(dataDir, archive.Name(0, 9002))
	if err := os.WriteFile(orphanQVP, bytesCopyHeader(0, 99999, 64), 0o644); err != nil {
		t.Fatal(err)
	}
	// (3) MANIFEST 末尾半条记录（模拟追加 MANIFEST 中途掉电）。
	manPath := filepath.Join(testTableDir(dir), "MANIFEST")
	manBytes, err := os.ReadFile(manPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(manPath, append(manBytes, 0x10, 0x00, 0x00, 0x00, 0xaa, 0xbb), 0o644); err != nil {
		t.Fatal(err)
	}

	reopened, err := openTestTable(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()

	for _, p := range []string{partialQVP, orphanQVP} {
		if _, err := os.Stat(p); !os.IsNotExist(err) {
			t.Fatalf("orphan file %s not cleaned after reopen: %v", p, err)
		}
	}
	gotLatest, ok, err := reopened.QueryLatest("s0")
	if err != nil || !ok || gotLatest != wantLatest {
		t.Fatalf("latest mismatch after power-loss reopen: got=%+v ok=%v err=%v want=%+v", gotLatest, ok, err, wantLatest)
	}
	for _, s := range want["s0"] {
		got, err := reopened.Query("s0", s.Tms, s.Tms)
		if err != nil || len(got) != 1 || math.Float64bits(got[0].V) != math.Float64bits(s.V) {
			t.Fatalf("bit mismatch at ts=%d: got=%+v err=%v want=%+v", s.Tms, got, err, s)
		}
	}
}

func bytesCopyHeader(pid, id uint64, payloadLen int) []byte {
	// 写一个带合法空字节体的 QVA1 封套用于孤儿文件回收测试。
	buf := make([]byte, archive.HeaderSize+payloadLen)
	copy(buf[:4], "QVA1")
	putU64 := func(off int, v uint64) {
		for i := range 8 {
			buf[off+i] = byte(v >> (8 * i))
		}
	}
	putU64(4, uint64(payloadLen))
	putU64(12, id)
	putU64(20, pid)
	crc := crc32c(buf[:28])
	for i := range 4 {
		buf[28+i] = byte(crc >> (8 * i))
	}
	return buf
}

func TestMergeNonOverlapEdgeCases(t *testing.T) {
	t.Run("sparse_sids_and_multigroup_single_series", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.Mkdir(filepath.Join(dir, "data"), 0o755); err != nil {
			t.Fatal(err)
		}
		store, err := openPartStore(dir, Options{})
		if err != nil {
			t.Fatal(err)
		}
		defer store.close()
		store.kind = columncodec.Float64

		sealWords := func(runs []struct {
			sid   uint32
			ts    []int64
			words []uint64
		}) *part {
			t.Helper()
			w := store.newWriter(0, nil)
			defer w.abort()
			for _, r := range runs {
				ts, words := r.ts, r.words
				for len(ts) > 0 {
					n := min(len(ts), w.groupRoom())
					if err := w.g.AddWords(r.sid, ts[:n], words[:n]); err != nil {
						t.Fatal(err)
					}
					ts, words = ts[n:], words[n:]
				}
			}
			if err := w.finish(); err != nil {
				t.Fatal(err)
			}
			p, err := w.seal()
			if err != nil {
				t.Fatal(err)
			}
			return p
		}

		// 单序列跨多个行组 + 稀疏 sid（仅存在于单个 part）。
		const longN = qvp.MergeGroupRows*2 + 137
		longTS := make([]int64, longN)
		longVals := make([]uint64, longN)
		for i := range longN {
			longTS[i] = int64(i * 10)
			longVals[i] = math.Float64bits(float64(i) * 0.5)
		}
		type spec = struct {
			sid   uint32
			ts    []int64
			words []uint64
		}
		p0 := sealWords([]spec{
			{1, []int64{1, 2}, []uint64{math.Float64bits(1.1), math.Float64bits(1.2)}},
			{10, longTS, longVals},
		})
		p1 := sealWords([]spec{
			{2, []int64{longN * 10, longN*10 + 1}, []uint64{math.Float64bits(2.1), math.Float64bits(2.2)}},
			{10, []int64{longN*10 + 10}, []uint64{math.Float64bits(999)}},
		})
		p2 := sealWords([]spec{
			{5, []int64{longN*10 + 100}, []uint64{math.Float64bits(5.5)}},
		})
		tbl := &Table{parts: store}
		// 故意打乱输入顺序，并设 cutoff=2 裁剪掉 p0 中 sid=1 的 ts=1。
		merged, _, err := tbl.mergeParts(0, []*part{p2, p0, p1}, 2)
		if err != nil || merged == nil {
			t.Fatalf("merge: %v", err)
		}
		got1, err := merged.read(1, 0, math.MaxInt64, nil, new(readBuf))
		if err != nil || !slices.Equal(got1, []Sample{{2, 1.2}}) {
			t.Fatalf("sid 1 after cutoff: %v %v", got1, err)
		}
		got10, err := merged.read(10, 0, math.MaxInt64, nil, new(readBuf))
		if err != nil || len(got10) != longN || got10[0] != (Sample{10, 0.5}) || got10[len(got10)-1] != (Sample{longN*10 + 10, 999}) {
			t.Fatalf("sid 10 len=%d first=%+v last=%+v err=%v", len(got10), got10[0], got10[len(got10)-1], err)
		}
		got2, err := merged.read(2, 0, math.MaxInt64, nil, new(readBuf))
		if err != nil || !slices.Equal(got2, []Sample{{longN * 10, 2.1}, {longN*10 + 1, 2.2}}) {
			t.Fatalf("sid 2: %v %v", got2, err)
		}
		got5, err := merged.read(5, 0, math.MaxInt64, nil, new(readBuf))
		if err != nil || !slices.Equal(got5, []Sample{{longN*10 + 100, 5.5}}) {
			t.Fatalf("sid 5: %v %v", got5, err)
		}

		// 全部过期：不创建任何新 .qvp，也不消费 serial。
		beforeFiles, err := os.ReadDir(filepath.Join(dir, "data"))
		if err != nil {
			t.Fatal(err)
		}
		empty, written, err := tbl.mergeParts(0, []*part{p0, p1, p2}, math.MaxInt64)
		if err != nil || empty != nil || written != 0 {
			t.Fatalf("full-expired merge: merged=%v written=%d err=%v", empty, written, err)
		}
		afterFiles, err := os.ReadDir(filepath.Join(dir, "data"))
		if err != nil || len(afterFiles) != len(beforeFiles) {
			t.Fatalf("full-expired merge created files: before=%d after=%d err=%v", len(beforeFiles), len(afterFiles), err)
		}
	})

	t.Run("exact_boundary_tie_uses_newer_part", func(t *testing.T) {
		dir := t.TempDir()
		opts := Options{FlushInterval: -1, MaxParts: 2, Sync: Synced}
		tbl, err := openTestTable(dir, opts)
		if err != nil {
			t.Fatal(err)
		}
		defer tbl.Close()
		// p0: [1, 10], p1: [10, 20]（maxTs == next.minTs 必须回退 cursorHeap 并保留 p1 的 ts=10）
		if err := tbl.WriteBatch([]Point{{"a", 1, 1}, {"a", 10, 100}}); err != nil {
			t.Fatal(err)
		}
		if err := tbl.Flush(); err != nil {
			t.Fatal(err)
		}
		if err := tbl.WriteBatch([]Point{{"a", 10, 200}, {"a", 20, 20}}); err != nil {
			t.Fatal(err)
		}
		if err := tbl.Flush(); err != nil {
			t.Fatal(err)
		}
		if err := tbl.WriteBatch([]Point{{"a", 30, 30}}); err != nil {
			t.Fatal(err)
		}
		if err := tbl.Flush(); err != nil {
			t.Fatal(err)
		}
		got, err := tbl.Query("a", 0, 100)
		want := []Sample{{1, 1}, {10, 200}, {20, 20}, {30, 30}}
		if err != nil || !slices.Equal(got, want) {
			t.Fatalf("boundary tie: got=%v err=%v want=%v", got, err, want)
		}
	})

	t.Run("variable_kinds_non_overlap", func(t *testing.T) {
		for _, kind := range []columncodec.Kind{columncodec.String, qvp.Dynamic, qvp.Structure} {
			t.Run(fmt.Sprintf("kind_%d", kind), func(t *testing.T) {
				dir := t.TempDir()
				if err := os.Mkdir(filepath.Join(dir, "data"), 0o755); err != nil {
					t.Fatal(err)
				}
				store, err := openPartStore(dir, Options{})
				if err != nil {
					t.Fatal(err)
				}
				defer store.close()
				store.kind = kind
				if kind == qvp.Dynamic || kind == qvp.Structure {
					store.schemaRevision.Store(1)
				}
				var p1Val, p2Val string
				switch kind {
				case columncodec.String:
					p1Val, p2Val = "alpha", "beta"
				case qvp.Dynamic:
					p1Val = testCell(qvp.Cell{Kind: qvp.CellString, Text: "d1"})
					p2Val = testCell(qvp.Cell{Kind: qvp.CellBool, Word: 1})
				case qvp.Structure:
					p1Val = testCell(testObject(qvp.Cell{Kind: qvp.CellNull}))
					p2Val = testCell(testObject(qvp.Cell{Kind: qvp.CellUInt, Word: 7}))
				}
				writePart := func(sid uint32, ts int64, v string) *part {
					w := store.newWriter(0, nil)
					defer w.abort()
					if err := w.addPayload(sid, []int64{ts}, []string{v}); err != nil {
						t.Fatal(err)
					}
					if err := w.finish(); err != nil {
						t.Fatal(err)
					}
					p, err := w.seal()
					if err != nil {
						t.Fatal(err)
					}
					return p
				}
				p1 := writePart(1, 10, p1Val)
				p2 := writePart(1, 20, p2Val)
				p3 := writePart(2, 30, p2Val)
				tbl := &Table{parts: store}
				merged, _, err := tbl.mergeParts(0, []*part{p3, p1, p2}, 0)
				if err != nil || merged == nil {
					t.Fatalf("merge kind %d: %v", kind, err)
				}
				got, err := merged.readText(1, 0, 100, nil, new(readBuf))
				want := []payloadSample{{10, p1Val}, {20, p2Val}}
				if err != nil || !slices.Equal(got, want) {
					t.Fatalf("kind %d sid 1: got=%+v err=%v want=%+v", kind, got, err, want)
				}
				got2, err := merged.readText(2, 0, 100, nil, new(readBuf))
				if err != nil || !slices.Equal(got2, []payloadSample{{30, p2Val}}) {
					t.Fatalf("kind %d sid 2: got=%+v err=%v", kind, got2, err)
				}
			})
		}
	})

	t.Run("write_buffer_budget_merge", func(t *testing.T) {
		dir := t.TempDir()
		opts := Options{
			FlushInterval:     -1,
			MaxParts:          3,
			WriteBufferBytes:  64 << 20,
			MemtableBytes:     1 << 20,
			PartitionInterval: time.Hour,
			Sync:              Synced,
		}
		tbl, err := openTestTable(dir, opts)
		if err != nil {
			t.Fatal(err)
		}
		defer tbl.Close()
		const total = 200_000
		batch := make([]Point, 500)
		for base := 0; base < total; base += len(batch) {
			for i := range batch {
				seq := base + i
				batch[i] = Point{Tag: fmt.Sprintf("m%d", seq%100), Timestamp: int64(seq + 1), Value: float64(seq)}
			}
			if err := tbl.WriteBatch(batch); err != nil {
				t.Fatal(err)
			}
			if (base/len(batch))%100 == 99 {
				if err := tbl.Flush(); err != nil {
					t.Fatal(err)
				}
			}
		}
		if err := tbl.Flush(); err != nil {
			t.Fatal(err)
		}
		if tbl.Stats().Merges == 0 {
			t.Fatalf("expected at least one merge under write buffer budget, stats=%+v", tbl.Stats())
		}
		got, err := tbl.Query("m0", 1, total)
		if err != nil || len(got) != total/100 {
			t.Fatalf("query m0: len=%d err=%v", len(got), err)
		}
		for i, s := range got {
			wantTs := int64(i*100 + 1)
			wantV := float64(i * 100)
			if s.Tms != wantTs || s.V != wantV {
				t.Fatalf("mismatch at %d: got=%+v want=(%d,%v)", i, s, wantTs, wantV)
			}
		}
	})
}

func TestMergeRawValuePassThroughAndMultiRound(t *testing.T) {
	for _, tc := range []struct {
		name string
		kind columncodec.Kind
		prec int
		val  func(i int) uint64
	}{
		{
			name: "float_decimal_prec2",
			kind: columncodec.Float64,
			prec: 2,
			val: func(i int) uint64 {
				if i == 10 {
					return math.Float64bits(math.NaN())
				}
				if i == 11 {
					return 1 << 63 // -0.0
				}
				return math.Float64bits(float64(i%1000) / 100)
			},
		},
		{
			name: "float_raw_prec0",
			kind: columncodec.Float64,
			prec: 0,
			val: func(i int) uint64 {
				return math.Float64bits(float64(i)*1.3333333 + 0.1234567)
			},
		},
		{
			name: "int64",
			kind: columncodec.Int64,
			prec: 0,
			val:  func(i int) uint64 { return uint64(int64(i*7 - 1000)) },
		},
		{
			name: "bool",
			kind: columncodec.Bool,
			prec: 0,
			val:  func(i int) uint64 { return uint64(i & 1) },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.Mkdir(filepath.Join(dir, "data"), 0o755); err != nil {
				t.Fatal(err)
			}
			store, err := openPartStore(dir, Options{FloatPrecision: tc.prec})
			if err != nil {
				t.Fatal(err)
			}
			defer store.close()
			store.kind = tc.kind
			tbl := &Table{parts: store}

			writePart := func(sid uint32, tsStart int64, count int, offset int) *part {
				t.Helper()
				w := store.newWriter(0, nil)
				defer w.abort()
				ts := make([]int64, count)
				words := make([]uint64, count)
				for i := range count {
					ts[i] = tsStart + int64(i*10)
					words[i] = tc.val(offset + i)
				}
				for len(ts) > 0 {
					n := min(len(ts), w.groupRoom())
					if err := w.g.AddWords(sid, ts[:n], words[:n]); err != nil {
						t.Fatal(err)
					}
					ts, words = ts[n:], words[n:]
				}
				if err := w.finish(); err != nil {
					t.Fatal(err)
				}
				p, err := w.seal()
				if err != nil {
					t.Fatal(err)
				}
				return p
			}

			// 第 1 轮：构造每序列 600 行的历史大区（>= mergeRawPassMinRows=256）。
			pA := writePart(1, 0, 300, 0)
			pB := writePart(1, 3000, 300, 300)
			hist, _, err := tbl.mergeParts(0, []*part{pA, pB}, 0)
			if err != nil || hist == nil {
				t.Fatalf("round 1 merge: %v", err)
			}

			// 第 2 轮（无重叠，触发 AddRawValues 直搬）：历史大区 + 新薄区（含混合非十进制）。
			pNew := writePart(1, 6000, 40, 600)
			merged2, _, err := tbl.mergeParts(0, []*part{pNew, hist}, 0)
			if err != nil || merged2 == nil {
				t.Fatalf("round 2 merge: %v", err)
			}
			// 验证重开后 ValidateFrames / 读取均正常，且逐位完全一致。
			reopened, err := store.open(partRef{ID: merged2.id, Partition: merged2.pid})
			if err != nil {
				t.Fatalf("reopen merged2: %v", err)
			}
			got, err := reopened.readWords(1, 0, 10000, nil, new(readBuf))
			if err != nil || len(got) != 640 {
				t.Fatalf("round 2 read: len=%d err=%v", len(got), err)
			}
			for i, s := range got {
				wantTs := int64(i * 10)
				wantW := tc.val(i)
				if s.Tms != wantTs || s.V != wantW {
					t.Fatalf("round 2 bit mismatch at %d: got=(%d,%016x) want=(%d,%016x)", i, s.Tms, s.V, wantTs, wantW)
				}
			}

			// 第 3 轮：长段横跨 cutoff（触发懒解码 DecodeRawWords 裁剪）。
			cutoff := int64(1500) // 裁掉 ts < 1500（前 150 行），保留 [1500, 6390] 共 490 行
			clipped, _, err := tbl.mergeParts(0, []*part{reopened}, cutoff)
			if err != nil || clipped == nil {
				t.Fatalf("cutoff merge: %v", err)
			}
			gotClip, err := clipped.readWords(1, 0, 10000, nil, new(readBuf))
			if err != nil || len(gotClip) != 490 {
				t.Fatalf("cutoff read: len=%d err=%v", len(gotClip), err)
			}
			for i, s := range gotClip {
				idx := i + 150
				if s.Tms != int64(idx*10) || s.V != tc.val(idx) {
					t.Fatalf("cutoff bit mismatch at %d: got=(%d,%016x) want=(%d,%016x)", idx, s.Tms, s.V, int64(idx*10), tc.val(idx))
				}
			}

			// 第 4 轮：时间重叠（走 cursorHeap + useTicks 混合帧）。
			pOverlap := writePart(1, 5990, 20, 700) // 与 pNew 的 [6000, 6390] 重叠
			ov, _, err := tbl.mergeParts(0, []*part{reopened, pOverlap}, 0)
			if err != nil || ov == nil {
				t.Fatalf("overlap merge: %v", err)
			}
			gotOv, err := ov.readWords(1, 5990, 6190, nil, new(readBuf))
			if err != nil || len(gotOv) != 21 {
				t.Fatalf("overlap read: len=%d err=%v", len(gotOv), err)
			}
			// pOverlap.id > reopened.id，所以 [5990, 6180] 由 pOverlap 胜出，6190 来自 reopened。
			for i := range 20 {
				wantW := tc.val(700 + i)
				if gotOv[i].Tms != int64(5990+i*10) || gotOv[i].V != wantW {
					t.Fatalf("overlap winner mismatch at %d: got=(%d,%016x) want=(%d,%016x)", i, gotOv[i].Tms, gotOv[i].V, int64(5990+i*10), wantW)
				}
			}
		})
	}
}
