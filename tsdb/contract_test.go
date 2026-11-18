package tsdb

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/mababaNiubi/variant"
)

// 本文件锁定 qv-lite 的持久化契约（见 docs/optimization-program-2026-11-18/DURABILITY.md）。
//
// 契约要点：
//  1. Write/WriteBatch 返回只表示"被接受进内存"，不代表持久化。
//  2. Query 系接口返回前会执行 batcher.Flush()，此时已接受的批进入 WAL（write+Flush，
//     无 fsync）、新 tag 的 Meta 已 fsync。进程崩溃（非掉电）后这些点可恢复。
//  3. Close 返回后，所有已接受点已写入 WAL 文件（仍无 fsync）；进程崩溃可恢复。
//     掉电安全只覆盖"已提交段"与已 fsync 的 Meta。
//  4. 段文件（.tsb + .idx）是自包含的：删除 WAL 后，已刷入段的点仍可读，且是按时间
//     前缀连续的；未刷入段的尾批会丢失。
//
// 任何改变 WAL/段写入或同步策略的改动都必须先更新 DURABILITY.md，再更新本文件断言。

const (
	contractTableName  = "contract"
	contractTagName    = "sensor"
	contractPointCount = 256
	contractStepNS     = int64(time.Second)
)

// contractConfig 返回一组"小 WAL、短刷新、单分片"的配置，便于在测试里快速制造
// WAL 轮转与段提交。
func contractConfig(dir string, walFileSize int64) Config {
	return Config{
		Path: dir,
		WalConfig: WalConfig{
			MaxFileSize:        walFileSize,
			MaxBufferBatchSize: 256,
		},
		IngestConfig: IngestConfig{
			Shards:          4,
			MaxBatchSize:    128,
			FlushIntervalMs: 1,
			QueueSize:       4,
		},
		MaxStorageTime: 24 * 60 * 60 * 365,
	}
}

func contractBaseTime() int64 { return time.Now().Add(-time.Hour).UnixNano() }

func contractExpected(base int64, n int) []Point {
	out := make([]Point, n)
	for i := 0; i < n; i++ {
		out[i] = Point{Tms: base + int64(i)*contractStepNS, V: variant.New(float64(i))}
	}
	return out
}

func contractWrite(t *testing.T, db *DB, base int64, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		ok, err := db.Write("", contractTagName, base+int64(i)*contractStepNS, variant.New(float64(i)))
		if err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
		if !ok {
			t.Fatalf("write %d rejected", i)
		}
	}
}

func contractQueryRange(base int64, n int) (int64, int64) {
	return base - contractStepNS, base + int64(n+1)*contractStepNS
}

func assertPointsEqual(t *testing.T, got, want []Point) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("point count = %d, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i].Tms != want[i].Tms {
			t.Fatalf("point %d: ts = %d, want %d", i, got[i].Tms, want[i].Tms)
		}
		gv, _ := got[i].V.AsFloat64()
		wv, _ := want[i].V.AsFloat64()
		if gv != wv {
			t.Fatalf("point %d: value = %v, want %v", i, gv, wv)
		}
	}
}

// T-CONTRACT-01：Write 之后立刻查询必须可见（覆盖 AsyncFlush/AsyncCleanup/CloseBuffer
// 的全部 8 种组合，物化与流式两条路径）。
func TestContractVisibility(t *testing.T) {
	for _, asyncFlush := range []bool{false, true} {
		for _, asyncCleanup := range []bool{false, true} {
			for _, closeBuffer := range []bool{false, true} {
				name := fmt.Sprintf("asyncFlush=%v/asyncCleanup=%v/closeBuffer=%v", asyncFlush, asyncCleanup, closeBuffer)
				t.Run(name, func(t *testing.T) {
					cfg := contractConfig(t.TempDir(), 1<<20)
					cfg.AsyncFlush = asyncFlush
					cfg.AsyncCleanup = asyncCleanup
					cfg.WalConfig.CloseBuffer = closeBuffer
					db, err := Open(cfg, context.Background())
					if err != nil {
						t.Fatal(err)
					}
					defer db.Close()

					base := contractBaseTime()
					contractWrite(t, db, base, contractPointCount)
					start, end := contractQueryRange(base, contractPointCount)

					got, err := db.QueryAll("", contractTagName, start, end, nil)
					if err != nil {
						t.Fatalf("QueryAll: %v", err)
					}
					assertPointsEqual(t, got, contractExpected(base, contractPointCount))

					latest, err := db.QueryLatest("", contractTagName)
					if err != nil {
						t.Fatalf("QueryLatest: %v", err)
					}
					if latest == nil || latest.Tms != base+int64(contractPointCount-1)*contractStepNS {
						t.Fatalf("QueryLatest = %+v", latest)
					}

					it, err := db.QueryIter(context.Background(), "", contractTagName, start, end, nil, nil)
					if err != nil {
						t.Fatalf("QueryIter: %v", err)
					}
					defer it.Close()
					var streamed []Point
					for {
						p, ok, err := it.Next()
						if err != nil {
							t.Fatalf("iter: %v", err)
						}
						if !ok {
							break
						}
						streamed = append(streamed, p)
					}
					assertPointsEqual(t, streamed, contractExpected(base, contractPointCount))
				})
			}
		}
	}
}

// runContractChild 以子进程方式运行 TestContractChild。mode 决定子进程在哪个屏障后
// 以退出码 9 结束（模拟进程崩溃，不执行 defer/Close）。base 通过环境变量传给子进程，
// 保证父子两侧使用同一时间原点。
func runContractChild(t *testing.T, mode, dir string, points int, base int64) {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestContractChild$", "-test.timeout=3m")
	cmd.Env = append(os.Environ(),
		"QV_CONTRACT_CHILD="+mode,
		"QV_CONTRACT_DIR="+dir,
		"QV_CONTRACT_POINTS="+fmt.Sprint(points),
		"QV_CONTRACT_BASE="+fmt.Sprint(base),
	)
	out, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("child %q exited 0, want crash exit 9\n%s", mode, out)
	}
	exitErr, ok := err.(*exec.ExitError)
	if !ok || exitErr.ExitCode() != 9 {
		t.Fatalf("child %q failed unexpectedly: %v\n%s", mode, err, out)
	}
}

// TestContractChild 是崩溃模拟的子进程入口；只有设置了 QV_CONTRACT_CHILD 时才执行。
func TestContractChild(t *testing.T) {
	mode := os.Getenv("QV_CONTRACT_CHILD")
	if mode == "" {
		t.Skip("child helper for contracts; driven by TestContractCrash*")
	}
	dir := os.Getenv("QV_CONTRACT_DIR")
	points := contractPointCount
	if raw := os.Getenv("QV_CONTRACT_POINTS"); raw != "" {
		if _, err := fmt.Sscan(raw, &points); err != nil {
			t.Fatalf("bad QV_CONTRACT_POINTS %q: %v", raw, err)
		}
	}
	cfg := contractConfig(dir, 1<<20)
	base := contractBaseTime()
	if raw := os.Getenv("QV_CONTRACT_BASE"); raw != "" {
		if _, err := fmt.Sscan(raw, &base); err != nil {
			t.Fatalf("bad QV_CONTRACT_BASE %q: %v", raw, err)
		}
	}
	db, err := Open(cfg, context.Background())
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	contractWrite(t, db, base, points)

	// 查询屏障：返回后这些点应已进入 WAL。
	start, end := contractQueryRange(base, points)
	got, err := db.QueryAll("", contractTagName, start, end, nil)
	if err != nil || len(got) != points {
		t.Fatalf("barrier query: len=%d err=%v", len(got), err)
	}

	switch mode {
	case "crash-after-query":
		os.Exit(9)
	case "close-then-crash":
		if err := db.Close(); err != nil {
			t.Fatalf("close: %v", err)
		}
		os.Exit(9)
	default:
		t.Fatalf("unknown child mode %q", mode)
	}
}

// T-CONTRACT-02：查询屏障后进程崩溃，重启后这些点必须可恢复（进程崩溃级，非掉电）。
func TestContractCrashAfterQueryBarrier(t *testing.T) {
	dir := t.TempDir()
	base := contractBaseTime()
	runContractChild(t, "crash-after-query", dir, contractPointCount, base)

	db, err := Open(contractConfig(dir, 1<<20), context.Background())
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer db.Close()

	start, end := contractQueryRange(base, contractPointCount)
	got, err := db.QueryAll("", contractTagName, start, end, nil)
	if err != nil {
		t.Fatalf("query after crash: %v", err)
	}
	assertPointsEqual(t, got, contractExpected(base, contractPointCount))
}

// T-CONTRACT-03：Close 返回后进程崩溃，重启后全部点必须从 WAL 回放恢复。
func TestContractCrashAfterClose(t *testing.T) {
	dir := t.TempDir()
	base := contractBaseTime()
	runContractChild(t, "close-then-crash", dir, contractPointCount, base)

	db, err := Open(contractConfig(dir, 1<<20), context.Background())
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer db.Close()

	start, end := contractQueryRange(base, contractPointCount)
	got, err := db.QueryAll("", contractTagName, start, end, nil)
	if err != nil {
		t.Fatalf("query after crash: %v", err)
	}
	assertPointsEqual(t, got, contractExpected(base, contractPointCount))
}

// T-CONTRACT-04：段文件自包含。制造多次 WAL 轮转与段提交后关闭，删除全部 WAL，
// 重开后已刷入段的点必须按时间前缀连续且值正确；丢失的只能是未刷入段的尾批。
func TestContractSegmentsSurviveWALDeletion(t *testing.T) {
	dir := t.TempDir()
	const points = 6000 // 小 WAL（32KiB）下足以触发多次轮转与段提交
	cfg := contractConfig(dir, 32<<10)
	cfg.AsyncFlush = false

	db, err := Open(cfg, context.Background())
	if err != nil {
		t.Fatal(err)
	}
	base := contractBaseTime()
	contractWrite(t, db, base, points)
	start, end := contractQueryRange(base, points)
	before, err := db.QueryAll("", contractTagName, start, end, nil)
	if err != nil {
		t.Fatalf("query before close: %v", err)
	}
	if len(before) != points {
		t.Fatalf("before close: %d points, want %d", len(before), points)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	// 必须有段文件，否则本用例没有意义。
	segments, err := filepath.Glob(filepath.Join(dir, DefaultTableName, "data", "*.tsb"))
	if err != nil {
		t.Fatal(err)
	}
	if len(segments) == 0 {
		t.Fatalf("no segment produced; flush did not run")
	}

	walFiles, err := filepath.Glob(filepath.Join(dir, DefaultTableName, "wal", "*.wal"))
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range walFiles {
		if err := os.Remove(f); err != nil {
			t.Fatalf("remove wal %s: %v", f, err)
		}
	}

	db2, err := Open(contractConfig(dir, 32<<10), context.Background())
	if err != nil {
		t.Fatalf("reopen without wal: %v", err)
	}
	defer db2.Close()
	after, err := db2.QueryAll("", contractTagName, start, end, nil)
	if err != nil {
		t.Fatalf("query after wal deletion: %v", err)
	}
	if len(after) == 0 {
		t.Fatal("no points recovered from segments alone")
	}
	expected := contractExpected(base, points)
	// 已刷段的点必须是写入序列的连续前缀。
	assertPointsEqual(t, after, expected[:len(after)])
	// 尾批最多一个 WAL 文件；丢失量必须受控。
	if lost := points - len(after); lost > points/4 {
		t.Fatalf("lost %d/%d points after deleting WAL; tail exceeded one WAL file", lost, points)
	}
	// 重开后还能继续写。
	if ok, err := db2.Write("", contractTagName, base+int64(points+1)*contractStepNS, variant.New(1.0)); err != nil || !ok {
		t.Fatalf("write after recovery: ok=%v err=%v", ok, err)
	}
}
