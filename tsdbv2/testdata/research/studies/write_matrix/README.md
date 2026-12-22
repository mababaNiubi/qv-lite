# V2 write matrix and merge evaluation

One process and one fresh database per case. The probe is the one in
`../write_pprof/probe_test.go`, extended with the OS peak working set, the live
heap at the end of the drain and per-merge wall time, so throughput, process
CPU and memory come from the same run. Results and the bottleneck reading are in
`../../../../WRITE_PATH_RESEARCH.md` (2026-12-11).

## What each run records

- `FeedNS`, `PublishNS`, `FlushNS`, `SyncNS`, process CPU over the drain;
- peak working set before the run and at the end of the drain, end-of-drain
  `HeapAlloc`/`HeapInuse`/`Sys`, `GCCPUFraction`, total allocation;
- per table: commits, parts, merges, part/merge bytes, write-budget peak,
  seal wait, API calls, ingest blocks, WAL frames;
- per online merge: wall time and input rows, recorded by an overlay of
  `internal/engine/merge.go` (the production file is untouched);
- CPU traces, allocation and mutex leaves, and block time while the graph is
  sampled at 100 Hz.

The case matrix is unchanged from the 139d581 profile: `dense`,
`dense-small`, `dense-late`, `high`, `high-no-merge`, `high-large`,
`high-budget`, `high-writers`, `shared`, `field`.

## Environment

Windows amd64, Go 1.26.5, `GOMAXPROCS=4`, `GOGC=100`, `GOMEMLIMIT=off`,
`Synced`, `FlushInterval=-1`, default one-hour partitions, 20,000,000 points per
case, 512 points per batch unless the case says otherwise.

**Absolute numbers are tied to the machine state of the day.** The archived
`139d581` matrix binary, re-run on 2026-12-11, reproduces its own dense case at
0.867 s / CPU 1.578 s while the 2026-12-08 record says 1.719 s / CPU 2.938 s.
Compare cases inside one matrix, not against older records.

## Commands

```powershell
# 20M matrix: profile pass, timing pass in reverse order, single-point pass
python -B tsdbv2/testdata/research/studies/write_matrix/matrix.py bin/audit/v2-write-matrix-7546da2
python -B tsdbv2/testdata/research/studies/write_matrix/matrix.py bin/audit/v2-write-matrix-7546da2 --no-build --timing-only --cases field shared high-writers high-budget high-large high-no-merge high dense-late dense-small dense
python -B tsdbv2/testdata/research/studies/write_matrix/matrix.py bin/audit/v2-write-matrix-7546da2 --no-build --single --cases dense high high-budget shared

# steady state: 60M and 120M with and without merges
python -B tsdbv2/testdata/research/studies/write_matrix/matrix.py bin/audit/v2-merge-steady-60m --points 60000000 --cases high high-no-merge
python -B tsdbv2/testdata/research/studies/write_matrix/matrix.py bin/audit/v2-merge-steady-60m --no-build --points 60000000 --timing-only --cases high-no-merge high
python -B tsdbv2/testdata/research/studies/write_matrix/matrix.py bin/audit/v2-merge-steady-120m --points 120000000 --timing-only --cases high-no-merge high

# levers: table density, budget interaction, prepared tags
python -B tsdbv2/testdata/research/studies/write_matrix/matrix.py bin/audit/v2-eval-120m-m64 --points 120000000 --memtable 67108864 --timing-only --cases high
python -B tsdbv2/testdata/research/studies/write_matrix/matrix.py bin/audit/v2-eval-120m-m128 --points 120000000 --memtable 134217728 --timing-only --cases high
python -B tsdbv2/testdata/research/studies/write_matrix/matrix.py bin/audit/v2-eval-60m-m64 --points 60000000 --memtable 67108864 --timing-only --cases high
python -B tsdbv2/testdata/research/studies/write_matrix/matrix.py bin/audit/v2-eval-60m-m64-budget --points 60000000 --memtable 67108864 --timing-only --cases high-budget
python -B tsdbv2/testdata/research/studies/write_matrix/matrix.py bin/audit/v2-eval-handles-60m --points 60000000 --handles --timing-only --cases high high-writers
python -B tsdbv2/testdata/research/studies/write_matrix/matrix.py bin/audit/v2-eval-zstd-fast-60m --points 60000000 --zstd-fast --timing-only --cases high
python -B tsdbv2/testdata/research/studies/write_matrix/matrix.py bin/audit/v2-eval-writeref-20m --points 20000000 --single --handles --timing-only --cases dense high high-budget

python -B tsdbv2/testdata/research/studies/write_matrix/summarize.py bin/audit/v2-write-matrix-7546da2
python -B tsdbv2/testdata/research/studies/write_matrix/levers.py
```

`--points` rebuilds the probe for a longer run; above 20M it also raises the
`high-no-merge` control to `MaxParts=1_000_000` so the control stays
merge-free. `--memtable` sets `Options.MemtableBytes` for that build.
`--handles` resolves each tag once with `PrepareTags` and writes float batches
through `WriteBatchRefs`. `--zstd-fast` forces the part encoder to
`zstd.SpeedFastest` instead of the default level. The driver reuses the 20M BDG
panel already built under `bin/audit/write-pprof-20m-139d581` and verifies its
SHA-256 before use.

## Tag probe-table benchmark

`resolve_layout_test.go.in` is the benchmark used to compare the catalog probe
layouts. Overlay it into the engine package and run it:

```powershell
$root = (Get-Location).Path
$map = @{ Replace = @{
    "$root\tsdbv2\internal\engine\resolve_bench_test.go" = "$root\tsdbv2\testdata\research\studies\write_matrix\resolve_layout_test.go.in"
} }
New-Item -ItemType Directory -Force -Path bin/audit/v2-resolve-bench | Out-Null
$map | ConvertTo-Json -Depth 4 | Set-Content bin/audit/v2-resolve-bench/overlay.json
$env:GOCACHE = (Resolve-Path .gocache).Path
go test -overlay bin/audit/v2-resolve-bench/overlay.json -run '^$' -bench '^BenchmarkResolve$' -benchtime=3000000x -count=5 ./tsdbv2/internal/engine
```

Results are in `resolve-layout-results.json`.

## WAL write timing

The existing `TestBlockTimes` (gated by `QV2_AB=1`) reports the per-block worker
time and the WAL write at its end. The checked-in `wal-write-results.json` adds
an 8192-point block to its scenario list through an overlay:

```powershell
$env:QV2_AB = '1'
go test -run '^TestBlockTimes$' -v ./tsdbv2/internal/engine
```

Results are in `wal-write-results.json`.

## Results checked in

`matrix-results.json` (20M matrix), `steady-60m-results.json`,
`steady-120m-results.json`, `lever-results.json` (density, budget, handles,
zstd), `resolve-layout-results.json` (probe layouts), `wal-write-results.json`
(block sizes and WAL write time), `writeref-results.json` (single-point
`Write` vs `WriteRef`).
`levers.py` reads the local audit directories and regenerates the last file.

## Sanity checks

Every case reopens the database and checks 48-195 points against the input
(float values bit for bit, typed values by type and string). A case fails the
run if the checks or the batch/single-point call counts do not match. The
summary asserts the sample parser sums to the profile total before reporting
stage shares.
