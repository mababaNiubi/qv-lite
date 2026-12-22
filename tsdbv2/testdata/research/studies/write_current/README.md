# Current V2 write and compression probe

This directory records the 2026-12-22 baseline (`2d82f59`) measurement of the
current V2 write and compression path. No production source was changed:
`probe_test.go.in` is injected into `internal/engine` only through `go test
-overlay`. The test uses the public `Database` write/flush/sync facade, reads
back a sample of points (bit-for-bit for floats) after reopening, and only uses
internal handles for timestamps, I/O counters, profiles and commit-phase
instruments.

## What is measured

- `online`: 20,000,000 points, 512 points/batch, `Synced`, `FlushInterval=-1`,
  `MemtableBytes=32 MiB`, `MaxParts=32`, `IngestBlock=2048`,
  `GOMAXPROCS=4`, `GOGC=100`. Ten cases cross shape (`dense` = 16 series,
  `high` = 50,000 series), value (`dec2` exact decimal grid with precision 2,
  `raw` same values with precision 0, `noise` SplitMix64 random finite
  Float64 bits), prepared handles, merge on/off and an internal-only
  `noCompress` counterfactual. Every case is one fresh DB and one process.
- `flush`: 20,000,000 points are loaded into one in-memory table with
  `MemtableBytes=1 GiB` and `MaxParts=1_000_000`, then only the final
  `Flush`/commit is timed. `w0-timing` uses the default serial Zstd path,
  `w4-timing` sets `CompressWorkers=4`, and `plain-timing` sets the internal
  `partStore.noCompress` test flag (outer Zstd disabled; QVC value encoding
  still runs). This isolates encoding/compression/archive costs from ingest.
- `frames.py` parses every committed `QVA1`/`QVP2` extent and summarizes frame
  count, codec (`plain` vs `zstd`), raw payload bytes and stored bytes.
  `summarize.py` joins timing runs, frame stats and CPU-profile attribution
  into `summary.json`.

## Layout and reproduction

```powershell
# Build and run the 20M online matrix (three timing rounds interleaved across
# cases + one CPU-profile pass per case). Add a second set and pass both to
# summarize.py as below to get six timing rounds.
python -B tsdbv2/testdata/research/studies/write_current/run.py bin/audit/v2-write-current-20261222 --suite online --points 20000000 --online-reps 3 --keep-db

# Isolated 20M flush/compression matrix (3 interleaved timing rounds per
# variant + one profile pass per shape).
python -B tsdbv2/testdata/research/studies/write_current/run.py bin/audit/v2-write-current-20261222 --suite flush --flush-points 20000000 --flush-reps 3 --no-build

# Optional second interleaved timing set (as run for the record).
python -B tsdbv2/testdata/research/studies/write_current/run.py bin/audit/v2-write-current-final-20261222 --suite online --points 20000000 --online-reps 3 --keep-db
python -B tsdbv2/testdata/research/studies/write_current/run.py bin/audit/v2-write-current-final-20261222 --suite flush --flush-points 20000000 --flush-reps 3 --no-build

# Regenerate the checked-in summary (profiles are read from the first run set).
python -B tsdbv2/testdata/research/studies/write_current/summarize.py
```

The run directories are ignored (`bin/audit/`), keep raw `result.json`,
`cpu.pprof`, `allocs.pprof`, `block.pprof`, `mutex.pprof`, pprof text reports,
`frames.json`, and the per-job pprof reports. `summary.json` is the compact
checked-in record. `--resume` skips jobs that already have `result.json`;
`--keep-db` keeps each online job's DB files (use `frames.py` on them again if
needed).

## Reading caveats

The host had intermittent external CPU load during the measurement window
(`Win32_Processor.LoadPercentage` sampled between 24% and 100%, with 8 logical
CPUs and `GOMAXPROCS=4`). Therefore:

- the timing table uses the median of six interleaved clean runs (two run sets)
  and reports the full min-max range; absolute wall times are not comparable to
  a quiet machine;
- CPU time and pprof on-CPU samples are used for bottleneck attribution;
  pprof on Windows can include syscall/stack-accounting overhead, so only
  within-profile shares and relative sizes are used;
- `plain-timing`/`high-noise-plain` are counterfactuals using an internal test
  flag (`noCompress`), not a public option. `high-raw` is not a high-entropy
  case: `columncodec` still detects the shared 2-decimal grid with
  `FloatPrecision=0`.

The detailed findings and prediction-vs-result discussion are in
`../../../../WRITE_PATH_RESEARCH.md` (2026-12-22 entry).
