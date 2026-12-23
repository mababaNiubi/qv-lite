# Go hybrid text+BWT container prototype (T2048/short64)

This is the Go implementation of the research container (not production code yet).

- `xz`-independent BWT compression uses system **libbz2** via cgo (same bzip2 codec as Python prototype); requires CGO enabled, `gcc`, libbz2 headers/library, and runtime `libbz2-1.dll` in PATH.
- Build (from qv-lite root):
  ```
  set PATH=C:\ProgramData\mingw64\mingw64\opt\bin;%PATH%
  go build -o bin/audit/vm-compare-20261223/hybrid_go.exe ./bin/audit/vm-compare-20261223/go_impl
  ```
- Run:
  ```
  hybrid_go.exe <PAN1> [blob-out.tbsg] [comma-separated query sids]
  ```
  It builds the T=2048 long-own-stream / short-64-group text+BWT container, verifies every value and timestamp, and optionally queries full value+timestamp for sample sids.
- `textfmt.go` reproduces Python `repr(float)` shortest-decimal formatting so Go/Python value text and bzip2 sizes match.
- Current cgo include/lib paths in `bz2.go` are machine-specific; port/vendor libbz2 before production use.
- Missing: WAL/recovery/FS accounting, range queries, time-block index tuning, P99/cache/concurrency, error performance tuning, raw/NaN fallback.
