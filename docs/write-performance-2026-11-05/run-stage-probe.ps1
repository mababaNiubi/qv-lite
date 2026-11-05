param(
    [int]$Points = 500000,
    [int]$Rounds = 2,
    [ValidateSet('all','warm512','warm1536','new512','late512','dense512')][string]$OnlyCase = 'all',
    [switch]$PrepareOnly,
    [switch]$BuildOnly
)

$ErrorActionPreference = 'Stop'
$repo = (Resolve-Path (Join-Path $PSScriptRoot '../..')).Path
$build = Join-Path $repo 'bin/stage-probe'
$output = Join-Path $PSScriptRoot 'evidence/bottleneck'
$null = New-Item -ItemType Directory -Path $build,$output -Force
$utf8 = New-Object System.Text.UTF8Encoding($false)
# The overlay sources are fragments of tsdb, not a standalone package.
# Keep repository-wide go test ./... from discovering this scratch directory.
[IO.File]::WriteAllText((Join-Path $build 'go.mod'), 'module qvlite-stage-probe-scratch' + [char]10, $utf8)
$nl = [string][char]10
$tab = [string][char]9
$replace = @{}

# Fail on source drift. All code below is built in bin/ through go -overlay.
function Insert([ref]$text, [string]$marker, [string]$extra, [switch]$After) {
    $i = $text.Value.IndexOf($marker, [StringComparison]::Ordinal)
    if ($i -lt 0 -or $text.Value.IndexOf($marker, $i + $marker.Length, [StringComparison]::Ordinal) -ge 0) {
        throw "Expected one source match: $marker"
    }
    if ($After) { $text.Value = $text.Value.Insert($i + $marker.Length, $nl + $extra) }
    else { $text.Value = $text.Value.Insert($i, $extra + $nl) }
}
function Read-Source([string]$name) {
    [IO.File]::ReadAllText((Join-Path $repo "tsdb/$name")).Replace([string][char]13 + [char]10, $nl)
}
function Save-Overlay([string]$name, [string]$content) {
    $target = Join-Path $build $name
    [IO.File]::WriteAllText($target, $content, $utf8)
    $replace[(Join-Path $repo "tsdb/$name")] = $target
}

$table = Read-Source 'table.go'
$prepare = 'runs, err := s.batcher.prepareRawWriteBatch(batch)'
Insert ([ref]$table) $prepare 'probeStart := probeNow()'
Insert ([ref]$table) $prepare 'probeEnd("prepare", probeStart)' -After
foreach ($call in @('results, err := s.walFile.WriteRuns(runs)', 'results, err = s.walFile.WriteRuns(runs)')) {
    Insert ([ref]$table) $call 'probeStart = probeNow()'
    Insert ([ref]$table) $call 'probeEnd("wal_write_attempt", probeStart)' -After
}
Insert ([ref]$table) 'if flushErr := s.flushBlocking(); flushErr != nil {' 'fullStart := probeNow()'
Insert ([ref]$table) 'results, err = s.walFile.WriteRuns(runs)' 'probeEnd("wal_full_wait_and_drain", fullStart)'
Insert ([ref]$table) 's.queryMute.Lock()' 'probeStart := probeNow()'
Insert ([ref]$table) 's.queryMute.Lock()' 'probeEnd("query_write_lock_wait", probeStart)' -After
Insert ([ref]$table) 'entries = make([]flushEntry, 0, 4096)' 'probeStart = probeNow()'
Insert ([ref]$table) 'if len(entries) == 0 {' 'probeEnd("late_collect", probeStart)'
Insert ([ref]$table) 'sort.SliceStable(entries, func(i, j int) bool {' 'probeStart = probeNow()'
$sortEnd = 'return entries[i].timestamp < entries[j].timestamp' + $nl + $tab + $tab + '})'
Insert ([ref]$table) $sortEnd 'probeEnd("late_sort", probeStart)' -After
Insert ([ref]$table) ('if needsSort {' + $nl + $tab + $tab + 'for i := range entries {') 'probeStart = probeNow()'
Insert ([ref]$table) ($nl + $tab + 'if processErr != nil {') ($nl + $tab + 'probeEnd("feed_columns", probeStart)')
Insert ([ref]$table) '// Flush remaining encoder data to disk.' 'probeStart = probeNow()'
Insert ([ref]$table) '// Commit the data segments and truncate the consumed WAL files.' 'probeEnd("finish_touched_columns", probeStart)'
$commit = 'err = s.fragmentation.CommitTransactionFileSegment()'
Insert ([ref]$table) $commit 'probeStart = probeNow()'
Insert ([ref]$table) $commit 'probeEnd("segment_commit", probeStart)' -After
$table += @'

// Used only by the stage probe. Snapshots are taken at quiescent boundaries.
// Durations are accumulated elapsed time per goroutine, not CPU or wall shares.
type stageCounter struct { ns, calls atomic.Int64 }
var probeStages = func() map[string]*stageCounter {
    m := make(map[string]*stageCounter)
    for _, k := range []string{"prepare","meta_write_sync","meta_sync","wal_write_attempt","wal_full_wait_and_drain","query_write_lock_wait","late_collect","late_sort","feed_columns","finish_touched_columns","segment_commit"} {
        m[k] = new(stageCounter)
    }
    return m
}()
func probeNow() time.Time { return time.Now() }
func probeEnd(k string, start time.Time) {
    elapsed := time.Since(start)
    counter := probeStages[k]
    counter.ns.Add(elapsed.Nanoseconds())
    counter.calls.Add(1)
}
func probeSnapshot() map[string][2]int64 {
    out := make(map[string][2]int64, len(probeStages))
    for k, counter := range probeStages {
        out[k] = [2]int64{counter.ns.Load(),counter.calls.Load()}
    }
    return out
}
type probeMetric struct { MS float64 `json:"ms"`; Calls int64 `json:"calls"` }
func probeDelta(before map[string][2]int64) map[string]probeMetric {
    after := probeSnapshot()
    out := make(map[string]probeMetric, len(after))
    for k, end := range after {
        start := before[k]
        out[k] = probeMetric{float64(end[0]-start[0])/1e6,end[1]-start[1]}
    }
    return out
}
'@
Save-Overlay 'table.go' $table

$meta = Read-Source 'table_meta.go'
Insert ([ref]$meta) 'if _, err := s.file.Write(s.pending); err != nil {' 'probeStart := probeNow()'
Insert ([ref]$meta) 'if err := s.file.Sync(); err != nil {' 'syncStart := probeNow()'
Insert ([ref]$meta) 's.pending = s.pending[:0]' ('probeEnd("meta_sync", syncStart)' + $nl + 'probeEnd("meta_write_sync", probeStart)')
Save-Overlay 'table_meta.go' $meta

$matrix = Read-Source 'production_write_bench_test.go'
Insert ([ref]$matrix) 'blocksBefore := matrixLogicalBlocks(table)' 'probeBefore := probeSnapshot()'
Insert ([ref]$matrix) 'drained := time.Since(start)' 'probeMetrics := probeDelta(probeBefore)' -After
Insert ([ref]$matrix) 'result := map[string]any{' '"stage_probe": probeMetrics,' -After
Save-Overlay 'production_write_bench_test.go' $matrix
$overlay = Join-Path $build 'overlay.json'
[IO.File]::WriteAllText($overlay, (@{ Replace = $replace } | ConvertTo-Json), $utf8)
if ($PrepareOnly) { Write-Output $overlay; return }

Push-Location $repo
try {
    $exe = Join-Path $build 'stage.test.exe'
    $env:GOCACHE = Join-Path $repo '.gocache'
    $env:GOMAXPROCS = '8'
    $env:GOGC = '100'
    & go test -c -overlay $overlay -o $exe ./tsdb
    if ($LASTEXITCODE -ne 0) { throw 'Stage probe compilation failed.' }
    if ($BuildOnly) { Write-Output $exe; return }

    $env:QV_WRITE_MATRIX = '1'
    $env:QV_MATRIX_POINTS = "$Points"
    $env:QV_MATRIX_ROUNDS = "$Rounds"
    $env:QV_MATRIX_HEAP_PROFILE = ''
    $cases = @(
        @{id='warm512'; scenario='tags100000'; limit='512MiB'},
        @{id='warm1536'; scenario='tags100000'; limit='1536MiB'},
        @{id='new512'; scenario='new_tags100000'; limit='512MiB'},
        @{id='late512'; scenario='late2pct_tags10000'; limit='512MiB'},
        @{id='dense512'; scenario='tags10000'; limit='512MiB'}
    )
    foreach ($case in $cases) {
        if ($OnlyCase -eq 'all' -and $case.id -eq 'dense512') { continue }
        if ($OnlyCase -ne 'all' -and $case.id -ne $OnlyCase) { continue }
        $env:GOMEMLIMIT = $case.limit
        $env:QV_MATRIX_SCENARIOS = $case.scenario
        $log = Join-Path $output ("stage-" + $case.id + ".txt")
        & $exe '-test.run=^TestProductionWriteMatrix$' '-test.v' '-test.timeout=20m' 2>&1 | Tee-Object -FilePath $log
        if ($LASTEXITCODE -ne 0 -or !(Select-String -LiteralPath $log -Pattern 'MATRIX_JSON .*"stage_probe":' -Quiet)) {
            throw "Stage probe failed or produced no stage metrics: $log"
        }
    }
} finally {
    Pop-Location
}
