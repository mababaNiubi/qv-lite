param(
    [ValidateSet('baseline', 'current', 'lean', 'reuse')][string]$Variant = 'current',
    [ValidateSet('matrix', 'wal', 'memory', 'tests')][string]$Mode = 'matrix',
    [int]$Points = 500000,
    [int]$Rounds = 3,
    [string]$Scenarios = '',
    [string]$MemoryLimit = '512MiB',
    [string]$OutputName = ''
)

$ErrorActionPreference = 'Stop'
$repo = (Resolve-Path (Join-Path $PSScriptRoot '../..')).Path
$evidence = Join-Path $PSScriptRoot 'evidence'
$env:GOCACHE = Join-Path $repo '.gocache'
$env:GOMAXPROCS = '8'
$env:GOMEMLIMIT = $MemoryLimit # Go runtime soft target, NOT an RSS or hard cap.
$env:QV_WRITE_MATRIX = '1'
$env:QV_MATRIX_POINTS = "$Points"
$env:QV_MATRIX_ROUNDS = "$Rounds"
$env:QV_MATRIX_SCENARIOS = $Scenarios
$env:QV_INGEST_REUSE = 'measure'

Push-Location $repo
try {
    $replacements = @{}
    if ($Variant -eq 'baseline') {
        $sources = @{
            'segment_compression_timestamp.go' = 'baseline_timestamp.go.txt'
            'segment_compression_adapt_column.go' = 'baseline_adapt.go.txt'
            'write_batcher.go' = 'baseline_write_batcher.go.txt'
            'write_batcher_buffer.go' = 'baseline_write_batcher_buffer.go.txt'
            'table.go' = 'baseline_table.go.txt'
            'write_batcher_memory_test.go' = 'baseline_write_batcher_memory_test.go.txt'
        }
        foreach ($source in $sources.Keys) {
            $replacements[(Join-Path $repo "tsdb/$source")] = Join-Path $evidence $sources[$source]
        }
    } elseif ($Variant -in @('lean', 'reuse')) {
        $replacements[(Join-Path $repo 'tsdb/segment_compression_timestamp.go')] = Join-Path $evidence 'candidate_timestamp.go.txt'
        $replacements[(Join-Path $repo 'tsdb/segment_compression_adapt_column.go')] = Join-Path $evidence 'candidate_adapt.go.txt'
        if ($Variant -eq 'reuse') {
            $replacements[(Join-Path $repo 'tsdb/write_batcher.go')] = Join-Path $evidence 'candidate_write_batcher_reuse.go.txt'
            $replacements[(Join-Path $repo 'tsdb/write_batcher_buffer.go')] = Join-Path $evidence 'candidate_write_batcher_buffer.go.txt'
            $env:QV_INGEST_REUSE = 'require'
        }
    }
    $buildArgs = @('test', '-c', '-o', "bin/write-$Variant.test.exe")
    if ($replacements.Count -gt 0) {
        $overlay = Join-Path $evidence "$Variant-overlay.json"
        [System.IO.File]::WriteAllText($overlay, (@{ Replace = $replacements } | ConvertTo-Json), (New-Object System.Text.UTF8Encoding($false)))
        $buildArgs += @('-overlay', $overlay)
    }
    $buildArgs += './tsdb'
    & go @buildArgs
    if ($LASTEXITCODE -ne 0) { throw 'Test build failed' }

    $testArgs = @('-test.v', '-test.timeout=20m')
    switch ($Mode) {
        matrix { $testArgs += '-test.run=^TestProductionWriteMatrix$' }
        wal { $testArgs += @('-test.run=^$', '-test.bench=^BenchmarkWALPartitionExperiment$', '-test.benchtime=30x', '-test.count=3', '-test.benchmem') }
        memory { $testArgs += '-test.run=^TestTableBatcherSparseGenerationMemory$' }
        tests {
            if ($Variant -eq 'baseline') { throw 'The stall regression test intentionally fails on the baseline.' }
            $env:QV_WRITE_MATRIX = ''
            $env:QV_INGEST_REUSE = ''
        }
    }
    if ($OutputName -eq '') { $OutputName = "$Variant-$Mode.txt" }
    if ([System.IO.Path]::GetFileName($OutputName) -ne $OutputName) { throw 'OutputName must be a filename, not a path.' }
    & "./bin/write-$Variant.test.exe" @testArgs 2>&1 | Tee-Object -FilePath (Join-Path $evidence $OutputName)
    if ($LASTEXITCODE -ne 0) { throw 'Test/experiment failed; inspect the output.' }
} finally {
    Pop-Location
}
