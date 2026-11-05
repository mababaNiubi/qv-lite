$ErrorActionPreference = 'Stop'
$repo = (Resolve-Path (Join-Path $PSScriptRoot '../..')).Path
$outDir = Join-Path $PSScriptRoot 'evidence/bottleneck'
New-Item -ItemType Directory -Force $outDir | Out-Null
$env:GOCACHE = Join-Path $repo '.gocache'
$env:GOMAXPROCS = '8'
$env:GOGC = '100'
$env:QV_WRITE_MATRIX = '1'
$env:QV_MATRIX_POINTS = '500000'

function Measure-Case([string]$Name, [string]$Scenario, [string]$Limit, [int]$Rounds = 3, [switch]$Profile) {
    $env:GOMEMLIMIT = $Limit
    $env:QV_MATRIX_SCENARIOS = $Scenario
    $env:QV_MATRIX_ROUNDS = "$Rounds"
    $env:QV_MATRIX_HEAP_PROFILE = ''
    $testArgs = @('-test.run=^TestProductionWriteMatrix$', '-test.v', '-test.timeout=10m')
    if ($Profile) {
        $env:QV_MATRIX_HEAP_PROFILE = Join-Path $outDir "$Name.heap.pprof"
        $testArgs += "-test.cpuprofile=$(Join-Path $outDir "$Name.cpu.pprof")"
        $testArgs += "-test.blockprofile=$(Join-Path $outDir "$Name.block.pprof")"
    }
    $logPath = Join-Path $outDir "$Name.txt"
    & './bin/write-bottleneck.test.exe' @testArgs > $logPath 2>&1
    if ($LASTEXITCODE -ne 0) { Get-Content $logPath -Tail 15; throw "$Name failed" }
    if ((Select-String -LiteralPath $logPath -Pattern 'MATRIX_JSON ' | Measure-Object).Count -ne $Rounds) { throw "$Name did not run $Rounds rounds" }
    Write-Output "Finished $Name"
}

Push-Location $repo
try {
    & go test -c -o bin/write-bottleneck.test.exe ./tsdb
    if ($LASTEXITCODE -ne 0) { throw 'Diagnostic build failed' }
    Measure-Case '10k-512' tags10000 512MiB
    Measure-Case '100k-512-a' tags100000 512MiB
    Measure-Case '100k-1536-a' tags100000 1536MiB
    Measure-Case '100k-1536-b' tags100000 1536MiB
    Measure-Case '100k-512-b' tags100000 512MiB
    Measure-Case 'sparse-512' registered100000_active10000 512MiB
    Measure-Case 'sparse-1536' registered100000_active10000 1536MiB
    Measure-Case 'new-512' new_tags100000 512MiB 2
    Measure-Case 'late-512' late2pct_tags10000 512MiB
    Measure-Case 'profile-100k-512' tags100000 512MiB 3 -Profile
    Measure-Case 'profile-100k-1536' tags100000 1536MiB 3 -Profile
    Measure-Case 'profile-late-512' late2pct_tags10000 512MiB 3 -Profile
} finally {
    Pop-Location
}
