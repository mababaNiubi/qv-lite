param(
    [ValidateSet('Build','Verify','Matrix','Race','Suite')][string]$Mode = 'Verify',
    [switch]$UseBuilt,
    [ValidateRange(1,2147483647)][int[]]$Cardinalities = @(10000,100000),
    [ValidateSet('float','int','bool','string','map')][string[]]$Kinds = @('float','int','bool','string','map'),
    [ValidateSet('regular','jitter')][string[]]$Cadences = @('regular','jitter'),
    [ValidateSet('cyclic','burst8')][string[]]$Layouts = @('cyclic'),
    [int]$Points = 800000, [int]$Rounds = 2, [int]$Pairs = 2,
    [string]$MemoryLimit = '512MiB', [ValidateSet('100','off')][string]$GCSetting = '100',
    [string]$RunId = 'screen'
)
$ErrorActionPreference = 'Stop'
$repo = (Resolve-Path (Join-Path $PSScriptRoot '../../..')).Path
$build = Join-Path $repo 'bin/simple8b-round'
$candidate = Join-Path $build 'candidate/tsdb'
$overlay = Join-Path $build 'overlay.json'
if ($RunId -notmatch '^[a-zA-Z0-9_-]+$') { throw 'Invalid run id' }
$outDir = Join-Path $PSScriptRoot "evidence/$RunId"
$logDir = if ($Mode -eq 'Matrix') { Join-Path $build "logs/$RunId" } else { $outDir }
$null = New-Item -ItemType Directory -Force $candidate,$outDir,$logDir
$utf8 = New-Object Text.UTF8Encoding($false)
$env:GOCACHE = Join-Path $repo '.gocache'
$env:GOMAXPROCS = '8'
$env:GOGC = $GCSetting
$env:GOMEMLIMIT = $MemoryLimit
$env:QV_WRITE_MATRIX = ''
$env:QV_MATRIX_HEAP_PROFILE = ''
$env:QV_SCRATCH_EXCHANGE = ''
$env:QV_SCRATCH_MATRIX = ''

function Build-Variants {
    [IO.File]::WriteAllText((Join-Path $build 'go.mod'),"module simple8b-round-scratch`n",$utf8)
    $replace = @{}
    foreach ($file in @('column.go','segment.go','segment_compression_timestamp.go')) {
        $original = Join-Path $repo "tsdb/$file"
        $target = Join-Path $candidate $file
        Copy-Item -LiteralPath $original -Destination $target
        $replace[$original] = $target
    }
    & git apply --directory=bin/simple8b-round/candidate (Join-Path $PSScriptRoot 'candidate.patch')
    if ($LASTEXITCODE -ne 0) { throw 'Candidate patch did not apply to the copied files' }
    [IO.File]::WriteAllText($overlay,(@{Replace=$replace} | ConvertTo-Json),$utf8)
    foreach ($variant in @('baseline','shared')) {
        $argsList = @('test','-c','-o',(Join-Path $build "$variant.test.exe"))
        if ($variant -eq 'shared') { $argsList += @('-overlay',$overlay) }
        & go @argsList ./tsdb
        if ($LASTEXITCODE -ne 0) { throw "Build failed for $variant" }
    }
}

function Invoke-Case([string]$Variant, [string]$Pattern, [string]$Label) {
	$env:QV_SCRATCH_VARIANT = $Variant
    $exe = Join-Path $build "$Variant.test.exe"
    $start = New-Object Diagnostics.ProcessStartInfo
    $start.FileName = $exe
    $start.Arguments = "-test.run=$Pattern -test.v -test.timeout=10m"
    $start.WorkingDirectory = $repo
    $start.UseShellExecute = $false
    $start.CreateNoWindow = $true
    $start.RedirectStandardOutput = $true
    $start.RedirectStandardError = $true
    $proc = [Diagnostics.Process]::Start($start)
    try {
        $stdout = $proc.StandardOutput.ReadToEndAsync()
        $stderr = $proc.StandardError.ReadToEndAsync()
        $peakWS = [int64]0
        while (!$proc.WaitForExit(40)) {
            $proc.Refresh()
            try { $peakWS = [math]::Max($peakWS,$proc.PeakWorkingSet64) }
            catch [InvalidOperationException] { if (!$proc.HasExited) { throw } }
        }
        $log = $stdout.GetAwaiter().GetResult() + $stderr.GetAwaiter().GetResult()
        [IO.File]::WriteAllText((Join-Path $logDir "$Label.txt"),$log,$utf8)
        if ($proc.ExitCode -ne 0 -or $log -notmatch '(?m)^PASS\s*$') { throw "$Label failed. Inspect $logDir/$Label.txt" }
        return @{ Log=$log; PeakWS=$peakWS; CPU=$proc.TotalProcessorTime.TotalSeconds }
    } finally { $proc.Dispose() }
}

function Verify-Exchange {
    $hashes = @()
    foreach ($schema in @('typed','adaptive')) { foreach ($writer in @('baseline','shared')) {
        $env:QV_SCRATCH_SCHEMA = $schema
        $other = if ($writer -eq 'baseline') { 'shared' } else { 'baseline' }
        $env:QV_SCRATCH_DB = Join-Path $build ('fixture-' + [guid]::NewGuid().ToString('N'))
        foreach ($action in @('write','read')) {
            $variant = if ($action -eq 'write') { $writer } else { $other }
            $label = "fixture-$schema-$writer-$action-$variant"
            $env:QV_SCRATCH_EXCHANGE = $action
            $env:QV_SCRATCH_MANIFEST = Join-Path $outDir "$label.json"
            $verified = Invoke-Case $variant '^TestTimeScratchExchange$' $label
            if ($verified.Log -notmatch 'verified 80 timestamp blocks plus WAL tails') { throw "Missing fixture verification for $label" }
            $hashes += (Get-FileHash -LiteralPath $env:QV_SCRATCH_MANIFEST -Algorithm SHA256).Hash
        }
        # This invocation creates its own unique fixture directory under bin.
        $fixture = (Resolve-Path -LiteralPath $env:QV_SCRATCH_DB).Path
        if ([IO.Path]::GetDirectoryName($fixture) -ne $build -or [IO.Path]::GetFileName($fixture) -notmatch '^fixture-[0-9a-f]{32}$') { throw 'Unexpected fixture path' }
        Remove-Item -LiteralPath $fixture -Recurse -Force
    } }
    if (@($hashes | Select-Object -Unique).Count -ne 1) { throw 'Cross-version timestamp bytes changed' }
    Write-Output "All $($hashes.Count) wire manifests match: $($hashes[0])"
    $env:QV_SCRATCH_EXCHANGE = ''
}

Push-Location $repo
try {
    if (!$UseBuilt) { Build-Variants }
    if ($Mode -eq 'Build') { return }
    if ($Mode -eq 'Verify') { Verify-Exchange; return }
    if ($Mode -eq 'Race' -or $Mode -eq 'Suite') {
        $testArgs = @('test','-overlay',$overlay,'-count=1','-timeout=12m')
        if ($Mode -eq 'Race') { $testArgs += @('-race','-run','Test(TimeEncoder|TimeScratchParallelTableFlush|BooleanDecoderReusedAcrossBlocks|DB_AsyncFlush|ConcurrentWriteQuery|TableBatcher)') }
        $testArgs += if ($Mode -eq 'Suite') { './...' } else { './tsdb' }
        & go @testArgs > (Join-Path $outDir "$Mode.txt") 2>&1
        if ($LASTEXITCODE -ne 0) { throw "$Mode failed" }
        return
    }
    $env:QV_SCRATCH_MATRIX = '1'
    $resultPath = Join-Path $outDir 'measurements.jsonl'
    if (Test-Path -LiteralPath $resultPath) { throw "Existing results in $outDir. Choose a fresh RunId." }
    $env:QV_MATRIX_POINTS = "$Points"
    $env:QV_MATRIX_ROUNDS = "$Rounds"
    $caseNumber = 0
    foreach ($tags in $Cardinalities) { foreach ($kind in $Kinds) { foreach ($cadence in $Cadences) { foreach ($layout in $Layouts) {
        $env:QV_SCRATCH_KIND = $kind
        $env:QV_SCRATCH_TAGS = "$tags"
        $env:QV_SCRATCH_LAYOUT = $layout
        $env:QV_SCRATCH_CADENCE = $cadence
        $caseNumber++
        for ($pair=1; $pair -le $Pairs; $pair++) {
            $order = if (($caseNumber+$pair)%2 -eq 0) { @('baseline','shared') } else { @('shared','baseline') }
            foreach ($variant in $order) {
                $label = "$tags-$kind-$cadence-$layout-p$pair-$variant"
                $res = Invoke-Case $variant '^TestTimeScratchValueMatrix$' $label
                $rows = @([regex]::Matches($res.Log,'MATRIX_JSON ([^\r\n]+)') | ForEach-Object { $_.Groups[1].Value | ConvertFrom-Json })
                if ($rows.Count -ne $Rounds -or $res.PeakWS -le 0) { throw "Incomplete measurements for $label" }
                $record = @{ variant=$variant; pair=$pair; tags=$tags; kind=$kind; cadence=$cadence; layout=$layout; memory_limit=$MemoryLimit; gogc=$GCSetting; peak_working_set_bytes=$res.PeakWS; process_cpu_s=$res.CPU; rounds=$rows }
                [IO.File]::AppendAllText($resultPath,($record|ConvertTo-Json -Depth 8 -Compress) + "`n",$utf8)
            }
        }
        Write-Output "Completed $tags/$kind/$cadence/$layout"
    } } } }
} finally { Pop-Location }
