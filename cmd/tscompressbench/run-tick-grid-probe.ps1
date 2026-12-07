param(
    [string]$Run = '^TestTickGrid',
    [string]$EvidencePath,
    [switch]$AlignedMeanSamples
)

$ErrorActionPreference = 'Stop'
$repo = (Resolve-Path (Join-Path $PSScriptRoot '../..')).Path
$original = Join-Path $repo 'internal/columncodec/tick_repairs.go'
$source = [IO.File]::ReadAllText($original).Replace("`r`n", "`n")

# Reuse the native integer encoder, sparse/bitmap/dictionary repairs and
# decoder. Uniqueness checks prevent an upstream edit from silently changing
# what the control and intervention have in common.
function Replace-Once([string]$old, [string]$new) {
    $old = $old.Replace("`r`n", "`n")
    $at = $script:source.IndexOf($old, [StringComparison]::Ordinal)
    if ($at -lt 0 -or $script:source.IndexOf($old, $at + $old.Length, [StringComparison]::Ordinal) -ge 0) {
        throw "Expected one tick repair source anchor matching $old"
    }
    $script:source = $script:source.Replace($old, $new.Replace("`r`n", "`n"))
}

Replace-Once 'return e.appendRepairBody(dst, words, math.Pow10(int(places)), header[:])' @'
if enableTickGrid {
		return e.appendProbeTickRepairs(dst, words, places)
	}
	return e.appendRepairBody(dst, words, math.Pow10(int(places)), header[:])
'@
Replace-Once 'scale := readRepairScale(r, descriptor)' @'
var scale float64
	places, divisor, reduction := descriptor, byte(1), uint64(1)
	if descriptor == explicitRepairScale {
		scale = readRepairScale(r, descriptor)
	} else {
		places, divisor, reduction = readTickGridHeader(r, descriptor)
		if places > 19 { r.bad = true }
		scale = math.Pow10(int(places))*float64(divisor)/float64(reduction)
	}
	integerStart := r.data
'@
Replace-Once 'layout := r.byte()' @'
if descriptor != explicitRepairScale && tickGridReadStats != nil {
		defer tickGridReadStats.collect(r, dst, places, divisor, reduction, integerStart, r.data)
	}
	if descriptor == explicitRepairScale && tickGridReadStats != nil {
		if tickGridReadStats.Multipliers == nil { tickGridReadStats.Multipliers = make(map[uint64]int) }
		tickGridReadStats.Multipliers[uint64(scale)]++
	}
	layout := r.byte()
'@

$repairsSource = $source
$scaleFile = Join-Path $repo 'internal/columncodec/mean_scale.go'
$source = [IO.File]::ReadAllText($scaleFile).Replace("`r`n", "`n")
# Compare two cost estimates on otherwise identical scales, samples and bytes.
Replace-Once 'func meanScaleCost(words []uint64, scale uint64) (int, bool) {' @'
func meanScaleCost(words []uint64, scale uint64) (int, bool) {
	if dictionaryMeanRateProbe { return meanDictionaryCost(words, scale) }
'@
if ($AlignedMeanSamples) {
    Replace-Once @'
	start := i * n / 16
	width := (i+1)*n/16 - start
	half := width / 2
	return start + half + (7*i)%(width-half)
'@ 'return (2*i+1)*n/32'
}
$work = New-Item -ItemType Directory -Path (Join-Path ([IO.Path]::GetTempPath()) ('qv-tick-grid-' + [guid]::NewGuid().ToString('N')))
$newSource = Join-Path $work.FullName 'tick_repairs.go'
$scaleCopy = Join-Path $work.FullName 'mean_scale.go'
$overlay = Join-Path $work.FullName 'overlay.json'
$utf8 = [Text.UTF8Encoding]::new($false)
[IO.File]::WriteAllText($newSource, $repairsSource, $utf8)
[IO.File]::WriteAllText($scaleCopy, $source, $utf8)
[IO.File]::WriteAllText($overlay, (@{Replace = @{$original = $newSource; $scaleFile = $scaleCopy}} | ConvertTo-Json), $utf8)
Push-Location $repo
try {
    $testArgs = @('test', '-overlay', $overlay, '-tags', 'qv_tick_grid_probe', './internal/columncodec', './cmd/tscompressbench', '-run', $Run, '-count=1', '-v')
    if ($EvidencePath) {
        $lines = & go @testArgs
        $code = $LASTEXITCODE
        [IO.File]::WriteAllLines($ExecutionContext.SessionState.Path.GetUnresolvedProviderPathFromPSPath($EvidencePath), [string[]]$lines, $utf8)
        $lines
    } else {
        & go @testArgs
        $code = $LASTEXITCODE
    }
    if ($code -ne 0) { throw "Tick grid probe exited with code $code." }
} finally {
    Pop-Location
    Remove-Item -LiteralPath $newSource, $scaleCopy, $overlay
    Remove-Item -LiteralPath $work.FullName
}
