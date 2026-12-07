param(
    [string]$Run = '^TestResidualPatchLayout$',
    [string]$EvidencePath
)

$ErrorActionPreference = 'Stop'
$repo = (Resolve-Path (Join-Path $PSScriptRoot '../..')).Path
$residuals = Join-Path $repo 'internal/columncodec/residuals.go'
$probe = Join-Path $PSScriptRoot 'testdata/residual_patch_probe.go'

function Insert-ProbeCode([string]$source, [string]$anchor, [string]$replacement) {
    $anchor = $anchor.Replace("`r`n", "`n")
    $index = $source.IndexOf($anchor, [StringComparison]::Ordinal)
    if ($index -lt 0 -or $source.IndexOf($anchor, $index + $anchor.Length, [StringComparison]::Ordinal) -ge 0) {
        throw "Expected one matching source location for the residual probe. Anchor: $anchor"
    }
    $source.Replace($anchor, $replacement.Replace("`r`n", "`n"))
}

$source = [IO.File]::ReadAllText($residuals).Replace("`r`n", "`n")
$suffix = ([IO.File]::ReadAllText($probe).Replace("`r`n", "`n") -replace '^package columncodec\s*', '')
$source = Insert-ProbeCode $source @'
	dst = appendWordsWidth(append(dst, tag), v, width, planes)
'@ @'
	tagOffset := len(dst)
	dst = appendWordsWidth(append(dst, tag), v, width, planes)
'@
$source = Insert-ProbeCode $source @'
	if patchCount == 0 {
		return dst
	}
'@ @'
	if patchCount == 0 {
		return dst
	}
	if residualPatchProbeLayout != ResidualPatchInterleaved {
		dst[tagOffset] |= residualPatchProbeLayout
		return appendSeparateResidualPatches(dst, v, width, patchCount, residualPatchProbeLayout)
	}
'@
$source = Insert-ProbeCode $source @'
func readResiduals(r *reader, dst []uint64) {
	tag := r.byte()
'@ @'
func readResiduals(r *reader, dst []uint64) {
	tag := r.byte()
	layout := tag & residualPatchProbeMask
	tag &^= residualPatchProbeMask
	if layout != 0 && (layout == residualPatchProbeMask || int(tag &^ residualPlanes) >= 8) {
		r.bad = true
		return
	}
'@
$source = Insert-ProbeCode $source @'
		last, count := -1, r.count(len(dst))
'@ @'
		last, count := -1, r.count(len(dst))
		if count > 0 {
			defer recordResidualPatchProbe(r, count, len(r.data))
		}
		if layout != ResidualPatchInterleaved {
			readSeparateResidualPatches(r, dst, width, count, layout)
			return
		}
'@

$work = New-Item -ItemType Directory -Path (Join-Path ([IO.Path]::GetTempPath()) ('qv-residual-patch-' + [guid]::NewGuid().ToString('N')))
$newSource = Join-Path $work.FullName 'residuals.go'
$overlay = Join-Path $work.FullName 'overlay.json'
$utf8 = [Text.UTF8Encoding]::new($false)
[IO.File]::WriteAllText($newSource, $source + "`n" + $suffix, $utf8)
[IO.File]::WriteAllText($overlay, (@{Replace = @{$residuals = $newSource}} | ConvertTo-Json), $utf8)

Push-Location $repo
try {
    $testArgs = @('test', '-overlay', $overlay, '-tags', 'qv_residual_patch_probe', './cmd/tscompressbench', '-run', $Run, '-count=1', '-v')
    if ($EvidencePath) {
        & go @testArgs 2>&1 | Tee-Object -FilePath $EvidencePath
    } else {
        & go @testArgs
    }
    if ($LASTEXITCODE -ne 0) { throw "Residual patch probe exited with code $LASTEXITCODE." }
} finally {
    Pop-Location
    Remove-Item -LiteralPath $newSource, $overlay
    Remove-Item -LiteralPath $work.FullName
}
