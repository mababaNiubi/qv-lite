[CmdletBinding()]
param(
    [Parameter(Mandatory)][string]$BeforeExe,
    [Parameter(Mandatory)][string]$AfterExe,
    [Parameter(Mandatory)][string]$OutFile,
    [string]$Profile = '.',
    [string]$MinTime = '45ms',
    [ValidateRange(1, 10)][int]$Repeat = 3
)

$ErrorActionPreference = 'Stop'
$beforePath = (Resolve-Path -LiteralPath $BeforeExe).Path
$afterPath = (Resolve-Path -LiteralPath $AfterExe).Path
$previousProcs = $env:GOMAXPROCS
$env:GOMAXPROCS = '1'

function Invoke-Matrix($exe, $params) {
    $json = & $exe @params -json | Out-String
    if ($LASTEXITCODE -ne 0) {
        throw "Benchmark failed ($LASTEXITCODE) for $exe"
    }
    return ConvertFrom-Json -InputObject $json
}

try {
    $profiles = @(
        @{ Name = 'all-fixtures'; Rows = 4097; Precision = -1; Cases = '.'; VerifyOnly = $true },
        @{ Name = 'short-blocks'; Rows = 127; Precision = -1; Cases = '^ts_(periodic|jitter|quantized|bursty|irregular)$' },
        @{ Name = 'timestamps'; Rows = 16384; Precision = -1; Cases = '^ts_' },
        @{ Name = 'large-timestamps'; Rows = 65536; Precision = -1; Cases = '^ts_(jitter|quantized|bursty|duplicates|rate_switch)$' },
        @{ Name = 'float-auto'; Rows = 16384; Precision = 0; Cases = '^(float_(decimal|signal|noise|nulls|scale_switch)|app_(temperature_(clean|noisy)|stock_(price_float|quote_bounce)|sine_(clean|noisy)|grid_(frequency_noisy|current_waveform)))$' },
        @{ Name = 'float-fixed'; Rows = 16384; Precision = 3; Cases = '^app_(stock_price_float|trend_(clean|noisy)|grid_(frequency_(clean|noisy)|current_waveform))$' },
        @{ Name = 'float-exact'; Rows = 16384; Precision = -1; Cases = '^(float_(signal|noise)|app_sine_(periodic|clean|noisy))$' }
    ) | Where-Object { $_.Name -match $Profile }
    if (!$profiles) {
        throw "No profiles match $Profile"
    }
    $runs = foreach ($p in $profiles) {
        Write-Host "Comparing $($p.Name)"
        $timePerSample = if ($p.VerifyOnly) { '1ms' } else { $MinTime }
        $sampleCount = if ($p.VerifyOnly) { 1 } else { $Repeat }
        $params = @('-case', $p.Cases, '-rows', $p.Rows, '-blocks', 2, '-seed', 42,
            '-modes', 'current-none,current-zstd', '-precision', $p.Precision, '-time', $timePerSample, '-repeat', $sampleCount)
        if ([array]::IndexOf(@($profiles), $p) % 2 -eq 0) {
            $before = Invoke-Matrix $beforePath $params
            $after = Invoke-Matrix $afterPath $params
        } else {
            $after = Invoke-Matrix $afterPath $params
            $before = Invoke-Matrix $beforePath $params
        }
        if ($before.results.Count -ne $after.results.Count) {
            throw "Result count differs for $($p.Name)"
        }
        $comparisons = for ($i = 0; $i -lt $before.results.Count; $i++) {
            $a, $b = $before.results[$i], $after.results[$i]
            if ($a.case -ne $b.case -or $a.mode -ne $b.mode -or $a.error -ne $b.error -or
                    $a.encoded_sha256 -ne $b.encoded_sha256 -or $a.decoded_sha256 -ne $b.decoded_sha256 -or
                    $a.changed_rows -ne $b.changed_rows -or $a.encoded_bytes -ne $b.encoded_bytes -or
                    (!$a.error -and (!$a.encoded_sha256 -or !$a.decoded_sha256))) {
                throw "Encoding or decoded output differs for $($p.Name)/$($a.case)/$($a.mode)"
            }
            [ordered]@{
                case = $a.case
                mode = $a.mode
                bytes = $a.encoded_bytes
                encoded_sha256 = $a.encoded_sha256
                decoded_sha256 = $a.decoded_sha256
                changed_rows = $a.changed_rows
                error = $a.error
                before_encode_ns = $a.encode_ns_per_row
                after_encode_ns = $b.encode_ns_per_row
                before_decode_ns = $a.decode_ns_per_row
                after_decode_ns = $b.decode_ns_per_row
            }
        }
        [ordered]@{
            profile = $p.Name
            rows = $p.Rows
            precision = $p.Precision
            timing = !$p.VerifyOnly
            min_time_ms = $before.min_time_ms
            repeat = $before.repeats
            go = $before.go
            os = $before.os
            arch = $before.arch
            gomaxprocs = $before.gomaxprocs
            comparisons = @($comparisons)
        }
    }
    [ordered]@{
        before_binary_sha256 = (Get-FileHash -LiteralPath $beforePath).Hash
        after_binary_sha256 = (Get-FileHash -LiteralPath $afterPath).Hash
        seed = 42
        blocks = 2
        profiles = @($runs)
    } | ConvertTo-Json -Depth 8 | Set-Content -Encoding utf8 -LiteralPath $OutFile
} finally {
    $env:GOMAXPROCS = $previousProcs
}
