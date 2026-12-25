param(
    [string]$ConfigPath = (Join-Path $PSScriptRoot "arcus-mm.live.ps1"),
    [UInt64]$DurationSecs = 0
)
$ErrorActionPreference = "Stop"

if (-not (Test-Path -LiteralPath $ConfigPath -PathType Leaf)) {
    throw "Config not found: $ConfigPath. Copy arcus-mm.live.example.ps1 to arcus-mm.live.ps1 and edit it first."
}
. $ConfigPath
if ($env:ARCUS_MM_LIVE_AUTHORIZED -ne "1") {
    throw "Fail closed: set ARCUS_MM_LIVE_AUTHORIZED=1 in your private config only when live writes are intended."
}

$dataRoot = $env:CRYPTO_RESEARCH_DATA_ROOT
if ([string]::IsNullOrWhiteSpace($dataRoot)) { $dataRoot = "E:\CryptoResearchDataLake" }
if (-not (Test-Path -LiteralPath $dataRoot -PathType Container)) {
    New-Item -ItemType Directory -Path $dataRoot -Force | Out-Null
}
foreach ($folder in @("bronze", "normalized", "gold", "health", "_work")) {
    New-Item -ItemType Directory -Path (Join-Path $dataRoot $folder) -Force | Out-Null
}
$env:CRYPTO_RESEARCH_DATA_ROOT = $dataRoot

$binary = $null
$search = @($PSScriptRoot, (Split-Path -Parent $PSScriptRoot), (Split-Path -Parent (Split-Path -Parent $PSScriptRoot)))
foreach ($directory in $search) {
    foreach ($candidate in @((Join-Path $directory "arcus-mm.exe"), (Join-Path $directory "target\release\arcus-mm.exe"), (Join-Path $directory "target\debug\arcus-mm.exe"))) {
        if (Test-Path -LiteralPath $candidate -PathType Leaf) { $binary = $candidate; break }
    }
    if ($binary) { break }
}
if (-not $binary) { throw "arcus-mm.exe not found beside the script or in target\release/debug. Build with cargo build -p arcus-mm --release." }

$arguments = @("live")
if ($DurationSecs -gt 0) { $arguments += @("--duration-secs", [string]$DurationSecs) }
Write-Host "Starting $binary. Ctrl+C cancels owned quotes, then attempts reduce-only flatten for up to 10 seconds."
& $binary @arguments
exit $LASTEXITCODE
