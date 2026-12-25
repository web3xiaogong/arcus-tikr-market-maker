param(
    [string]$Image = 'rust:1.95-bookworm'
)

$ErrorActionPreference = 'Stop'
$repo = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
$dataRoot = 'E:\CryptoResearchDataLake'
if (-not (Test-Path -LiteralPath $dataRoot -PathType Container)) { throw "Research data root unavailable: $dataRoot" }

Push-Location $repo
try {
    $head = (git rev-parse HEAD).Trim()
    if ($LASTEXITCODE -ne 0 -or $head -notmatch '^[0-9a-f]{40}$') { throw 'Cannot identify source commit.' }
    git diff --quiet HEAD -- apps crates Cargo.toml Cargo.lock
    if ($LASTEXITCODE -ne 0) { throw 'Application source is not committed.' }
    docker info --format '{{.ServerVersion}}' | Out-Null
    if ($LASTEXITCODE -ne 0) { throw 'Docker Linux engine is unavailable.' }

    $artifactDir = Join-Path $dataRoot "_work\arcus_mm\artifacts\local-$($head.Substring(0,12))"
    $cacheDir = Join-Path $dataRoot '_work\arcus_mm\cargo-cache'
    $targetDir = Join-Path $dataRoot '_work\arcus_mm\cargo-target'
    New-Item -ItemType Directory -Path $artifactDir, $cacheDir, $targetDir -Force | Out-Null
    $buildCommand = 'set -e; apt-get update -qq; apt-get install -y -qq musl-tools file >/dev/null; rustup target add --toolchain 1.95.0 x86_64-unknown-linux-musl; RUSTUP_TOOLCHAIN=1.95.0 CARGO_HOME=/cargo-cache CARGO_TARGET_DIR=/cargo-target CARGO_BUILD_JOBS=2 cargo build --locked --release -p arcus-mm --target x86_64-unknown-linux-musl; cp /cargo-target/x86_64-unknown-linux-musl/release/arcus-mm /build/arcus-mm; file /build/arcus-mm'
    docker run --rm --mount "type=bind,source=$repo,target=/src,readonly" --mount "type=bind,source=$artifactDir,target=/build" --mount "type=bind,source=$cacheDir,target=/cargo-cache" --mount "type=bind,source=$targetDir,target=/cargo-target" -w /src $Image bash -c $buildCommand
    if ($LASTEXITCODE -ne 0) { throw 'Local Linux build failed.' }
    $binary = Join-Path $artifactDir 'arcus-mm'
    if (-not (Test-Path -LiteralPath $binary -PathType Leaf)) { throw 'Build did not produce arcus-mm.' }
    $hash = (Get-FileHash -LiteralPath $binary -Algorithm SHA256).Hash.ToLowerInvariant()
    Set-Content -LiteralPath (Join-Path $artifactDir 'SOURCE_COMMIT') -Value $head -Encoding ascii
    Set-Content -LiteralPath (Join-Path $artifactDir 'SHA256SUMS') -Value "$hash  arcus-mm" -Encoding ascii
    Set-Content -LiteralPath (Join-Path $artifactDir 'BUILD_TOOLCHAIN') -Value 'rustc 1.95.0; x86_64-unknown-linux-musl; rust:1.95-bookworm' -Encoding ascii
    Write-Output "Verified local Linux artifact: $artifactDir"
}
finally { Pop-Location }
