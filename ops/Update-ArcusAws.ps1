param(
    [Parameter(ParameterSetName = 'Github', Mandatory = $true)][ValidateRange(1, [long]::MaxValue)][long]$RunId,
    [Parameter(ParameterSetName = 'Local', Mandatory = $true)][string]$LocalArtifactDir,
    [string]$HostAlias = 'aws-35-76-28-72',
    [ValidateSet('/home/ubuntu/arcus-mm', '/home/ubuntu/arcus-mm-2')][string]$RemoteRoot = '/home/ubuntu/arcus-mm'
)

$ErrorActionPreference = 'Stop'
$repo = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
$dataRoot = 'E:\CryptoResearchDataLake'
if (-not (Test-Path -LiteralPath $dataRoot -PathType Container)) { throw "Research data root unavailable: $dataRoot" }
$artifactDir = if ($PSCmdlet.ParameterSetName -eq 'Local') {
    (Resolve-Path -LiteralPath $LocalArtifactDir).Path
} else {
    Join-Path $dataRoot "_work\arcus_mm\artifacts\$RunId"
}
New-Item -ItemType Directory -Path $artifactDir -Force | Out-Null

Push-Location $repo
try {
    if ($PSCmdlet.ParameterSetName -eq 'Github') {
        $run = gh run view $RunId --repo web3xiaogong/arcus-tikr-market-maker --json status,conclusion,headSha | ConvertFrom-Json
        if ($LASTEXITCODE -ne 0 -or $run.status -ne 'completed' -or $run.conclusion -ne 'success') { throw 'Linux artifact workflow has not succeeded.' }
        $head = $run.headSha
        if (-not (Test-Path (Join-Path $artifactDir 'arcus-mm'))) {
            gh run download $RunId --repo web3xiaogong/arcus-tikr-market-maker --name arcus-mm-linux-musl --dir $artifactDir
            if ($LASTEXITCODE -ne 0) { throw 'Artifact download failed.' }
        }
    } else {
        $head = (Get-Content -LiteralPath (Join-Path $artifactDir 'SOURCE_COMMIT') -Raw).Trim()
        if ($head -notmatch '^[0-9a-f]{40}$') { throw 'Invalid local artifact source commit.' }
    }
    git cat-file -e "$head^{commit}"
    if ($LASTEXITCODE -ne 0) { throw 'Artifact source commit is absent from the local checkout.' }
    git diff --quiet $head HEAD -- apps crates Cargo.toml Cargo.lock
    if ($LASTEXITCODE -ne 0) { throw 'Application source changed since the artifact build; run the workflow again.' }
    $source = (Get-Content -LiteralPath (Join-Path $artifactDir 'SOURCE_COMMIT') -Raw).Trim()
    if ($source -ne $head) { throw 'Artifact source commit differs from checkout.' }
    $manifest = (Get-Content -LiteralPath (Join-Path $artifactDir 'SHA256SUMS') -Raw).Trim()
    if ($manifest -notmatch '^([0-9a-f]{64})\s+\*?(?:dist/)?arcus-mm$') { throw 'Invalid artifact checksum manifest.' }
    $actual = (Get-FileHash -LiteralPath (Join-Path $artifactDir 'arcus-mm') -Algorithm SHA256).Hash.ToLowerInvariant()
    if ($actual -ne $Matches[1]) { throw 'Artifact SHA256 mismatch.' }

    $remoteRoot = $RemoteRoot
    $running = ssh $HostAlias 'docker ps --filter name=arcus-mm --format "{{.Names}}"'
    if ($LASTEXITCODE -ne 0 -or $running) { throw 'Arcus container may be running; reconcile it before updating.' }
    $files = @(
        (Join-Path $artifactDir 'arcus-mm'),
        (Join-Path $PSScriptRoot 'Dockerfile.runtime'),
        (Join-Path $PSScriptRoot 'compose.aws-acceptance.yml'),
        (Join-Path $PSScriptRoot 'aws_acceptance.py'),
        (Join-Path $repo 'scripts\analyze_arcus_quote_opportunities.py')
    )
    scp -q @files "${HostAlias}:${remoteRoot}/"
    if ($LASTEXITCODE -ne 0) { throw 'Artifact transfer failed.' }
    $tag = 'arcus-mm-sol-acceptance:' + $head.Substring(0, 12)
    $remote = "cd $remoteRoot && chmod 755 arcus-mm && mkdir -p build && cp arcus-mm Dockerfile.runtime build/ && docker build -f build/Dockerfile.runtime -t $tag build && sed -i -E 's|^ARCUS_MM_IMAGE=.*|ARCUS_MM_IMAGE=$tag|' .env.arcus-runtime && docker compose --env-file .env.arcus-runtime -f compose.aws-acceptance.yml config -q && python3 aws_acceptance.py --root $remoteRoot --preflight-only"
    ssh $HostAlias $remote
    if ($LASTEXITCODE -ne 0) { throw 'AWS image build or read-only preflight failed; inspect the acceptance directory before live use.' }
    Write-Output "AWS image $tag is installed and read-only preflight passed. No live container started."
}
finally { Pop-Location }
