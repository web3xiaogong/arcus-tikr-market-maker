param(
    [ValidateSet('SOL-USD', 'HYPE-USD')][string]$Market,
    [string]$EnvFile = "%USERPROFILE%\Documents\ChatGPT\perps跨所套利\arcus-mm-research\.env",
    [string]$BinaryPath = (Join-Path $PSScriptRoot "target\release\arcus-mm.exe"),
    [ValidateRange(0, 900)][int]$DurationSecs = 0,
    [switch]$PreflightOnly,
    [switch]$StatusOnly,
    [switch]$ReconcileState,
    [ValidateSet('SOL-USD', 'HYPE-USD')][string]$FlattenMarket
)

$ErrorActionPreference = 'Stop'
$script:SupervisorStatePath = $null
$script:SupervisorRunId = [guid]::NewGuid().ToString('N')
$script:SupervisorStartedUtc = [DateTime]::UtcNow.ToString('o')
$script:SupervisorStatus = $null
$script:AccountLockStream = $null
$script:ChildProcess = $null
$script:ChildStdoutPath = $null
$script:ChildStderrPath = $null

function Set-MarketEnvironment {
    param([Parameter(Mandatory = $true)][string]$SelectedMarket)

    $quoteNotional = if ($SelectedMarket -eq 'HYPE-USD') { '30' } else { '25' }
    $env:ARCUS_MM_MARKET = $SelectedMarket
    $env:ARCUS_MM_MAX_QUOTE_NOTIONAL_USD = $quoteNotional
    $env:ARCUS_MM_PROBE_MAX_ORDER_NOTIONAL_USD = $quoteNotional
}

function Invoke-ArcusJsonCommand {
    param(
        [Parameter(Mandatory = $true)][string]$SelectedMarket,
        [Parameter(Mandatory = $true)][ValidateSet('preflight', 'reconcile-state', 'flatten')][string]$Command
    )

    Set-MarketEnvironment -SelectedMarket $SelectedMarket
    $output = @(& $BinaryPath $Command 2>&1)
    $commandExitCode = $LASTEXITCODE
    if ($commandExitCode -ne 0) {
        throw "Arcus $Command failed for $SelectedMarket (exit $commandExitCode)."
    }

    $jsonText = ($output | ForEach-Object { $_.ToString() }) -join "`n"
    try {
        return ($jsonText | ConvertFrom-Json -ErrorAction Stop)
    } catch {
        throw "Arcus $Command returned invalid JSON for $SelectedMarket; see the command output."
    }
}

function Write-SupervisorState {
    param(
        [Parameter(Mandatory = $true)][string]$Status,
        [string]$SelectedMarket,
        [Nullable[int]]$ChildPid,
        [Nullable[int]]$ChildExitCode,
        [string]$ApplicationStatus,
        [string]$Note
    )

    if (-not $script:SupervisorStatePath) { return }
    $script:SupervisorStatus = $Status
    $state = [ordered]@{
        schema_version = 1
        run_id = $script:SupervisorRunId
        status = $Status
        market = $SelectedMarket
        supervisor_pid = $PID
        child_pid = $ChildPid
        child_exit_code = $ChildExitCode
        application_status = $ApplicationStatus
        started_at_utc = $script:SupervisorStartedUtc
        updated_at_utc = [DateTime]::UtcNow.ToString('o')
        stdout_log = $script:ChildStdoutPath
        stderr_log = $script:ChildStderrPath
        note = $Note
    }
    $json = ConvertTo-Json -InputObject $state -Depth 5
    $nextPath = "$script:SupervisorStatePath.next"
    [System.IO.File]::WriteAllText($nextPath, $json, [System.Text.UTF8Encoding]::new($false))
    Move-Item -LiteralPath $nextPath -Destination $script:SupervisorStatePath -Force
}

function Acquire-AccountSupervisorLock {
    param(
        [Parameter(Mandatory = $true)][string]$DataRoot,
        [Parameter(Mandatory = $true)][string]$Address,
        [Parameter(Mandatory = $true)][string]$AccountIndex
    )

    $lockDirectory = Join-Path $DataRoot '_work\arcus_mm\locks'
    New-Item -ItemType Directory -Path $lockDirectory -Force | Out-Null
    $lockName = '{0}-{1}-supervisor.lock' -f $Address.ToLowerInvariant(), $AccountIndex
    $lockPath = Join-Path $lockDirectory $lockName
    $stream = [System.IO.File]::Open(
        $lockPath,
        [System.IO.FileMode]::OpenOrCreate,
        [System.IO.FileAccess]::ReadWrite,
        [System.IO.FileShare]::ReadWrite
    )
    try {
        $stream.Lock(0, 1)
        $stream.SetLength(0)
        $writer = [System.IO.StreamWriter]::new($stream, [System.Text.UTF8Encoding]::new($false), 1024, $true)
        $writer.WriteLine(('pid={0} run_id={1} started_utc={2}' -f $PID, $script:SupervisorRunId, $script:SupervisorStartedUtc))
        $writer.Flush()
        $writer.Dispose()
        $script:AccountLockStream = $stream
    } catch {
        $stream.Dispose()
        throw "Another SOL/HYPE supervisor already owns this Arcus subaccount; refusing a second runner."
    }
}

function Release-AccountSupervisorLock {
    if ($script:AccountLockStream) {
        try { $script:AccountLockStream.Unlock(0, 1) } catch { }
        $script:AccountLockStream.Dispose()
        $script:AccountLockStream = $null
    }
}

function Get-ApplicationStatus {
    param([Parameter(Mandatory = $true)][int]$ProcessId, [Parameter(Mandatory = $true)][string]$HealthDirectory)

    $reports = Get-ChildItem -LiteralPath $HealthDirectory -Filter '*_controlled.json' -File -ErrorAction SilentlyContinue |
        Sort-Object LastWriteTimeUtc -Descending
    foreach ($reportFile in $reports) {
        try {
            $report = Get-Content -LiteralPath $reportFile.FullName -Raw | ConvertFrom-Json -ErrorAction Stop
            if ([int]$report.pid -eq $ProcessId) { return [string]$report.status }
        } catch { }
    }
    return 'UNKNOWN'
}

$requestedModes = @(
    [bool]$PreflightOnly,
    [bool]$StatusOnly,
    [bool]$ReconcileState,
    [bool]$FlattenMarket
) | Where-Object { $_ }
if ($requestedModes.Count -gt 1) { throw 'Choose only one of PreflightOnly, StatusOnly, ReconcileState, or FlattenMarket.' }
if (-not $PreflightOnly -and -not $StatusOnly -and -not $ReconcileState -and -not $FlattenMarket -and -not $Market) {
    throw 'Specify -Market SOL-USD or -Market HYPE-USD. This entry runs one market per subaccount.'
}
if (($PreflightOnly -or $StatusOnly) -and -not $Market) {
    throw '-Market is required for a single-market preflight/status check.'
}
if ($DurationSecs -gt 0 -and $DurationSecs -lt 60) { throw '-DurationSecs must be at least 60 seconds for a bounded live run.' }

if (-not (Test-Path -LiteralPath $EnvFile -PathType Leaf)) { throw "Arcus credential .env was not found: $EnvFile" }
if (-not (Test-Path -LiteralPath $BinaryPath -PathType Leaf)) { throw "Release binary was not found: $BinaryPath" }

# Read only simple KEY=VALUE data. Never dot-source the private .env file.
$values = @{}
foreach ($line in Get-Content -LiteralPath $EnvFile) {
    if ($line -match '^\s*([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(.*?)\s*$') {
        $key = $matches[1]
        $value = $matches[2]
        if ($value.Length -ge 2 -and (($value[0] -eq '"' -and $value[$value.Length - 1] -eq '"') -or ($value[0] -eq "'" -and $value[$value.Length - 1] -eq "'"))) {
            $value = $value.Substring(1, $value.Length - 2)
        } else {
            $value = ($value -replace '\s+#.*$', '').Trim()
        }
        $values[$key] = $value
    }
}
foreach ($name in @('ARCUS_API_SIGNING_KEY', 'ARCUS_WALLET_ADDRESS', 'ARCUS_ACCOUNT_INDEX')) {
    if ([string]::IsNullOrWhiteSpace($values[$name])) { throw "Required .env setting is missing or empty: $name" }
}
if ($values['ARCUS_API_SIGNING_KEY'] -notmatch '^(0x)?[0-9a-fA-F]{64}$') { throw 'ARCUS_API_SIGNING_KEY must be a 32-byte hex API signing seed.' }
if ($values['ARCUS_WALLET_ADDRESS'] -notmatch '^0x[0-9a-fA-F]{40}$') { throw 'ARCUS_WALLET_ADDRESS has an invalid address format.' }
if ($values['ARCUS_ACCOUNT_INDEX'] -notmatch '^\d+$' -or [int]$values['ARCUS_ACCOUNT_INDEX'] -gt 9) { throw 'ARCUS_ACCOUNT_INDEX must be between 0 and 9.' }

$env:ARCUS_MM_SIGNING_SEED_HEX = $values['ARCUS_API_SIGNING_KEY'] -replace '^0x', ''
$env:ARCUS_MM_ADDRESS = $values['ARCUS_WALLET_ADDRESS']
$env:ARCUS_MM_ACCOUNT_INDEX = $values['ARCUS_ACCOUNT_INDEX']
$env:ARCUS_MM_LIVE_AUTHORIZED = '1'
$env:ARCUS_MM_MAX_QUOTE_NOTIONAL_USD = '25'
$env:ARCUS_MM_MAX_INVENTORY_NOTIONAL_USD = '125'
$env:ARCUS_MM_MAX_DAILY_LOSS_USD = '5'
$env:ARCUS_MM_PROBE_MAX_ORDER_NOTIONAL_USD = '25'
$env:ARCUS_MM_PROBE_MAX_DAILY_LOSS_USD = '2.5'
$env:ARCUS_MM_MAX_EXIT_NOTIONAL_USD = '25'
$env:ARCUS_MM_MAKER_FEE_UPPER_BPS = '0'
$env:ARCUS_MM_TAKER_FEE_UPPER_BPS = '2.25'
$env:ARCUS_MM_POSITION_TIMEOUT_SECS = '300'
$env:ARCUS_MM_QUOTE_WRITE_INTERVAL_MS = '20000'
$env:CRYPTO_RESEARCH_DATA_ROOT = 'E:\CryptoResearchDataLake'

$dataRoot = $env:CRYPTO_RESEARCH_DATA_ROOT
if (-not (Test-Path -LiteralPath $dataRoot -PathType Container)) {
    throw "Research data root is unavailable; refusing to fall back to another drive: $dataRoot"
}

if ($ReconcileState) {
    Acquire-AccountSupervisorLock -DataRoot $dataRoot -Address $env:ARCUS_MM_ADDRESS -AccountIndex $env:ARCUS_MM_ACCOUNT_INDEX
    try {
        foreach ($selectedMarket in @('SOL-USD', 'HYPE-USD')) {
            $report = Invoke-ArcusJsonCommand -SelectedMarket $selectedMarket -Command 'reconcile-state'
            Write-Host ('{0}: {1}; position={2}; open_orders={3}; unresolved_intents={4}' -f $selectedMarket, $report.status, $report.position, $report.market_open_orders, $report.remaining_persisted_intents)
            if ($report.status -ne 'AUTHORITATIVE_FLAT_RECONCILED') {
                throw "Authoritative flat reconciliation did not pass for $selectedMarket; no live process was started."
            }
        }
        Write-Host 'Both markets reconciled sequentially against the same subaccount. No live process was started.'
    } finally {
        Release-AccountSupervisorLock
    }
    return
}

if ($PreflightOnly -or $StatusOnly) {
    Acquire-AccountSupervisorLock -DataRoot $dataRoot -Address $env:ARCUS_MM_ADDRESS -AccountIndex $env:ARCUS_MM_ACCOUNT_INDEX
    try {
        $report = Invoke-ArcusJsonCommand -SelectedMarket $Market -Command 'preflight'
        Write-Host ('{0}: {1}; position={2}; open_orders={3}; non_owned_subaccount_orders={4}; fee_status={5}' -f $Market, $report.status, $report.net_position, $report.open_orders_for_market, $report.subaccount_non_owned_open_orders, $report.account_fee_status)
        if ($report.status -ne 'READ_ONLY_PREFLIGHT_CLEAR') {
            throw "Read-only account preflight requires review for $Market. No live process was started."
        }
    } finally {
        Release-AccountSupervisorLock
    }
    Write-Host 'Read-only account status check complete. No live process was started.'
    return
}

if ($FlattenMarket) {
    Acquire-AccountSupervisorLock -DataRoot $dataRoot -Address $env:ARCUS_MM_ADDRESS -AccountIndex $env:ARCUS_MM_ACCOUNT_INDEX
    try {
        $report = Invoke-ArcusJsonCommand -SelectedMarket $FlattenMarket -Command 'flatten'
        Write-Host ('{0}: {1}; final_position={2}; reduce_only_submissions={3}' -f $FlattenMarket, $report.status, $report.final_net_position, $report.reduce_only_ioc_submissions)
        if ($report.status -ne 'FLAT_CONFIRMED' -and $report.status -ne 'ALREADY_FLAT_CONFIRMED') {
            throw "Flatten did not confirm an authoritative flat account for $FlattenMarket."
        }
    } finally {
        Release-AccountSupervisorLock
    }
    return
}

$healthDirectory = Join-Path $dataRoot 'health\arcus_mm'
New-Item -ItemType Directory -Path $healthDirectory -Force | Out-Null
$script:SupervisorStatePath = Join-Path $healthDirectory ("supervisor_{0}.json" -f $script:SupervisorRunId)
$script:ChildStdoutPath = Join-Path $healthDirectory ("supervisor_{0}.stdout.log" -f $script:SupervisorRunId)
$script:ChildStderrPath = Join-Path $healthDirectory ("supervisor_{0}.stderr.log" -f $script:SupervisorRunId)

Acquire-AccountSupervisorLock -DataRoot $dataRoot -Address $env:ARCUS_MM_ADDRESS -AccountIndex $env:ARCUS_MM_ACCOUNT_INDEX
try {
    Write-SupervisorState -Status 'RECONCILING' -SelectedMarket $Market -Note 'Read-only authoritative reconciliation before every start.'
    $reconcile = Invoke-ArcusJsonCommand -SelectedMarket $Market -Command 'reconcile-state'
    if ($reconcile.status -ne 'AUTHORITATIVE_FLAT_RECONCILED') {
        Write-SupervisorState -Status 'BLOCKED_RECONCILIATION' -SelectedMarket $Market -Note $reconcile.status
        throw "Authoritative flat reconciliation did not pass for $Market; inspect account state before restart."
    }

    Write-SupervisorState -Status 'PREFLIGHT' -SelectedMarket $Market -Note 'Checking market identity, position, and all subaccount open orders.'
    $preflight = Invoke-ArcusJsonCommand -SelectedMarket $Market -Command 'preflight'
    if ($preflight.status -ne 'READ_ONLY_PREFLIGHT_CLEAR') {
        Write-SupervisorState -Status 'BLOCKED_PREFLIGHT' -SelectedMarket $Market -Note $preflight.status
        throw "Read-only account preflight requires review for $Market; no live process was started."
    }

    Set-MarketEnvironment -SelectedMarket $Market
    Write-Host ('Starting one supervised live process for {0}; account index {1}. State: {2}' -f $Market, $env:ARCUS_MM_ACCOUNT_INDEX, $script:SupervisorStatePath)
    $liveArguments = @('live')
    if ($DurationSecs -gt 0) { $liveArguments += @('--duration-secs', [string]$DurationSecs) }
    $script:ChildProcess = Start-Process -FilePath $BinaryPath -ArgumentList $liveArguments -WorkingDirectory $PSScriptRoot -PassThru -NoNewWindow -RedirectStandardOutput $script:ChildStdoutPath -RedirectStandardError $script:ChildStderrPath
    Write-SupervisorState -Status 'RUNNING' -SelectedMarket $Market -ChildPid $script:ChildProcess.Id -Note 'One market process owns this subaccount; automatic restart is disabled.'

    while ($true) {
        $script:ChildProcess.Refresh()
        if ($script:ChildProcess.HasExited) { break }
        Write-SupervisorState -Status 'RUNNING' -SelectedMarket $Market -ChildPid $script:ChildProcess.Id -Note 'One market process owns this subaccount; automatic restart is disabled.'
        Start-Sleep -Seconds 5
    }

    $script:ChildProcess.WaitForExit()
    $script:ChildProcess.Refresh()
    $childExitCode = [int]$script:ChildProcess.ExitCode
    $applicationStatus = Get-ApplicationStatus -ProcessId $script:ChildProcess.Id -HealthDirectory $healthDirectory
    $finalStatus = if ($childExitCode -eq 0 -and $applicationStatus -eq 'STOPPED_ORDERS_CLEARED_FLAT') { 'CHILD_EXITED' } else { 'CHILD_EXITED_REVIEW_REQUIRED' }
    Write-SupervisorState -Status $finalStatus -SelectedMarket $Market -ChildPid $script:ChildProcess.Id -ChildExitCode $childExitCode -ApplicationStatus $applicationStatus -Note 'No automatic restart. Review the child health report and authoritative account state before starting again.'
    Write-Host ('Live process exited for {0}; exit_code={1}; application_status={2}; supervisor_status={3}' -f $Market, $childExitCode, $applicationStatus, $finalStatus)
    Write-Host ('Logs: {0} ; {1}' -f $script:ChildStdoutPath, $script:ChildStderrPath)
    if ($childExitCode -ne 0) { throw "Arcus live process exited with code $childExitCode; restart is blocked pending review and reconciliation." }
} catch {
    if ($script:SupervisorStatePath -and $script:SupervisorStatus -notlike 'BLOCKED_*' -and $script:SupervisorStatus -notlike 'CHILD_EXITED*') {
        Write-SupervisorState -Status 'SUPERVISOR_ERROR' -SelectedMarket $Market -Note 'Startup or monitoring failed; inspect the PowerShell error and account state before retrying.'
    }
    throw
} finally {
    if ($script:ChildProcess) {
        $script:ChildProcess.Refresh()
        if (-not $script:ChildProcess.HasExited) {
            # Ctrl+C is delivered to the shared console as well as the child.
            # Give Arcus time to execute its own cancel/reconcile/exit path.
            $null = $script:ChildProcess.WaitForExit(15000)
            $script:ChildProcess.Refresh()
            if (-not $script:ChildProcess.HasExited) {
                Write-SupervisorState -Status 'CHILD_STILL_RUNNING' -SelectedMarket $Market -ChildPid $script:ChildProcess.Id -Note 'Supervisor ended before child shutdown completed; the child account lock remains authoritative.'
                Write-Warning "Child process $($script:ChildProcess.Id) is still running; do not start another runner until its process and account state are reconciled."
            }
        }
        if ($script:ChildProcess.HasExited) {
            $script:ChildProcess.Refresh()
            $finalExitCode = [int]$script:ChildProcess.ExitCode
            $finalApplicationStatus = Get-ApplicationStatus -ProcessId $script:ChildProcess.Id -HealthDirectory $healthDirectory
            $finalStatus = if ($finalExitCode -eq 0 -and $finalApplicationStatus -eq 'STOPPED_ORDERS_CLEARED_FLAT') { 'CHILD_EXITED' } else { 'CHILD_EXITED_REVIEW_REQUIRED' }
            Write-SupervisorState -Status $finalStatus -SelectedMarket $Market -ChildPid $script:ChildProcess.Id -ChildExitCode $finalExitCode -ApplicationStatus $finalApplicationStatus -Note 'Process exited. No automatic restart; reconcile authoritative account state before a new start.'
        }
    }
    Release-AccountSupervisorLock
}
