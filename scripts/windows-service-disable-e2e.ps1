# End-to-end check of `freenet service disable` / `enable` / `status` / `report`
# and `set-telemetry-preference` on Windows, against the DEFAULT config
# directory, with the real autostart entry, wrapper, tray and node (#5133).
#
# Those commands used to resolve Roaming AppData while the node reads Local
# AppData, so `service disable` never reached the node. Fixing that makes the
# node's idle state (`run_disabled_idle`) reachable under the Windows wrapper
# for the first time, so this also proves that the wrapper stays up over an
# idle node without a restart loop, and that nothing here stops a node from
# starting or updating:
#
#   1. the latest release is installed and serving;
#   2. this build replaces it, with a disable marker in Roaming like the one an
#      older `service disable` left behind: the node must still start;
#   3. telemetry preference, report, disable, restart, enable;
#   4. this build runs `freenet update --force` to the latest release, which
#      must install, restart and serve.
#
# Usage: windows-service-disable-e2e.ps1 -Exe <freenet.exe>
# The binary must be built with debug assertions OFF (a debug build has no
# default config directory) and with FREENET_GIT_IS_DIRTY=1 (so it does not
# update itself before step 4 asks it to).
#
# It uses the real user profile, port 7509 and HKCU Run key, so it refuses to
# run outside GitHub Actions.
param([Parameter(Mandatory)][string]$Exe)

$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $false

if ($env:GITHUB_ACTIONS -ne 'true') {
    throw 'This script replaces the Freenet install of the current user; it only runs in GitHub Actions.'
}

$repo = Split-Path -Parent $PSScriptRoot
$bin = Join-Path $env:LOCALAPPDATA 'Freenet\bin\freenet.exe'
$localConfig = Join-Path $env:LOCALAPPDATA 'The Freenet Project Inc\Freenet\config'
$roamingConfig = Join-Path $env:APPDATA 'The Freenet Project Inc\Freenet\config'
$markerName = 'daemon-disabled'
$localMarker = Join-Path $localConfig $markerName
$roamingMarker = Join-Path $roamingConfig $markerName
$localToml = Join-Path $localConfig 'config.toml'
$logDir = Join-Path $env:LOCALAPPDATA 'freenet\logs'
$work = Join-Path $env:RUNNER_TEMP 'service-disable-e2e'
New-Item -ItemType Directory -Path $work -Force | Out-Null
$script:callNo = 0

function Assert-That([bool]$Condition, [string]$What) {
    if (-not $Condition) { throw "FAILED: $What" }
    Write-Host "ok - $What"
}

# Run a freenet command and return its exit code and output.
#
# Output goes to files and only the process itself is waited for. `service
# start` leaves a wrapper running that inherits its output handles, so reading
# a pipe (`$x = & freenet ...`) or `Start-Process -Wait`, which waits for
# descendants, would never return.
function Invoke-Freenet([string[]]$Arguments, [int]$TimeoutSecs = 120) {
    $script:callNo++
    $out = Join-Path $work "call$($script:callNo).out"
    $err = Join-Path $work "call$($script:callNo).err"
    $p = Start-Process -FilePath $bin -ArgumentList $Arguments -NoNewWindow -PassThru `
        -RedirectStandardOutput $out -RedirectStandardError $err
    $null = $p.Handle # without this, ExitCode is empty after WaitForExit
    if (-not $p.WaitForExit($TimeoutSecs * 1000)) {
        $p.Kill()
        throw "freenet $Arguments did not finish in $TimeoutSecs s"
    }
    $text = (@(Get-Content $out -ErrorAction SilentlyContinue) +
        @(Get-Content $err -ErrorAction SilentlyContinue)) -join "`n"
    Write-Host "> freenet $Arguments  [exit $($p.ExitCode)]`n$text"
    return [pscustomobject]@{ Code = $p.ExitCode; Text = $text }
}

function Get-ServicePids([string]$Subcommand) {
    @(Get-CimInstance Win32_Process -Filter "Name='freenet.exe'" |
            Where-Object { $_.CommandLine -match "freenet\.exe`"?\s+$Subcommand\s*$" } |
            ForEach-Object { $_.ProcessId } | Sort-Object)
}

function Test-Serving {
    try {
        $null = Invoke-RestMethod -Uri 'http://127.0.0.1:7509/v1/version' -TimeoutSec 2
        return $true
    } catch { return $false }
}

function Wait-Until([scriptblock]$Condition, [int]$Secs, [string]$What) {
    $deadline = (Get-Date).AddSeconds($Secs)
    while ((Get-Date) -lt $deadline) {
        if (& $Condition) { Write-Host "ok - $What"; return }
        Start-Sleep -Seconds 1
    }
    throw "FAILED: not within ${Secs}s: $What"
}

# The node process is up but idle, and the same wrapper and node stay up: a
# wrapper that kept restarting the node would show a new node PID.
function Assert-IdleAndStable([string]$When) {
    Wait-Until { (Get-ServicePids 'network').Count -eq 1 } 90 "$When`: a node process is running"
    $node = "$(Get-ServicePids 'network')"
    $wrapper = "$(Get-ServicePids 'service run-wrapper')"
    Assert-That ($wrapper -match '^\d+$') "$When`: exactly one wrapper is running ($wrapper)"
    for ($i = 0; $i -lt 30; $i++) {
        if (Test-Serving) { throw "FAILED: $When`: the node serves although it is disabled" }
        Start-Sleep -Seconds 2
    }
    Assert-That ("$(Get-ServicePids 'network')" -eq $node) "$When`: the same idle node is still running after 60s"
    Assert-That ("$(Get-ServicePids 'service run-wrapper')" -eq $wrapper) "$When`: the same wrapper is still running"
}

try {
    Write-Host '=== 1. Latest release, installed and serving'
    Assert-That (-not (Test-Path $bin)) 'the runner starts without Freenet'
    $env:FREENET_NO_SERVICE = '1'
    $env:FREENET_TELEMETRY_ENABLED = 'false'
    for ($try = 1; ; $try++) {
        & powershell.exe -NoProfile -ExecutionPolicy Bypass -File (Join-Path $repo 'scripts\install.ps1')
        if ($LASTEXITCODE -eq 0) { break }
        if ($try -eq 3) { throw 'install.ps1 failed three times' }
        Start-Sleep -Seconds 20
    }
    # Only for the installer: a node or command that inherited it would take the
    # telemetry setting from here rather than from the file under test.
    Remove-Item Env:FREENET_TELEMETRY_ENABLED, Env:FREENET_NO_SERVICE
    $releaseHash = (Get-FileHash $bin).Hash
    Assert-That ((Invoke-Freenet service, install).Code -eq 0) 'the release registers autostart'
    Assert-That ((Invoke-Freenet service, start).Code -eq 0) 'the release starts'
    Wait-Until { Test-Serving } 120 'the release serves'
    $null = Invoke-Freenet service, stop
    Wait-Until { (Get-ServicePids '(network|service run-wrapper)').Count -eq 0 } 30 'the release stopped'

    Write-Host '=== 2. This build replaces it, with an old disable marker in Roaming'
    Remove-Item $localMarker -ErrorAction SilentlyContinue
    New-Item -ItemType Directory -Path $roamingConfig -Force | Out-Null
    Set-Content -Path $roamingMarker -Value 'written by an older freenet service disable'
    Copy-Item -Path $Exe -Destination $bin -Force
    $buildHash = (Get-FileHash $bin).Hash
    Assert-That ($buildHash -ne $releaseHash) 'this build differs from the release'

    Write-Host '=== 3a. The telemetry answer lands in the config.toml the node reads'
    Assert-That (Test-Path $localToml) 'the node keeps config.toml in Local AppData'
    foreach ($answer in 'true', 'false') {
        Assert-That ((Invoke-Freenet set-telemetry-preference, "--enabled=$answer").Code -eq 0) "telemetry answer $answer is saved"
        Assert-That ((Get-Content -Raw $localToml) -match "(?m)^telemetry-enabled\s*=\s*$answer\s*$") "the node's config.toml says $answer"
    }
    Assert-That ((Invoke-Freenet set-telemetry-preference, '--check-prompted').Code -eq 0) 'the installer would not ask again'

    Write-Host '=== 3b. An old Roaming marker does not stop the node'
    Assert-That ((Invoke-Freenet service, start).Code -eq 0) 'this build starts'
    Wait-Until { Test-Serving } 120 'the node serves despite the Roaming marker'
    $status = Invoke-Freenet service, status
    Assert-That ($status.Code -eq 0 -and $status.Text.Contains('NOT disabled')) 'status calls the old marker ineffective'
    Assert-That (-not $status.Text.Contains('DISABLED (via')) 'status does not claim the node is disabled'

    Write-Host '=== 3c. The report carries the node config'
    $report = Join-Path $work 'report.json'
    Assert-That ((Invoke-Freenet service, report, '--no-message', '--local', "`"$report`"").Code -eq 0) 'report is saved'
    $config = (Get-Content -Raw $report | ConvertFrom-Json).config
    Assert-That ("$config" -match 'ws-api-port') 'the report contains the config.toml of the node'

    Write-Host '=== 3d. Disable takes the node off the network and it stays off'
    Assert-That ((Invoke-Freenet service, disable).Code -eq 0) 'disable succeeds'
    Assert-That (Test-Path $localMarker) 'the marker is where the node looks'
    Assert-IdleAndStable 'after disable'
    Assert-That ((Invoke-Freenet service, status).Text.Contains('DISABLED (via')) 'status says it is disabled'
    Assert-That ((Invoke-Freenet service, restart).Code -eq 0) 'restart succeeds'
    Assert-IdleAndStable 'after a restart while disabled'

    Write-Host '=== 3e. Enable brings the node back'
    Assert-That ((Invoke-Freenet service, enable).Code -eq 0) 'enable succeeds'
    Assert-That (-not (Test-Path $localMarker)) 'the marker is gone'
    Assert-That (-not (Test-Path $roamingMarker)) 'the old Roaming marker is gone too'
    Wait-Until { Test-Serving } 120 'the node serves again'

    Write-Host '=== 3f. Autostart still launches the wrapper'
    $run = (Get-ItemProperty 'HKCU:\Software\Microsoft\Windows\CurrentVersion\Run').Freenet
    Assert-That ($run -eq "`"$bin`" service run-wrapper") "autostart entry is unchanged ($run)"

    Write-Host '=== 4. This build updates to the latest release'
    for ($try = 1; ; $try++) {
        if ((Invoke-Freenet update, '--force' 600).Code -eq 0) { break }
        if ($try -eq 3) { throw 'freenet update --force failed three times' }
        Start-Sleep -Seconds 30
    }
    Assert-That ((Get-FileHash $bin).Hash -ne $buildHash) 'the update replaced this build'
    Wait-Until { Test-Serving } 120 'the updated node serves'
    Assert-That ((Get-ServicePids 'service run-wrapper').Count -eq 1) 'one wrapper is running after the update'
    Write-Host 'All checks passed.'
} catch {
    Write-Host "::error::$_"
    Write-Host '=== freenet processes'
    Get-CimInstance Win32_Process -Filter "Name='freenet.exe'" | Select-Object ProcessId, CommandLine | Format-List | Out-Host
    foreach ($log in Get-ChildItem $logDir -File -ErrorAction SilentlyContinue) {
        Write-Host "=== Tail of $($log.FullName)"
        Get-Content $log.FullName -Tail 60 -ErrorAction SilentlyContinue | Out-Host
    }
    throw
} finally {
    if (Test-Path $bin) {
        Start-Process -FilePath $bin -ArgumentList 'service', 'uninstall', '--keep-data' -NoNewWindow -PassThru |
            ForEach-Object { $null = $_.WaitForExit(60000) }
    }
}
