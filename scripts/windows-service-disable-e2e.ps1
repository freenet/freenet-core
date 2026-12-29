# End-to-end check of the `freenet service` commands, `freenet uninstall`
# and `set-telemetry-preference` on Windows, against the DEFAULT config
# directory, with the real autostart entry, wrapper, tray and node (#5133).
#
# Those commands used to resolve Roaming AppData while the node reads Local
# AppData, so `service disable` never reached the node. Fixing that makes the
# node's idle state (`run_disabled_idle`) reachable under the Windows wrapper
# for the first time, so this also checks that the wrapper stays up over an
# idle node without a restart loop, and that a node still starts and can still
# be updated:
#
#   1. the latest release is installed and serving, and running install.ps1
#      again over the running node leaves a new one serving;
#   2. this build is copied over it, with a disable marker in Roaming like the
#      one an older `service disable` left behind: the node must still start;
#   3. telemetry preference, report, disable, restart, enable, stop, start, and
#      `service uninstall`, each checked by looking at the processes;
#   4. this build runs `freenet update --force` to the latest release, which
#      must install, replace the running wrapper and node, and serve;
#   5. this build is copied back and `freenet uninstall --purge` removes
#      everything but freenet.exe, which cannot delete itself while it runs.
#
# NOT covered: the automatic update (the node exits 42 and the wrapper runs
# `freenet update --quiet`). This build has it turned off, and step 2 is a file
# copy, not the updater. .github/workflows/old-updater-rehearsal.yml, started by
# hand, runs that path for released binaries.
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
$dataDir = Join-Path $env:LOCALAPPDATA 'The Freenet Project Inc\Freenet\data'
$cacheDir = Join-Path $env:LOCALAPPDATA 'The Freenet Project Inc\Freenet\cache'
$work = Join-Path $env:RUNNER_TEMP 'service-disable-e2e'
New-Item -ItemType Directory -Path $work -Force | Out-Null
$script:callNo = 0
$script:runningRelease = $true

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
    # freenet lists processes through Windows PowerShell 5.1, which may not
    # load modules from the path this PowerShell 7 session passes on. This
    # build drops that path itself, so it is tested with it, as a user of
    # PowerShell 7 would run it. Releases up to 0.2.180 do not.
    $modulePath = $env:PSModulePath
    if ($script:runningRelease) { Remove-Item Env:PSModulePath }
    try {
        $p = Start-Process -FilePath $bin -ArgumentList $Arguments -NoNewWindow -PassThru `
            -RedirectStandardOutput $out -RedirectStandardError $err
    } finally { $env:PSModulePath = $modulePath }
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

# No wrapper and no node, neither when the command returns nor shortly after: a
# wrapper that survived would start a new node.
function Assert-Gone([string]$When) {
    for ($i = 0; $i -lt 8; $i++) {
        $left = "$(Get-ServicePids '(network|service run-wrapper)')"
        if ($left) { throw "FAILED: $When`: Freenet is running ($left)" }
        Start-Sleep -Seconds 1
    }
    Assert-That (-not (Test-Serving)) "$When`: nothing runs and nothing answers on port 7509"
}

function Get-Autostart {
    (Get-ItemProperty 'HKCU:\Software\Microsoft\Windows\CurrentVersion\Run' -ErrorAction SilentlyContinue).Freenet
}

# Exactly one wrapper and one node, serving. Returns both process ids.
function Assert-Running([string]$When) {
    Wait-Until { Test-Serving } 120 "$When`: the node serves"
    $node = "$(Get-ServicePids 'network')"
    $wrapper = "$(Get-ServicePids 'service run-wrapper')"
    Assert-That ($node -match '^\d+$' -and $wrapper -match '^\d+$') "$When`: one node ($node) and one wrapper ($wrapper) run"
    return [pscustomobject]@{ Node = $node; Wrapper = $wrapper }
}

function Assert-HasData([string]$When) {
    foreach ($dir in $dataDir, $localConfig, $logDir) {
        Assert-That (Test-Path (Join-Path $dir '*')) "$When`: there is something in $dir"
    }
}

function Assert-DataGone([string]$When) {
    foreach ($dir in $dataDir, $localConfig, $logDir, $cacheDir) {
        Assert-That (-not (Test-Path $dir)) "$When`: $dir is gone"
    }
}

function Install-ThisBuild {
    for ($try = 1; ; $try++) {
        # Windows can hold the lock on an exe briefly after its process is gone.
        try { Copy-Item -Path $Exe -Destination $bin -Force; break }
        catch { if ($try -eq 10) { throw }; Start-Sleep -Seconds 1 }
    }
    $script:runningRelease = $false
}

# Run install.ps1 as a user would, without its questions.
function Invoke-Installer {
    $env:FREENET_NO_SERVICE = '1'
    $env:FREENET_TELEMETRY_ENABLED = 'false'
    for ($try = 1; ; $try++) {
        & powershell.exe -NoProfile -ExecutionPolicy Bypass -File (Join-Path $repo 'scripts\install.ps1')
        if ($LASTEXITCODE -eq 0) { break }
        if ($try -eq 3) { throw 'install.ps1 failed three times' }
        Start-Sleep -Seconds 20
    }
    # Only for the installer: a command that inherited it would take the
    # telemetry setting from here rather than from the file under test.
    Remove-Item Env:FREENET_TELEMETRY_ENABLED, Env:FREENET_NO_SERVICE
}

# The value of a top-level `key = value` line, or $null.
function Get-TomlValue([string]$Toml, [string]$Key) {
    if ($Toml -match "(?m)^$Key\s*=\s*(\S+)\s*$") { return $Matches[1] }
    return $null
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
    Invoke-Installer
    $releaseHash = (Get-FileHash $bin).Hash
    Assert-That ((Invoke-Freenet service, install).Code -eq 0) 'the release registers autostart'
    Assert-That ((Invoke-Freenet service, start).Code -eq 0) 'the release starts'
    $before = Assert-Running 'the release'
    Invoke-Installer
    $after = Assert-Running 'after running install.ps1 again'
    Assert-That ($after.Node -ne $before.Node -and $after.Wrapper -ne $before.Wrapper) 'install.ps1 restarted the node and wrapper'
    $null = Invoke-Freenet service, stop
    Wait-Until { (Get-ServicePids '(network|service run-wrapper)').Count -eq 0 } 30 'the release stopped'

    Write-Host '=== 2. This build replaces it, with an old disable marker in Roaming'
    Remove-Item $localMarker -ErrorAction SilentlyContinue
    New-Item -ItemType Directory -Path $roamingConfig -Force | Out-Null
    Set-Content -Path $roamingMarker -Value 'written by an older freenet service disable'
    Install-ThisBuild
    $buildHash = (Get-FileHash $bin).Hash
    Assert-That ($buildHash -ne $releaseHash) 'this build differs from the release'

    Write-Host '=== 3a. The telemetry answer lands in the config.toml the node reads'
    Assert-That (Test-Path $localToml) 'the node keeps config.toml in Local AppData'
    foreach ($answer in 'true', 'false') {
        Assert-That ((Invoke-Freenet set-telemetry-preference, "--enabled=$answer").Code -eq 0) "telemetry answer $answer is saved"
        Assert-That ((Get-TomlValue (Get-Content -Raw $localToml) 'telemetry-enabled') -eq $answer) "the node's config.toml says $answer"
    }
    # A fresh install answers before the node has written a config.toml. The
    # answer waits in its own file, which the first start folds in (after 3b).
    Remove-Item $localToml
    $pending = Join-Path $localConfig 'telemetry-preference.toml'
    Assert-That ((Invoke-Freenet set-telemetry-preference, '--enabled=false').Code -eq 0) 'a fresh-install answer is saved'
    Assert-That (Test-Path $pending) 'the fresh-install answer waits where the node looks'
    Assert-That ((Invoke-Freenet set-telemetry-preference, '--check-prompted').Code -eq 0) 'the installer would not ask again'

    Write-Host '=== 3b. An old Roaming marker does not stop the node'
    Assert-That ((Invoke-Freenet service, start).Code -eq 0) 'this build starts'
    Wait-Until { Test-Serving } 120 'the node serves despite the Roaming marker'
    Assert-That ((Get-TomlValue (Get-Content -Raw $localToml) 'telemetry-prompted') -eq 'true') 'the first start took over the fresh-install answer'
    Assert-That (-not (Test-Path $pending)) 'the pending answer file is gone'
    $status = Invoke-Freenet service, status
    Assert-That ($status.Code -eq 0 -and $status.Text.Contains('NOT disabled')) 'status calls the old marker ineffective'
    Assert-That (-not $status.Text.Contains('DISABLED (via')) 'status does not claim the node is disabled'

    Write-Host '=== 3c. The report carries the node config'
    $report = Join-Path $work 'report.json'
    Assert-That ((Invoke-Freenet service, report, '--no-message', '--local', "`"$report`"").Code -eq 0) 'report is saved'
    $config = "$((Get-Content -Raw $report | ConvertFrom-Json).config)"
    # The report redacts paths and the network port, but not this value, and a
    # default node does write it. Only the node's own config.toml has it (see
    # 3b): there is no config.toml in Roaming.
    Assert-That (-not (Test-Path (Join-Path $roamingConfig 'config.toml'))) 'Roaming has no config.toml to mistake for it'
    Assert-That ((Get-TomlValue $config 'telemetry-prompted') -eq 'true') 'the report contains the config.toml of the node'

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
    $run = Get-Autostart
    Assert-That ($run -eq "`"$bin`" service run-wrapper") "autostart entry is unchanged ($run)"

    Write-Host '=== 3g. Stop, start and restart'
    Assert-That ((Invoke-Freenet service, stop).Code -eq 0) 'stop succeeds'
    Assert-Gone 'after stop'
    Assert-That ((Invoke-Freenet service, status).Code -eq 3) 'status exits 3 for a stopped service'
    Assert-That ((Invoke-Freenet service, start).Code -eq 0) 'start succeeds'
    $before = Assert-Running 'after start'
    Assert-That ((Invoke-Freenet service, status).Code -eq 0) 'status exits 0 for a running service'
    Assert-That ((Invoke-Freenet service, restart).Code -eq 0) 'restart succeeds'
    $after = Assert-Running 'after restart'
    Assert-That ($after.Node -ne $before.Node -and $after.Wrapper -ne $before.Wrapper) 'restart replaced the wrapper and the node'

    Write-Host '=== 3h. Uninstalling a running service, with and without its data'
    Assert-That ((Invoke-Freenet service, uninstall, '--keep-data').Code -eq 0) 'uninstall --keep-data succeeds'
    Assert-Gone 'after uninstall --keep-data'
    Assert-That (-not (Get-Autostart)) 'the autostart entry is gone'
    Assert-HasData 'after uninstall --keep-data'
    Assert-That (Test-Path $localToml) 'config.toml is still there'
    Assert-That ((Invoke-Freenet service, install).Code -eq 0) 'the service installs again'
    Assert-That ((Invoke-Freenet service, start).Code -eq 0) 'it starts again'
    $null = Assert-Running 'after installing again'
    Assert-HasData 'before uninstall --purge'
    Assert-That ((Invoke-Freenet service, uninstall, '--purge').Code -eq 0) 'uninstall --purge succeeds'
    Assert-Gone 'after uninstall --purge'
    Assert-That (-not (Get-Autostart)) 'the autostart entry is gone'
    Assert-DataGone 'after uninstall --purge'
    Assert-That ((Invoke-Freenet service, install).Code -eq 0) 'the service installs after a purge'
    Assert-That ((Invoke-Freenet service, start).Code -eq 0) 'it starts after a purge'
    $null = Assert-Running 'after a purge and a new install'

    Write-Host '=== 4. This build updates to the latest release'
    $oldNode = "$(Get-ServicePids 'network')"
    $oldWrapper = "$(Get-ServicePids 'service run-wrapper')"
    Assert-That ($oldNode -match '^\d+$' -and $oldWrapper -match '^\d+$') "one node ($oldNode) and one wrapper ($oldWrapper) before the update"
    for ($try = 1; ; $try++) {
        $update = Invoke-Freenet update, '--force' 600
        if ($update.Code -eq 0) { break }
        if ($try -eq 3) {
            if ($update.Text -match 'rate.?limit') {
                throw 'INFRASTRUCTURE, not a product failure: GitHub rate-limited this runner, so the update was not tested. Re-run the job.'
            }
            throw 'freenet update --force failed three times'
        }
        Start-Sleep -Seconds 30
    }
    Assert-That ($update.Text.Contains('Service restarted successfully.')) 'the updater restarted the service'
    Assert-That ((Get-FileHash $bin).Hash -ne $buildHash) 'the update replaced this build'
    # The updater can rename the running exe, so a new hash and a serving node
    # do not show that anything restarted. New processes do.
    Wait-Until {
        $node = "$(Get-ServicePids 'network')"
        $wrapper = "$(Get-ServicePids 'service run-wrapper')"
        $node -match '^\d+$' -and $node -ne $oldNode -and $wrapper -match '^\d+$' -and $wrapper -ne $oldWrapper
    } 60 'the update replaced the wrapper and the node process'
    Wait-Until { Test-Serving } 120 'the updated node serves'

    Write-Host '=== 5. freenet uninstall --purge removes a running Freenet'
    $script:runningRelease = $true
    Assert-That ((Invoke-Freenet service, stop).Code -eq 0) 'the updated release stops'
    Install-ThisBuild
    Assert-That ((Invoke-Freenet service, start).Code -eq 0) 'this build starts again'
    $null = Assert-Running 'before freenet uninstall'
    Assert-HasData 'before freenet uninstall --purge'
    $fdev = Join-Path (Split-Path $bin) 'fdev.exe'
    Assert-That (Test-Path $fdev) 'fdev.exe is installed'
    $uninstall = Invoke-Freenet uninstall, '--purge'
    Assert-That ($uninstall.Code -eq 0) 'freenet uninstall --purge succeeds'
    Assert-That ($uninstall.Text.Contains('Cannot remove running binary')) 'it says that freenet.exe is left'
    Assert-That (-not (Test-Path $fdev)) 'fdev.exe is gone'
    Assert-Gone 'after freenet uninstall --purge'
    Assert-That (-not (Get-Autostart)) 'the autostart entry is gone'
    Assert-DataGone 'after freenet uninstall --purge'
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
