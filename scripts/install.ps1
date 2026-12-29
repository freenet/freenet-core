# Freenet installer for Windows
# Usage: irm https://freenet.org/install.ps1 | iex
#
# This script installs Freenet to %LOCALAPPDATA%\Freenet\bin\ and optionally
# starts it at login (per-user registry entry + tray icon).
#
# Options (via environment variables):
#   FREENET_INSTALL_DIR  - Installation directory (default: %LOCALAPPDATA%\Freenet\bin)
#   FREENET_NO_SERVICE   - Set to 1 to skip service installation prompt
#   FREENET_VERSION      - Specific version to install (default: latest)

# Ed25519 public key that signs every release's SHA256SUMS.txt, as 64 lowercase
# hex characters (raw 32-byte key). MUST equal FREENET_RELEASE_PUBKEY in
# crates/core/src/bin/commands/update.rs, docker/freenet-node/release-signing-key.der,
# scripts/gateway-auto-update.sh, scripts/install.sh, and EXPECTED_PUBKEY_HEX
# in .github/workflows/cross-compile.yml.
# Assigned unconditionally, never from the environment.
$releasePubkeyHex = "eb2986604e34a3f985279a7e70852f3764d3347fe82074d92b1e4bc6336f8664"

# -- Helpers ----------------------------------------------------------

function Write-Info($msg) { Write-Host "info: $msg" -ForegroundColor Blue }
function Write-Success($msg) { Write-Host "success: $msg" -ForegroundColor Green }
function Write-Warn($msg) { Write-Host "warning: $msg" -ForegroundColor Yellow }
# Fail the install. Throws rather than exits: under `irm ... | iex`, `exit` would
# close the user's window before the message can be read. The entry point at the
# end of this file prints the message.
function Write-Err($msg) { throw $msg }

# Run a native executable without PowerShell 5.1 converting benign stderr lines
# into terminating NativeCommandError exceptions under $ErrorActionPreference="Stop",
# and without PowerShell 7.4+ $PSNativeCommandUseErrorActionPreference aborting
# before callers can inspect ExitCode.
function Invoke-NativeCommand {
    param(
        [Parameter(Mandatory=$true)][string]$FilePath,
        [string[]]$Arguments = @()
    )

    $prevEap = $ErrorActionPreference
    $hasNativePref = $null -ne (Get-Variable -Name PSNativeCommandUseErrorActionPreference -ErrorAction SilentlyContinue)
    if ($hasNativePref) {
        $prevNativePref = $PSNativeCommandUseErrorActionPreference
    }
    try {
        $ErrorActionPreference = "Continue"
        if ($hasNativePref) {
            $PSNativeCommandUseErrorActionPreference = $false
        }
        $global:LASTEXITCODE = 0
        $out = (& $FilePath @Arguments 2>$null) | Out-String
        return @{
            ExitCode = $LASTEXITCODE
            Output   = $out
        }
    } finally {
        $ErrorActionPreference = $prevEap
        if ($hasNativePref) {
            $PSNativeCommandUseErrorActionPreference = $prevNativePref
        }
    }
}

# Normalize and strictly validate a Freenet version string (strips at most one
# leading 'v' and requires strict semver so FREENET_VERSION cannot traverse URL paths).
function Resolve-ValidatedVersion {
    param([Parameter(Mandatory=$true)][string]$RawVersion)

    $norm = $RawVersion.Trim() -creplace '^v', ''
    if ($norm -notmatch '^\d+\.\d+\.\d+(?:-[0-9A-Za-z.]+)?(?:\+[0-9A-Za-z.-]+)?$') {
        Write-Err "Invalid version '$RawVersion': expected strict semver X.Y.Z."
    }
    return $norm
}

# Extract a normalized version string from a GitHub release tag URL
# (e.g. https://github.com/freenet/freenet-core/releases/tag/v0.2.174 -> 0.2.174).
# Returns $null if the URL does not point at a strict-semver release tag.
function Resolve-VersionFromReleaseUrl {
    param([string]$Url)

    if ([string]::IsNullOrWhiteSpace($Url)) {
        return $null
    }
    $clean = ($Url.Trim() -replace '[\?#].*$', '').TrimEnd('/')
    if ($clean -cmatch '^https://github\.com/freenet/freenet-core/releases/tag/v?(\d+\.\d+\.\d+(?:-[0-9A-Za-z.]+)?(?:\+[0-9A-Za-z.-]+)?)$') {
        return $Matches[1]
    }
    return $null
}

# Ensure TLS 1.2 is enabled on older PowerShell 5.1 (.NET Framework) hosts
# without overriding SystemDefault (0) on modern runtimes that support TLS 1.3.
function Enable-Tls12IfLegacy {
    try {
        if ([int][System.Net.ServicePointManager]::SecurityProtocol -ne 0) {
            [System.Net.ServicePointManager]::SecurityProtocol = [System.Net.ServicePointManager]::SecurityProtocol -bor [System.Net.SecurityProtocolType]::Tls12
        }
    } catch {
        # Best-effort on runtimes where ServicePointManager is obsolete/restricted.
    }
}

# Resolve the latest Freenet release version via GitHub's web redirect first
# (avoids unauthenticated api.github.com 60 req/hr IP rate limits), falling
# back to the REST API if redirect resolution fails.
function Get-LatestFreenetVersion {
    param(
        [string]$LatestUrl = "https://github.com/freenet/freenet-core/releases/latest",
        [string]$ApiUrl = "https://api.github.com/repos/freenet/freenet-core/releases/latest"
    )

    Enable-Tls12IfLegacy

    try {
        $req = [System.Net.HttpWebRequest]::Create($LatestUrl)
        $req.Method = "HEAD"
        $req.AllowAutoRedirect = $false
        $req.UserAgent = "freenet-installer"
        $req.Timeout = 15000
        $resp = $req.GetResponse()
        try {
            $location = $resp.Headers["Location"]
            if (-not [string]::IsNullOrWhiteSpace($location)) {
                $resolvedUrl = ([System.Uri]::new([System.Uri]$LatestUrl, $location)).AbsoluteUri
                $parsed = Resolve-VersionFromReleaseUrl -Url $resolvedUrl
                if ($parsed) {
                    return (Resolve-ValidatedVersion -RawVersion $parsed)
                }
            }
        } finally {
            $resp.Close()
        }
    } catch {
        # Fall back to the GitHub REST API below.
    }

    $ProgressPreference = "SilentlyContinue"
    $release = Invoke-RestMethod -Uri $ApiUrl -Headers @{ "User-Agent" = "freenet-installer" }
    return (Resolve-ValidatedVersion -RawVersion $release.tag_name)
}

# Verify SHA256SUMS.txt.sig against $PubkeyHex. Always requires a 64-byte
# signature file. Returns $true when OpenSSL >= 3.0 cryptographically verified
# the signature, or $false when OpenSSL >= 3.0 is not installed on PATH.
function Verify-ManifestSignature {
    param(
        [Parameter(Mandatory=$true)][string]$ManifestPath,
        [Parameter(Mandatory=$true)][string]$SigPath,
        [Parameter(Mandatory=$true)][string]$PubkeyHex,
        [Parameter(Mandatory=$true)][string]$WorkDir
    )

    if (-not (Test-Path $ManifestPath) -or (Get-Item -Path $ManifestPath).Length -eq 0) {
        Write-Err "SHA256SUMS.txt is missing or empty; refusing to install."
    }
    if (-not (Test-Path $SigPath)) {
        Write-Err "SHA256SUMS.txt.sig is missing; refusing to install an unverified release."
    }
    $sigLen = (Get-Item -Path $SigPath).Length
    if ($sigLen -ne 64) {
        Write-Err "SHA256SUMS.txt.sig has invalid length ($sigLen bytes, expected 64); refusing to install."
    }
    if ($PubkeyHex -notmatch '^[0-9a-f]{64}$') {
        Write-Err "Built-in release public key is malformed; refusing to install."
    }

    $opensslCmd = Get-Command openssl -CommandType Application -ErrorAction SilentlyContinue | Select-Object -First 1
    $hasOpenSsl3 = $false
    if ($opensslCmd) {
        try {
            $verRes = Invoke-NativeCommand -FilePath $opensslCmd.Source -Arguments @('version')
            if ($verRes.ExitCode -eq 0 -and $verRes.Output -match '^OpenSSL\s+(\d+)\.' -and [int]$Matches[1] -ge 3) {
                $hasOpenSsl3 = $true
            }
        } catch {
            $hasOpenSsl3 = $false
        }
    }

    if (-not $hasOpenSsl3) {
        Write-Warn "OpenSSL >= 3.0 not found on PATH; skipping ed25519 signature verification of SHA256SUMS.txt."
        Write-Warn "Will still verify SHA256 checksums and Windows Authenticode signatures."
        return $false
    }

    $spkiHex = "302a300506032b6570032100" + $PubkeyHex
    $derBytes = New-Object byte[] ($spkiHex.Length / 2)
    for ($i = 0; $i -lt $derBytes.Length; $i++) {
        $derBytes[$i] = [Convert]::ToByte($spkiHex.Substring($i * 2, 2), 16)
    }
    $pubkeyDerPath = Join-Path $WorkDir "release-pubkey.der"
    try {
        [System.IO.File]::WriteAllBytes($pubkeyDerPath, $derBytes)
        try {
            $verifyRes = Invoke-NativeCommand -FilePath $opensslCmd.Source -Arguments @(
                'pkeyutl', '-verify', '-pubin', '-keyform', 'DER',
                '-inkey', $pubkeyDerPath, '-rawin',
                '-in', $ManifestPath, '-sigfile', $SigPath
            )
        } catch {
            Write-Err "Failed to run openssl for release signature verification: $_"
        }
        if ($verifyRes.ExitCode -ne 0) {
            Write-Err "Release signature verification failed for SHA256SUMS.txt; refusing to install."
        }
        Write-Info "Release manifest signature verified."
        return $true
    } finally {
        if (Test-Path $pubkeyDerPath) {
            Remove-Item -Path $pubkeyDerPath -Force -ErrorAction SilentlyContinue
        }
    }
}

function Verify-AuthenticodeBinary {
    param(
        [Parameter(Mandatory=$true)][string]$FilePath,
        [Parameter(Mandatory=$true)][string]$Version,
        [Parameter(Mandatory=$true)][bool]$ExplicitVersionOverride,
        [Parameter(Mandatory=$true)][bool]$ManifestSigVerified
    )

    $sig = Get-AuthenticodeSignature -FilePath $FilePath
    if ($sig.Status -eq 'Valid') {
        if (-not $sig.TimeStamperCertificate) {
            Write-Err "Authenticode signature on $FilePath is missing a timestamp; refusing to install."
        }
        if ($sig.SignerCertificate.Subject -notmatch '(^|,\s*)CN=Freenet Project Inc(,|$)') {
            Write-Err "Unexpected Authenticode signer for ${FilePath}: '$($sig.SignerCertificate.Subject)'; refusing to install."
        }
        Write-Info "Authenticode signature verified for $(Split-Path -Leaf $FilePath)."
        return
    }

    if ($sig.Status -eq 'NotSigned') {
        # Windows Authenticode signing started in v0.2.131 (#5418). Only allow
        # an explicitly requested pre-0.2.131 release when SHA256SUMS.txt.sig
        # was cryptographically verified via OpenSSL >= 3.0 so no install can
        # proceed with zero cryptographic verification.
        $isLegacyPreSigned = $false
        if ($ExplicitVersionOverride -and $Version -match '^(\d+)\.(\d+)\.(\d+)(?:-[0-9A-Za-z.]+)?(?:\+[0-9A-Za-z.-]+)?$') {
            $parsedVer = New-Object System.Version([int]$Matches[1], [int]$Matches[2], [int]$Matches[3])
            $signedFloor = New-Object System.Version(0, 2, 131)
            if ($parsedVer -lt $signedFloor) {
                $isLegacyPreSigned = $true
            }
        }
        if ($isLegacyPreSigned -and $ManifestSigVerified) {
            Write-Warn "$(Split-Path -Leaf $FilePath) is not Authenticode-signed (pre-0.2.131 release verified via ed25519 manifest signature)."
            return
        }
        if ($isLegacyPreSigned -and -not $ManifestSigVerified) {
            Write-Err "$(Split-Path -Leaf $FilePath) is not Authenticode-signed and OpenSSL >= 3.0 was not available to verify SHA256SUMS.txt.sig; refusing to install an unverified legacy release."
        }
        Write-Err "Authenticode signature missing on $FilePath; refusing to install an unsigned binary."
    }

    Write-Err "Authenticode signature verification failed for $FilePath (Status: $($sig.Status)); refusing to install."
}

# Verify the extracted freenet.exe reports the requested release version before
# copying it into $installDir (stops cross-release replay/downgrade).
function Verify-ExtractedVersion {
    param(
        [Parameter(Mandatory=$true)][string]$BinaryPath,
        [Parameter(Mandatory=$true)][string]$ExpectedVersion
    )

    $expectedCore = $ExpectedVersion -replace '\+.*$', ''
    try {
        $res = Invoke-NativeCommand -FilePath $BinaryPath -Arguments @('--version')
    } catch {
        Write-Err "Failed to run extracted freenet.exe for version check: $_"
    }
    if ($res.ExitCode -ne 0) {
        Write-Err "Extracted freenet.exe exited with code $($res.ExitCode) during version check; refusing to install."
    }
    $reported = ""
    if ($res.Output -match '(\d+\.\d+\.\d+(?:-[0-9A-Za-z.]+)?)') {
        $reported = $Matches[1]
    }
    if ($reported -ne $expectedCore) {
        Write-Err "Extracted freenet.exe reported version '$reported', expected '$expectedCore'; refusing to install."
    }
}

# Parse SHA256SUMS.txt strictly into a hashtable (strip optional leading '*',
# validate 64-hex format, reject malformed, duplicate, missing, or empty manifests).
function Parse-ChecksumsManifest {
    param([Parameter(Mandatory=$true)][string]$ManifestPath)

    if (-not (Test-Path $ManifestPath) -or (Get-Item -Path $ManifestPath).Length -eq 0) {
        Write-Err "SHA256SUMS.txt is missing or empty; refusing to install."
    }

    $checksums = @{}
    foreach ($rawLine in (Get-Content -Path $ManifestPath)) {
        if ([string]::IsNullOrWhiteSpace($rawLine)) {
            continue
        }
        $line = $rawLine.Trim()
        if ($line -notmatch '^([0-9a-fA-F]{64})\s+\*?(\S+)$') {
            Write-Err "Malformed entry in SHA256SUMS.txt: $line"
        }
        $hash = $Matches[1].ToLower()
        $entryName = $Matches[2]
        if ($checksums.ContainsKey($entryName)) {
            Write-Err "Duplicate checksum entry for $entryName in SHA256SUMS.txt; refusing to install."
        }
        $checksums[$entryName] = $hash
    }
    if ($checksums.Count -eq 0) {
        Write-Err "SHA256SUMS.txt contains no checksum entries; refusing to install."
    }
    return $checksums
}

# Download a URL to a local file with the progress bar suppressed.
# In Windows PowerShell 5.1, Invoke-WebRequest updates the console progress bar
# on every buffer chunk unless $ProgressPreference is SilentlyContinue, which
# slows multi-megabyte downloads by ~10-20x. Assigning $ProgressPreference inside
# the function keeps it scoped locally so `irm ... | iex` does not mutate the
# caller's session preference.
function Invoke-DownloadFile {
    param(
        [Parameter(Mandatory=$true)][string]$Uri,
        [Parameter(Mandatory=$true)][string]$OutFile
    )
    $ProgressPreference = "SilentlyContinue"
    Invoke-WebRequest -Uri $Uri -OutFile $OutFile -UseBasicParsing
}

# Stop a running Freenet. Returns $true if one was stopped, so that the caller
# knows to start it again: `service stop` fails when there was nothing to stop.
# (`service status` would not do: it also fails for a running node that has no
# autostart entry.)
function Stop-Freenet {
    param([Parameter(Mandatory=$true)][string]$FilePath)

    # Releases up to 0.2.180 (see FREENET_VERSION) list processes through Windows
    # PowerShell 5.1 without dropping the module path of a PowerShell 7 session,
    # which 5.1 may not be able to use. They then find and stop nothing.
    $modulePath = $env:PSModulePath
    try {
        Remove-Item Env:PSModulePath -ErrorAction SilentlyContinue
        return ((Invoke-NativeCommand -FilePath $FilePath -Arguments @('service', 'stop')).ExitCode -eq 0)
    } catch {
        return $false
    } finally {
        $env:PSModulePath = $modulePath
    }
}

# Whether this window runs as Administrator. With UAC off, an administrator has no
# other kind.
function Test-IsElevated {
    try {
        $user = [Security.Principal.WindowsPrincipal][Security.Principal.WindowsIdentity]::GetCurrent()
        return $user.IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)
    } catch {
        return $false
    }
}

# Start Freenet again after Stop-Freenet. Returns whether that worked, and only
# warns if not, so it is safe to call from a finally block.
#
# `service start` leaves a wrapper running that inherits its output handles.
# Reading its output, or letting it write to ours when someone captures this
# script's output, would block for as long as the node runs, and so would
# Start-Process -Wait, which waits for descendants. Start-Process in a window of
# its own passes no handles on, and WaitForExit waits for that process only.
function Start-Freenet {
    param([Parameter(Mandatory=$true)][string]$FilePath)

    $problem = "it did not finish in 30 seconds"
    # A node that inherited this would keep ignoring the setting in config.toml.
    $telemetryEnv = $env:FREENET_TELEMETRY_ENABLED
    try {
        Remove-Item Env:FREENET_TELEMETRY_ENABLED -ErrorAction SilentlyContinue
        $proc = Start-Process -FilePath $FilePath -ArgumentList 'service', 'start' -WindowStyle Hidden -PassThru
        $null = $proc.Handle # without this, ExitCode is empty after WaitForExit
        if ($proc.WaitForExit(30000)) {
            if ($proc.ExitCode -eq 0) {
                Write-Success "Started Freenet again."
                if (Test-IsElevated) {
                    Write-Warn "Freenet now runs as Administrator, because this window does. To undo that, run 'freenet service stop' here, then 'freenet service start' in a normal PowerShell window."
                }
                return $true
            }
            $problem = "exit code $($proc.ExitCode)"
        }
    } catch {
        $problem = "$_"
    } finally {
        $env:FREENET_TELEMETRY_ENABLED = $telemetryEnv
    }
    Write-Warn "Freenet was running before this installer stopped it, and could not be started again: $problem"
    if (Test-IsElevated) {
        Write-Warn "Start it in a normal PowerShell window (not as Administrator) with: freenet service start"
    } else {
        Write-Warn "Start it with: freenet service start"
    }
    return $false
}

# These go through Invoke-NativeCommand because a release that has no such command
# (up to 0.2.177, see FREENET_VERSION) complains on stderr, which must not end the
# install.
function Save-TelemetryPreference {
    param(
        [Parameter(Mandatory=$true)][string]$FilePath,
        [Parameter(Mandatory=$true)][string]$Enabled
    )
    return ((Invoke-NativeCommand -FilePath $FilePath -Arguments @('set-telemetry-preference', "--enabled=$Enabled")).ExitCode -eq 0)
}

# Exit code 1 means the user was never asked. Anything else is an answer on file,
# or a release that could not save one.
function Test-TelemetryUnanswered {
    param([Parameter(Mandatory=$true)][string]$FilePath)
    return ((Invoke-NativeCommand -FilePath $FilePath -Arguments @('set-telemetry-preference', '--check-prompted')).ExitCode -eq 1)
}

# Put $StagedPath in place of $DestPath (same directory, absolute paths). The old
# file is moved aside, as `freenet update` does, and moved back if the new one
# cannot take its place. Retries because Windows can hold the lock on an exe
# briefly after its process is gone, and a virus scanner on a new file.
function Install-StagedBinary {
    param(
        [Parameter(Mandatory=$true)][string]$StagedPath,
        [Parameter(Mandatory=$true)][string]$DestPath
    )

    # A name `freenet update` also uses: it deletes any such files left behind.
    # It must be a free one: under `irm ... | iex` $PID is the user's shell, so an
    # earlier run in the same window may have left a file it could not delete.
    $n = 0
    do {
        $oldPath = [System.IO.Path]::ChangeExtension($DestPath, "old.$PID.$n")
        $n++
    } while (Test-Path -LiteralPath $oldPath)
    for ($try = 1; ; $try++) {
        try {
            if (Test-Path -LiteralPath $DestPath) {
                [System.IO.File]::Move($DestPath, $oldPath)
            }
            try {
                [System.IO.File]::Move($StagedPath, $DestPath)
            } finally {
                if (-not (Test-Path -LiteralPath $DestPath) -and (Test-Path -LiteralPath $oldPath)) {
                    [System.IO.File]::Move($oldPath, $DestPath)
                }
            }
            break
        } catch {
            if ($try -ge 10) { throw }
            Start-Sleep -Seconds 1
        }
    }
    Remove-Item -LiteralPath $oldPath -Force -ErrorAction SilentlyContinue
    if (Test-Path -LiteralPath $oldPath) {
        Write-Warn "Could not delete the previous version, $oldPath. If it is still running, switch to the new one with: freenet service restart"
    }
}

function Add-InstallDirToPath {
    param([Parameter(Mandatory=$true)][string]$InstallDir)

    $userPath = [Environment]::GetEnvironmentVariable("Path", "User")
    if ($userPath -notlike "*$InstallDir*") {
        Write-Info "Adding $InstallDir to user PATH..."
        [Environment]::SetEnvironmentVariable("Path", "$userPath;$InstallDir", "User")
        # Also update current session
        $env:Path = "$env:Path;$InstallDir"
        Write-Success "Added to PATH. New terminal windows will have freenet available."
    } else {
        Write-Info "$InstallDir is already in PATH."
    }
}

function Invoke-FreenetInstall {
# Set here, not at the top of the file, so that `irm ... | iex` does not change
# the caller's session. The helpers above inherit it, but functions from script
# modules (Expand-Archive, and Get-FileHash in PowerShell 5.1) do not, so those
# calls need -ErrorAction Stop.
$ErrorActionPreference = "Stop"

# Suppress the PowerShell 5.1 progress bar for downloads within this function
# scope only (does not leak into the caller's session).
$ProgressPreference = "SilentlyContinue"

# -- Platform check ---------------------------------------------------

if ([System.Environment]::Is64BitOperatingSystem -eq $false) {
    Write-Err "32-bit Windows is not supported. Please use a 64-bit system."
}

$arch = [System.Runtime.InteropServices.RuntimeInformation]::OSArchitecture
if ($arch -ne "X64") {
    Write-Err "Only x86_64 (AMD64) Windows is currently supported. Detected: $arch"
}

if ($PSVersionTable.PSVersion.Major -lt 5) {
    Write-Err "PowerShell 5.1 or later is required. Current: $($PSVersionTable.PSVersion)"
}

# -- Version resolution -----------------------------------------------

Enable-Tls12IfLegacy
$target = "x86_64-pc-windows-msvc"

if ($env:FREENET_VERSION) {
    $version = Resolve-ValidatedVersion -RawVersion $env:FREENET_VERSION
    Write-Info "Installing specified version: $version"
} else {
    Write-Info "Fetching latest version..."
    try {
        $version = Get-LatestFreenetVersion
    } catch {
        Write-Err "Failed to fetch latest version from GitHub: $_"
    }
    Write-Info "Latest version: $version"
}

# -- Administrator check ----------------------------------------------

# Only a warning: with UAC off, an administrator has no normal window. It comes
# before anything is downloaded or changed, but after a bad FREENET_VERSION has
# failed with nothing but its own error.
$elevated = Test-IsElevated
if ($elevated) {
    Write-Warn "This window is running as Administrator. Freenet does not need that: it installs only for the current user, $env:USERNAME."
    Write-Warn "If Freenet is started from this window, it runs as Administrator too, and a normal window cannot stop, restart or uninstall it."
    Write-Warn "To avoid that, press Ctrl+C now and run this installer in a normal PowerShell window."
}

# -- Install directory ------------------------------------------------

if ($env:FREENET_INSTALL_DIR) {
    $installDir = $env:FREENET_INSTALL_DIR
} else {
    $installDir = Join-Path $env:LOCALAPPDATA "Freenet\bin"
}

if (-not (Test-Path $installDir)) {
    Write-Info "Creating directory: $installDir"
    New-Item -ItemType Directory -Path $installDir -Force | Out-Null
}

# .NET resolves a relative path against another directory than PowerShell does.
$installDir = Convert-Path -LiteralPath $installDir
$installedFreenet = Join-Path $installDir "freenet.exe"
$stagedFreenet = Join-Path $installDir "freenet.exe.new"

# Set while a node that this script stopped still has to be started again.
$restartFreenet = $false
$restarted = $false

# -- Download ---------------------------------------------------------

$baseUrl = "https://github.com/freenet/freenet-core/releases/download/v$version"
$tempDir = Join-Path $env:TEMP "freenet-install-$([Guid]::NewGuid().ToString('N'))"
New-Item -ItemType Directory -Path $tempDir | Out-Null

try {
    # Download checksums and detached ed25519 signature (fail closed)
    $checksumsPath = Join-Path $tempDir "SHA256SUMS.txt"
    try {
        Write-Info "Downloading checksums..."
        Invoke-DownloadFile -Uri "$baseUrl/SHA256SUMS.txt" -OutFile $checksumsPath
    } catch {
        Write-Err "Failed to download SHA256SUMS.txt for version ${version}; refusing to install an unverified release: $_"
    }
    if (-not (Test-Path $checksumsPath) -or (Get-Item -Path $checksumsPath).Length -eq 0) {
        Write-Err "SHA256SUMS.txt is empty for version ${version}; refusing to install."
    }

    $sigPath = Join-Path $tempDir "SHA256SUMS.txt.sig"
    try {
        Write-Info "Downloading release signature..."
        Invoke-DownloadFile -Uri "$baseUrl/SHA256SUMS.txt.sig" -OutFile $sigPath
    } catch {
        Write-Err "Failed to download SHA256SUMS.txt.sig for version ${version}; refusing to install an unverified release: $_"
    }
    $manifestSigVerified = Verify-ManifestSignature -ManifestPath $checksumsPath -SigPath $sigPath -PubkeyHex $releasePubkeyHex -WorkDir $tempDir

    # Parse checksums strictly into a hashtable
    $checksums = Parse-ChecksumsManifest -ManifestPath $checksumsPath

    # Download and verify freenet (fail closed if missing from manifest or mismatched)
    $freenetZip = "freenet-$target.zip"
    if (-not $checksums.ContainsKey($freenetZip)) {
        Write-Err "No SHA256 checksum found for $freenetZip in SHA256SUMS.txt; refusing to install an unverified binary."
    }
    $freenetZipPath = Join-Path $tempDir $freenetZip
    Write-Info "Downloading freenet..."
    Invoke-DownloadFile -Uri "$baseUrl/$freenetZip" -OutFile $freenetZipPath

    Write-Info "Verifying freenet checksum..."
    $actual = (Get-FileHash -Path $freenetZipPath -Algorithm SHA256 -ErrorAction Stop).Hash.ToLower()
    $expected = $checksums[$freenetZip]
    if ($actual -ne $expected) {
        Write-Err "Checksum verification failed for $freenetZip`nExpected: $expected`nGot:      $actual"
    }

    # Download fdev (optional on older releases, but never install unverified)
    $fdevZip = "fdev-$target.zip"
    $fdevZipPath = Join-Path $tempDir $fdevZip
    try {
        Write-Info "Downloading fdev..."
        Invoke-DownloadFile -Uri "$baseUrl/$fdevZip" -OutFile $fdevZipPath
    } catch {
        Write-Warn "fdev not available for this release. Skipping."
        $fdevZipPath = $null
    }

    if ($fdevZipPath) {
        if (-not $checksums.ContainsKey($fdevZip)) {
            Write-Err "No SHA256 checksum found for $fdevZip in SHA256SUMS.txt; refusing to install an unverified binary."
        }
        Write-Info "Verifying fdev checksum..."
        $actual = (Get-FileHash -Path $fdevZipPath -Algorithm SHA256 -ErrorAction Stop).Hash.ToLower()
        $expected = $checksums[$fdevZip]
        if ($actual -ne $expected) {
            Write-Err "Checksum verification failed for $fdevZip`nExpected: $expected`nGot:      $actual"
        }
    }

    # -- Extract, verify Authenticode and version, and install --------

    $explicitVersionOverride = [bool]$env:FREENET_VERSION
    Write-Info "Installing to $installDir..."

    # Extract and verify freenet before copying into installDir
    $freenetExtract = Join-Path $tempDir "freenet-extract"
    Expand-Archive -Path $freenetZipPath -DestinationPath $freenetExtract -Force -ErrorAction Stop
    $freenetExe = Get-ChildItem -Path $freenetExtract -Filter "freenet.exe" -File -Recurse | Select-Object -First 1
    if (-not $freenetExe) {
        Write-Err "freenet.exe not found in archive"
    }
    Verify-AuthenticodeBinary -FilePath $freenetExe.FullName -Version $version -ExplicitVersionOverride $explicitVersionOverride -ManifestSigVerified $manifestSigVerified
    Verify-ExtractedVersion -BinaryPath $freenetExe.FullName -ExpectedVersion $version

    # Extract and verify fdev before copying into installDir
    if ($fdevZipPath -and (Test-Path $fdevZipPath)) {
        $fdevExtract = Join-Path $tempDir "fdev-extract"
        Expand-Archive -Path $fdevZipPath -DestinationPath $fdevExtract -Force -ErrorAction Stop
        $fdevExe = Get-ChildItem -Path $fdevExtract -Filter "fdev.exe" -File -Recurse | Select-Object -First 1
        if ($fdevExe) {
            Verify-AuthenticodeBinary -FilePath $fdevExe.FullName -Version $version -ExplicitVersionOverride $explicitVersionOverride -ManifestSigVerified $manifestSigVerified
            Copy-Item -Path $fdevExe.FullName -Destination (Join-Path $installDir "fdev.exe") -Force
        } else {
            Write-Warn "fdev.exe not found in archive. Skipping."
        }
    }

    # -- Telemetry opt-in ---------------------------------------------

    # Before the node is stopped, because the question may wait for an answer
    # that never comes, and because the node reads the answer when it starts.
    if ($env:FREENET_TELEMETRY_ENABLED) {
        if ($env:FREENET_TELEMETRY_ENABLED -match "^(true|1|yes)$") {
            if (Save-TelemetryPreference -FilePath $freenetExe.FullName -Enabled true) {
                Write-Info "Telemetry enabled (FREENET_TELEMETRY_ENABLED=$($env:FREENET_TELEMETRY_ENABLED))."
            } else {
                Write-Warn "Could not save telemetry preference; you can enable it in the node dashboard or config.toml."
            }
        } else {
            if (Save-TelemetryPreference -FilePath $freenetExe.FullName -Enabled false) {
                Write-Info "Telemetry kept off (FREENET_TELEMETRY_ENABLED=$($env:FREENET_TELEMETRY_ENABLED))."
            } else {
                Write-Warn "Could not save telemetry preference; telemetry remains off by default."
            }
        }
    } elseif ([Environment]::UserInteractive -and -not [Console]::IsInputRedirected) {
        if (Test-TelemetryUnanswered -FilePath $freenetExe.FullName) {
            Write-Host ""
            Write-Host "Freenet can send node telemetry to the public dashboard at https://telemetry.freenet.org to help improve the network."
            Write-Host "This includes your node's public IP address and port, public key, peer connections, contract keys, OS/architecture, version, and operation timings. Contract content is never sent."
            $shareTelemetry = ""
            try {
                $shareTelemetry = Read-Host "Share node telemetry? [y/N]"
            } catch {
                Write-Info "Telemetry is off by default. You can turn it on anytime in the node dashboard or config.toml."
                $shareTelemetry = $null
            }
            if ($null -ne $shareTelemetry) {
                if ($shareTelemetry -match "^[Yy](es)?$") {
                    if (Save-TelemetryPreference -FilePath $freenetExe.FullName -Enabled true) {
                        Write-Info "Telemetry enabled. You can change this anytime in the node dashboard or config.toml."
                    } else {
                        Write-Warn "Could not save telemetry preference; you can enable it in the node dashboard or config.toml."
                    }
                } else {
                    if (Save-TelemetryPreference -FilePath $freenetExe.FullName -Enabled false) {
                        Write-Info "Telemetry kept off. You can turn it on anytime in the node dashboard or config.toml."
                    } else {
                        Write-Warn "Could not save telemetry preference; telemetry remains off by default."
                    }
                }
            }
        }
    } else {
        Write-Info "Telemetry is off by default. You can turn it on anytime in the node dashboard or config.toml."
    }

    # -- Replace freenet.exe ------------------------------------------

    # Stop a running node only now that everything is downloaded, verified and
    # on the right disk: nothing that fails before this point takes it offline.
    Copy-Item -Path $freenetExe.FullName -Destination $stagedFreenet -Force
    if (Test-Path -LiteralPath $installedFreenet) {
        Write-Info "Existing installation found. Stopping Freenet if running..."
        # With the new version, which finds a node whatever its version, even if
        # the installed freenet.exe is too old for that or damaged.
        $restartFreenet = Stop-Freenet -FilePath $freenetExe.FullName
        if ($restartFreenet) {
            Start-Sleep -Seconds 2
        }
    }
    try {
        Install-StagedBinary -StagedPath $stagedFreenet -DestPath $installedFreenet
    } catch {
        Write-Err "Could not replace $installedFreenet, so the new version was not installed. If Freenet is still running, end every freenet.exe in Task Manager and run this installer again. $_"
    }

    # -- Verify installation ------------------------------------------

    try {
        $versionOutput = & $installedFreenet --version 2>&1
        Write-Success "Installed: $versionOutput"
    } catch {
        Write-Err "Installation failed - freenet.exe does not execute correctly."
    }

    # -- Start Freenet again if it was running ------------------------

    if ($restartFreenet) {
        $restartFreenet = $false
        $restarted = Start-Freenet -FilePath $installedFreenet
    }

    # -- Update PATH --------------------------------------------------

    Add-InstallDirToPath -InstallDir $installDir

    # -- Service installation -----------------------------------------

    if ($env:FREENET_NO_SERVICE -eq "1") {
        Write-Info "Skipping service installation (FREENET_NO_SERVICE=1)."
    } elseif ([Environment]::UserInteractive -and [Console]::In -ne $null) {
        # Interactive terminal - prompt the user
        Write-Host ""
        $installService = Read-Host "Install Freenet as a background service? (starts on login with tray icon) [Y/n]"
        if ($installService -eq "" -or $installService -match "^[Yy]") {
            Write-Info "Installing service..."
            & $installedFreenet service install
            if ($LASTEXITCODE -ne 0) {
                Write-Warn "Service installation failed (exit code $LASTEXITCODE)."
                Write-Warn "You can retry later with: freenet service install"
            }
        } else {
            Write-Info "Skipping service installation."
            Write-Info "You can install the service later with: freenet service install"
        }
    } else {
        # Non-interactive (piped via iex) - install service by default
        Write-Info "Installing service..."
        & $installedFreenet service install
        if ($LASTEXITCODE -ne 0) {
            Write-Warn "Service installation failed (exit code $LASTEXITCODE)."
            Write-Warn "You can retry later with: freenet service install"
        }
    }

    # -- Done ---------------------------------------------------------

    Write-Host ""
    Write-Success "Freenet installation complete!"
    Write-Host ""
    if ($restarted) {
        Write-Host "Freenet was running before, so it was started again."
        if ($elevated) {
            Write-Host "It now runs as Administrator. The warning above says how to undo that."
        }
    } else {
        if ($elevated) {
            Write-Host "To start Freenet now, in a new PowerShell window (not as Administrator):"
        } else {
            Write-Host "To start Freenet now:"
        }
        Write-Host "  freenet service start"
        Write-Host ""
        Write-Host "Or run manually:"
        Write-Host "  freenet network"
    }
    Write-Host ""
    Write-Host "Dashboard: http://127.0.0.1:7509/"
    Write-Host ""

} finally {
    # Something failed, or the user pressed Ctrl+C, while the node was stopped.
    if ($restartFreenet) {
        $null = Start-Freenet -FilePath $installedFreenet
    }
    Remove-Item -LiteralPath $stagedFreenet -Force -ErrorAction SilentlyContinue
    # Clean up temp directory
    if (Test-Path $tempDir) {
        Remove-Item -Path $tempDir -Recurse -Force -ErrorAction SilentlyContinue
    }
}
}

# Run installer entrypoint unless dot-sourced by scripts/test-install-ps1.ps1
# with FREENET_INSTALL_PS1_LIB=1 to load helper functions for unit testing.
if ($env:FREENET_INSTALL_PS1_LIB -ne "1") {
    try {
        Invoke-FreenetInstall
    } catch {
        Write-Host "error: $_" -ForegroundColor Red
        # `exit` is safe only when this script runs as a file: under iex it would
        # end the caller's session. $PSCommandPath is empty under iex, even when a
        # script file calls iex.
        if ($PSCommandPath) {
            exit 1
        }
        # Keeps the window open, and still fails `powershell -Command "irm ... | iex"`.
        throw
    }
}
