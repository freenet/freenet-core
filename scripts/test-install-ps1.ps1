# Unit tests for security-critical helpers in scripts/install.ps1.
#
# Dot-sources scripts/install.ps1 with FREENET_INSTALL_PS1_LIB=1 (suppressing
# the main installer entrypoint) and exercises:
#   1. Resolve-ValidatedVersion (strict semver normalization and traversal rejection)
#   2. Parse-ChecksumsManifest (exact entries, '*' prefix, duplicates, malformed, empty)
#   3. Verify-ManifestSignature (valid, tampered, wrong key, wrong length, missing, no OpenSSL 3)
#   4. Verify-AuthenticodeBinary (Valid, missing timestamp, wrong/spoofed CN, NotSigned,
#      legacy pre-0.2.131 with and without verified ed25519 manifest, HashMismatch, real cmdlet)
#   5. Verify-ExtractedVersion and Invoke-NativeCommand (matching, benign stderr under Stop,
#      mismatching/replayed version, non-zero exit, unparseable output)
#   6. Resolve-VersionFromReleaseUrl and Get-LatestFreenetVersion (redirect-first, API fallback)
#   7. Invoke-DownloadFile and $ProgressPreference scoping (PS 5.1 download speedup without caller leak)
#   8. Invoke-FreenetInstall upgrades: a running node is stopped only for the replacement of
#      freenet.exe and started again, whether or not that works
#   9. Test-IsElevated, and what an install as Administrator warns about
#
# Usage:
#   powershell.exe -NoProfile -ExecutionPolicy Bypass -File scripts/test-install-ps1.ps1
#   pwsh -NoProfile -File scripts/test-install-ps1.ps1

$ErrorActionPreference = "Stop"

$scriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$installPs1 = Join-Path $scriptDir "install.ps1"
if (-not (Test-Path $installPs1)) {
    Write-Host "FAIL  missing $installPs1" -ForegroundColor Red
    exit 2
}

$script:fails = 0
function Pass($name) {
    Write-Host "PASS  $name"
}
function Fail($name, $detail) {
    Write-Host "FAIL  $name - $detail" -ForegroundColor Red
    $script:fails++
}

function Assert-Eq($name, $expected, $actual) {
    if ([object]::Equals($expected, $actual)) {
        Pass $name
    } else {
        $expType = if ($null -eq $expected) { "null" } else { $expected.GetType().Name }
        $actType = if ($null -eq $actual) { "null" } else { $actual.GetType().Name }
        Fail $name "expected '$expected' ($expType), got '$actual' ($actType)"
    }
}

function Assert-Succeeds($name, [scriptblock]$block) {
    try {
        & $block | Out-Null
        Pass $name
    } catch {
        Fail $name "unexpected error: $_"
    }
}

function Assert-ErrContains($name, $expectedSubstr, [scriptblock]$block) {
    $threw = $false
    $errMsg = ""
    try {
        & $block | Out-Null
    } catch {
        $threw = $true
        $errMsg = $_.Exception.Message
    }
    if (-not $threw) {
        Fail $name "expected failure containing '$expectedSubstr', but succeeded"
    } elseif (-not $errMsg.StartsWith("INSTALL_ERR: ")) {
        Fail $name "expected Write-Err (INSTALL_ERR: ...), got unexpected exception: '$errMsg'"
    } elseif ($errMsg -notlike "*$expectedSubstr*") {
        Fail $name "expected error containing '$expectedSubstr', got '$errMsg'"
    } else {
        Pass $name
    }
}

# Verify the current PowerShell executable for child-process smoke tests.
$psExe = if ($PSVersionTable.PSEdition -eq "Core") { "pwsh" } else { "powershell.exe" }
$escapedInstallPs1 = $installPs1 -replace "'", "''"

# Run a child PowerShell and return its exit code and combined output. Windows
# PowerShell 5.1 turns redirected stderr of a native command into a terminating
# error under "Stop", so relax that here.
function Invoke-PsChild([string[]]$ChildArgs) {
    $ErrorActionPreference = "Continue"
    $out = (& $psExe -NoProfile -ExecutionPolicy Bypass @ChildArgs 2>&1) | Out-String
    return @{ ExitCode = $LASTEXITCODE; Output = $out }
}

# -- 0. Library guard, no-BOM, and pure-ASCII check ------------------

$rawBytes = [System.IO.File]::ReadAllBytes($installPs1)
if ($rawBytes.Length -ge 3 -and $rawBytes[0] -eq 0xEF -and $rawBytes[1] -eq 0xBB -and $rawBytes[2] -eq 0xBF) {
    Fail "install.ps1 has no UTF-8 BOM" "found leading EF BB BF BOM (breaks irm | iex in PS 5.1)"
} else {
    Pass "install.ps1 has no UTF-8 BOM"
}

$nonAscii = @($rawBytes | Where-Object { $_ -ge 0x80 })
if ($nonAscii.Count -eq 0) {
    Pass "install.ps1 is pure 7-bit ASCII (safe under PS 5.1 CP1252)"
} else {
    Fail "install.ps1 is pure 7-bit ASCII (safe under PS 5.1 CP1252)" "found $($nonAscii.Count) non-ASCII byte(s)"
}

$prevLibEnv = $env:FREENET_INSTALL_PS1_LIB
try {
    $env:FREENET_INSTALL_PS1_LIB = "1"
    $srcOut = (& $psExe -NoProfile -ExecutionPolicy Bypass -Command ". '$escapedInstallPs1'; Write-Output SOURCED_OK") | Out-String
    if ($LASTEXITCODE -eq 0 -and $srcOut.Trim() -eq "SOURCED_OK") {
        Pass "dot-sourcing install.ps1 with FREENET_INSTALL_PS1_LIB=1 does not run main"
    } else {
        Fail "dot-sourcing install.ps1 with FREENET_INSTALL_PS1_LIB=1 does not run main" "exit=$LASTEXITCODE out='$($srcOut.Trim())'"
    }

    $errChild = Invoke-PsChild @("-Command", ". '$escapedInstallPs1'; Resolve-ValidatedVersion 'bad/../ver'")
    $errChildOut = $errChild.Output
    Assert-Eq "real Write-Err fails a child process with exit code 1" 1 $errChild.ExitCode
    if ($errChildOut -like "*Invalid version*") {
        Pass "real Write-Err emits expected error message in child process"
    } else {
        Fail "real Write-Err emits expected error message in child process" "got '$($errChildOut.Trim())'"
    }
} finally {
    if ($null -eq $prevLibEnv) {
        Remove-Item Env:FREENET_INSTALL_PS1_LIB -ErrorAction SilentlyContinue
    } else {
        $env:FREENET_INSTALL_PS1_LIB = $prevLibEnv
    }
}

# -- 0b. A failed install must not end the caller's session ----------
#
# `irm ... | iex` runs the installer inside the user's own session, where `exit`
# closes the window before the error can be read. An invalid FREENET_VERSION
# makes the real entry point fail before it touches the network or the disk.

$prevLibEnv = $env:FREENET_INSTALL_PS1_LIB
$prevVersionEnv = $env:FREENET_VERSION
$iexScript = Join-Path ([System.IO.Path]::GetTempPath()) "freenet-iex-$([Guid]::NewGuid().ToString('N')).ps1"
try {
    Remove-Item Env:FREENET_INSTALL_PS1_LIB -ErrorAction SilentlyContinue
    $env:FREENET_VERSION = "bad"
    $iex = "[System.IO.File]::ReadAllText('$escapedInstallPs1') | Invoke-Expression"
    $iexCaught = "`$ErrorActionPreference = 'Continue'; try { $iex } catch { Write-Host ""CAUGHT <`$_>"" }; Write-Host ""SESSION_ALIVE EAP=`$ErrorActionPreference"""

    # Through a file, so that quotes in the command need no escaping.
    [System.IO.File]::WriteAllText($iexScript, $iexCaught)
    $r = Invoke-PsChild @("-Command", "Invoke-Expression ([System.IO.File]::ReadAllText('$($iexScript -replace "'", "''")'))")
    Assert-Eq "failed install under iex: prints the error" $true ($r.Output -like "*error: Invalid version 'bad'*")
    Assert-Eq "failed install under iex: caller can catch it" $true ($r.Output -like "*CAUGHT <Invalid version 'bad'*")
    Assert-Eq "failed install under iex: session goes on with its own ErrorActionPreference" $true ($r.Output -like "*SESSION_ALIVE EAP=Continue*")

    # A script file that runs the documented command must keep running too.
    $r = Invoke-PsChild @("-File", $iexScript)
    Assert-Eq "failed install under iex in a script: the script goes on" $true ($r.Output -like "*SESSION_ALIVE EAP=Continue*")

    # Automation that runs `powershell -Command "irm ... | iex"` must see a failure.
    $r = Invoke-PsChild @("-Command", $iex)
    Assert-Eq "failed install under -Command iex: exit code 1" 1 $r.ExitCode

    $r = Invoke-PsChild @("-File", $installPs1)
    Assert-Eq "failed install as a file: exit code 1" 1 $r.ExitCode
    Assert-Eq "failed install as a file: prints only the error" "error: Invalid version 'bad': expected strict semver X.Y.Z." $r.Output.Trim()
} finally {
    Remove-Item -LiteralPath $iexScript -Force -ErrorAction SilentlyContinue
    $env:FREENET_INSTALL_PS1_LIB = $prevLibEnv
    $env:FREENET_VERSION = $prevVersionEnv
}

# Dot-source install.ps1 into this test process and override Write-Err to mark
# its errors, so negative cases can tell them from unexpected exceptions.
$env:FREENET_INSTALL_PS1_LIB = "1"
. $installPs1
Remove-Item Env:FREENET_INSTALL_PS1_LIB -ErrorAction SilentlyContinue

function Write-Err($msg) {
    throw [System.InvalidOperationException]::new("INSTALL_ERR: $msg")
}

$tempRoot = Join-Path $env:TEMP "freenet-ps1-test-$([Guid]::NewGuid().ToString('N'))"
New-Item -ItemType Directory -Path $tempRoot | Out-Null

try {
    # -- 1. Resolve-ValidatedVersion ----------------------------------

    Assert-Eq "version: plain semver" "0.2.170" (Resolve-ValidatedVersion "0.2.170")
    Assert-Eq "version: strips single leading v" "0.2.170" (Resolve-ValidatedVersion "v0.2.170")
    Assert-Eq "version: accepts prerelease" "0.2.170-rc.1" (Resolve-ValidatedVersion "v0.2.170-rc.1")
    Assert-Eq "version: accepts build metadata" "0.2.170+build1" (Resolve-ValidatedVersion "0.2.170+build1")
    Assert-Eq "version: trims surrounding whitespace" "0.2.170" (Resolve-ValidatedVersion "  v0.2.170  ")

    Assert-ErrContains "version: rejects empty string" "Invalid version" { Resolve-ValidatedVersion "   " }
    Assert-ErrContains "version: rejects double-v prefix" "Invalid version" { Resolve-ValidatedVersion "vv0.2.170" }
    Assert-ErrContains "version: rejects uppercase V prefix" "Invalid version" { Resolve-ValidatedVersion "V0.2.170" }
    Assert-ErrContains "version: rejects URL path traversal" "Invalid version" {
        Resolve-ValidatedVersion "0.2.100/../../../attacker/repo/releases/download/v1.0.0"
    }
    Assert-ErrContains "version: rejects shell metachars" "Invalid version" { Resolve-ValidatedVersion "0.2.170; whoami" }
    Assert-ErrContains "version: rejects non-semver string" "Invalid version" { Resolve-ValidatedVersion "latest" }

    # -- 2. Parse-ChecksumsManifest -----------------------------------

    $hashA = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
    $hashBUpper = "FEDCBA9876543210FEDCBA9876543210FEDCBA9876543210FEDCBA9876543210"
    $hashBLower = $hashBUpper.ToLower()
    $hashC = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

    $sumsGood = Join-Path $tempRoot "sums-good.txt"
    [System.IO.File]::WriteAllText(
        $sumsGood,
        "$hashA  freenet-x86_64-pc-windows-msvc.zip`r`n`r`n$hashBUpper  *fdev-x86_64-pc-windows-msvc.zip`r`n"
    )
    $parsed = Parse-ChecksumsManifest -ManifestPath $sumsGood
    Assert-Eq "manifest: parses standard entry" $hashA $parsed["freenet-x86_64-pc-windows-msvc.zip"]
    Assert-Eq "manifest: strips '*' prefix and lowercases hex" $hashBLower $parsed["fdev-x86_64-pc-windows-msvc.zip"]
    Assert-Eq "manifest: parsed entry count is exact" 2 $parsed.Count

    Assert-ErrContains "manifest: missing file fails closed" "missing or empty" {
        Parse-ChecksumsManifest -ManifestPath (Join-Path $tempRoot "no-such-manifest.txt")
    }

    $sumsEmpty = Join-Path $tempRoot "sums-empty.txt"
    [System.IO.File]::WriteAllBytes($sumsEmpty, [byte[]]@())
    Assert-ErrContains "manifest: 0-byte file fails closed" "missing or empty" {
        Parse-ChecksumsManifest -ManifestPath $sumsEmpty
    }

    $sumsBlank = Join-Path $tempRoot "sums-blank.txt"
    [System.IO.File]::WriteAllText($sumsBlank, "   `r`n`t`r`n")
    Assert-ErrContains "manifest: whitespace-only file fails closed" "contains no checksum entries" {
        Parse-ChecksumsManifest -ManifestPath $sumsBlank
    }

    $sumsDup = Join-Path $tempRoot "sums-dup.txt"
    [System.IO.File]::WriteAllText(
        $sumsDup,
        "$hashA  freenet-x86_64-pc-windows-msvc.zip`n$hashC  *freenet-x86_64-pc-windows-msvc.zip`n"
    )
    Assert-ErrContains "manifest: duplicate entries fail closed" "Duplicate checksum entry" {
        Parse-ChecksumsManifest -ManifestPath $sumsDup
    }

    $sumsShort = Join-Path $tempRoot "sums-short.txt"
    [System.IO.File]::WriteAllText($sumsShort, "deadbeef  freenet-x86_64-pc-windows-msvc.zip`n")
    Assert-ErrContains "manifest: short hash fails closed" "Malformed entry" {
        Parse-ChecksumsManifest -ManifestPath $sumsShort
    }

    $sumsBadHex = Join-Path $tempRoot "sums-badhex.txt"
    [System.IO.File]::WriteAllText($sumsBadHex, ("z" * 64) + "  freenet-x86_64-pc-windows-msvc.zip`n")
    Assert-ErrContains "manifest: non-hex hash fails closed" "Malformed entry" {
        Parse-ChecksumsManifest -ManifestPath $sumsBadHex
    }

    $sumsExtraCol = Join-Path $tempRoot "sums-extracol.txt"
    [System.IO.File]::WriteAllText($sumsExtraCol, "$hashA  freenet-x86_64-pc-windows-msvc.zip extra`n")
    Assert-ErrContains "manifest: extra column fails closed" "Malformed entry" {
        Parse-ChecksumsManifest -ManifestPath $sumsExtraCol
    }

    # -- 3. Verify-ManifestSignature ----------------------------------

    function Find-TestOpenSsl3 {
        $candidates = @()
        $onPath = Get-Command openssl -CommandType Application -ErrorAction SilentlyContinue | Select-Object -First 1
        if ($onPath) { $candidates += $onPath.Source }
        $candidates += @(
            "C:\Program Files\OpenSSL-Win64\bin\openssl.exe",
            "C:\Program Files\OpenSSL\bin\openssl.exe",
            "C:\Program Files\Git\mingw64\bin\openssl.exe",
            "C:\Program Files\Git\usr\bin\openssl.exe"
        )
        foreach ($cand in $candidates) {
            if ($cand -and (Test-Path $cand)) {
                $r = Invoke-NativeCommand -FilePath $cand -Arguments @("version")
                if ($r.ExitCode -eq 0 -and $r.Output -match '^OpenSSL\s+(\d+)\.' -and [int]$Matches[1] -ge 3) {
                    return $cand
                }
            }
        }
        return $null
    }

    $opensslBin = Find-TestOpenSsl3
    if (-not $opensslBin) {
        Fail "Verify-ManifestSignature setup" "OpenSSL >= 3.0 not found; ed25519 signature tests cannot run"
    } else {
        $opensslDir = Split-Path -Parent $opensslBin
        $savedPath = $env:Path
        try {
            $env:Path = "$opensslDir;$savedPath"

            $key1Pem = Join-Path $tempRoot "key1.pem"
            $key2Pem = Join-Path $tempRoot "key2.pem"
            $key1Der = Join-Path $tempRoot "key1.pub.der"
            $key2Der = Join-Path $tempRoot "key2.pub.der"
            $r1 = Invoke-NativeCommand -FilePath $opensslBin -Arguments @("genpkey", "-algorithm", "ed25519", "-out", $key1Pem)
            $r2 = Invoke-NativeCommand -FilePath $opensslBin -Arguments @("genpkey", "-algorithm", "ed25519", "-out", $key2Pem)
            $r3 = Invoke-NativeCommand -FilePath $opensslBin -Arguments @("pkey", "-in", $key1Pem, "-pubout", "-outform", "DER", "-out", $key1Der)
            $r4 = Invoke-NativeCommand -FilePath $opensslBin -Arguments @("pkey", "-in", $key2Pem, "-pubout", "-outform", "DER", "-out", $key2Der)
            if ($r1.ExitCode -ne 0 -or $r2.ExitCode -ne 0 -or $r3.ExitCode -ne 0 -or $r4.ExitCode -ne 0) {
                throw "Failed to generate test ed25519 keys with $opensslBin"
            }

            $key1Bytes = [System.IO.File]::ReadAllBytes($key1Der)
            $key2Bytes = [System.IO.File]::ReadAllBytes($key2Der)
            $key1Hex = ([System.BitConverter]::ToString($key1Bytes, $key1Bytes.Length - 32, 32) -replace '-', '').ToLower()
            $key2Hex = ([System.BitConverter]::ToString($key2Bytes, $key2Bytes.Length - 32, 32) -replace '-', '').ToLower()

            $manifestPath = Join-Path $tempRoot "SHA256SUMS.txt"
            $manifestTampered = Join-Path $tempRoot "SHA256SUMS-tampered.txt"
            $sigGood = Join-Path $tempRoot "SHA256SUMS.txt.sig"
            $sigShort = Join-Path $tempRoot "SHA256SUMS-short.sig"
            $sigLong = Join-Path $tempRoot "SHA256SUMS-long.sig"
            $sigWork = Join-Path $tempRoot "sig-work"
            New-Item -ItemType Directory -Path $sigWork | Out-Null

            [System.IO.File]::WriteAllText($manifestPath, "$hashA  freenet-x86_64-pc-windows-msvc.zip`n")
            [System.IO.File]::WriteAllText($manifestTampered, "$hashA  freenet-x86_64-pc-windows-msvc.zip!`n")
            $rs = Invoke-NativeCommand -FilePath $opensslBin -Arguments @(
                "pkeyutl", "-sign", "-inkey", $key1Pem, "-rawin",
                "-in", $manifestPath, "-out", $sigGood
            )
            if ($rs.ExitCode -ne 0) { throw "Failed to sign test manifest" }

            $goodSigBytes = [System.IO.File]::ReadAllBytes($sigGood)
            Assert-Eq "test fixture: generated 64-byte ed25519 signature" 64 $goodSigBytes.Length
            [System.IO.File]::WriteAllBytes($sigShort, ([byte[]]($goodSigBytes[0..62])))
            [System.IO.File]::WriteAllBytes($sigLong, ([byte[]]($goodSigBytes + [byte]0x78)))

            $verified = Verify-ManifestSignature -ManifestPath $manifestPath -SigPath $sigGood -PubkeyHex $key1Hex -WorkDir $sigWork
            Assert-Eq "signature: valid ed25519 signature returns true" $true $verified
            Assert-Eq "signature: temporary pubkey DER cleaned up" $false (Test-Path (Join-Path $sigWork "release-pubkey.der"))

            Assert-ErrContains "signature: tampered manifest fails closed" "signature verification failed" {
                Verify-ManifestSignature -ManifestPath $manifestTampered -SigPath $sigGood -PubkeyHex $key1Hex -WorkDir $sigWork
            }
            Assert-ErrContains "signature: wrong key fails closed" "signature verification failed" {
                Verify-ManifestSignature -ManifestPath $manifestPath -SigPath $sigGood -PubkeyHex $key2Hex -WorkDir $sigWork
            }
            Assert-ErrContains "signature: 63-byte signature fails closed" "invalid length" {
                Verify-ManifestSignature -ManifestPath $manifestPath -SigPath $sigShort -PubkeyHex $key1Hex -WorkDir $sigWork
            }
            Assert-ErrContains "signature: 65-byte signature fails closed" "invalid length" {
                Verify-ManifestSignature -ManifestPath $manifestPath -SigPath $sigLong -PubkeyHex $key1Hex -WorkDir $sigWork
            }
            Assert-ErrContains "signature: missing signature file fails closed" "SHA256SUMS.txt.sig is missing" {
                Verify-ManifestSignature -ManifestPath $manifestPath -SigPath (Join-Path $tempRoot "missing.sig") -PubkeyHex $key1Hex -WorkDir $sigWork
            }
            Assert-ErrContains "signature: missing manifest fails closed" "SHA256SUMS.txt is missing or empty" {
                Verify-ManifestSignature -ManifestPath (Join-Path $tempRoot "missing.txt") -SigPath $sigGood -PubkeyHex $key1Hex -WorkDir $sigWork
            }
            Assert-ErrContains "signature: empty manifest fails closed" "SHA256SUMS.txt is missing or empty" {
                Verify-ManifestSignature -ManifestPath $sumsEmpty -SigPath $sigGood -PubkeyHex $key1Hex -WorkDir $sigWork
            }
            Assert-ErrContains "signature: malformed pubkey fails closed" "public key is malformed" {
                Verify-ManifestSignature -ManifestPath $manifestPath -SigPath $sigGood -PubkeyHex "not-valid-hex" -WorkDir $sigWork
            }

            # Simulate stock Windows with no OpenSSL >= 3.0 on PATH.
            $emptyBinDir = Join-Path $tempRoot "empty-bin"
            New-Item -ItemType Directory -Path $emptyBinDir | Out-Null
            $env:Path = $emptyBinDir
            $noOssl = Verify-ManifestSignature -ManifestPath $manifestPath -SigPath $sigGood -PubkeyHex $key1Hex -WorkDir $sigWork
            Assert-Eq "signature: without OpenSSL 3 on PATH returns false for 64-byte sig" $false $noOssl
            Assert-ErrContains "signature: without OpenSSL 3 still rejects wrong-length sig" "invalid length" {
                Verify-ManifestSignature -ManifestPath $manifestPath -SigPath $sigShort -PubkeyHex $key1Hex -WorkDir $sigWork
            }
            Assert-ErrContains "signature: without OpenSSL 3 still rejects missing sig" "SHA256SUMS.txt.sig is missing" {
                Verify-ManifestSignature -ManifestPath $manifestPath -SigPath (Join-Path $tempRoot "missing.sig") -PubkeyHex $key1Hex -WorkDir $sigWork
            }
        } finally {
            $env:Path = $savedPath
        }
    }

    # -- 4. Verify-AuthenticodeBinary ---------------------------------

    $dummyExe = Join-Path $tempRoot "freenet.exe"
    [System.IO.File]::WriteAllText($dummyExe, "not a real PE binary")

    $script:mockSig = $null
    function Get-AuthenticodeSignature {
        param([string]$FilePath)
        return $script:mockSig
    }

    $script:mockSig = [pscustomobject]@{
        Status                = "Valid"
        TimeStamperCertificate = [pscustomobject]@{ Subject = "CN=Microsoft Time-Stamp Service" }
        SignerCertificate     = [pscustomobject]@{ Subject = "CN=Freenet Project Inc, O=Freenet Project Inc, L=Austin, S=Texas, C=US" }
    }
    Assert-Succeeds "authenticode: valid timestamped Freenet signature passes" {
        Verify-AuthenticodeBinary -FilePath $dummyExe -Version "0.2.170" -ExplicitVersionOverride $false -ManifestSigVerified $false
    }

    $script:mockSig = [pscustomobject]@{
        Status                = "Valid"
        TimeStamperCertificate = [pscustomobject]@{ Subject = "CN=Microsoft Time-Stamp Service" }
        SignerCertificate     = [pscustomobject]@{ Subject = "CN=Freenet Project Inc" }
    }
    Assert-Succeeds "authenticode: valid signature with exact CN RDN passes" {
        Verify-AuthenticodeBinary -FilePath $dummyExe -Version "0.2.170" -ExplicitVersionOverride $false -ManifestSigVerified $false
    }

    $script:mockSig = [pscustomobject]@{
        Status                = "Valid"
        TimeStamperCertificate = $null
        SignerCertificate     = [pscustomobject]@{ Subject = "CN=Freenet Project Inc, C=US" }
    }
    Assert-ErrContains "authenticode: missing timestamp fails closed" "missing a timestamp" {
        Verify-AuthenticodeBinary -FilePath $dummyExe -Version "0.2.170" -ExplicitVersionOverride $false -ManifestSigVerified $true
    }

    $script:mockSig = [pscustomobject]@{
        Status                = "Valid"
        TimeStamperCertificate = [pscustomobject]@{ Subject = "CN=Microsoft Time-Stamp Service" }
        SignerCertificate     = [pscustomobject]@{ Subject = "CN=Evil Corp, C=US" }
    }
    Assert-ErrContains "authenticode: untrusted signer fails closed" "Unexpected Authenticode signer" {
        Verify-AuthenticodeBinary -FilePath $dummyExe -Version "0.2.170" -ExplicitVersionOverride $false -ManifestSigVerified $true
    }

    $script:mockSig = [pscustomobject]@{
        Status                = "Valid"
        TimeStamperCertificate = [pscustomobject]@{ Subject = "CN=Microsoft Time-Stamp Service" }
        SignerCertificate     = [pscustomobject]@{ Subject = "CN=Freenet Project Inc Evil, C=US" }
    }
    Assert-ErrContains "authenticode: prefix-spoofed CN fails closed" "Unexpected Authenticode signer" {
        Verify-AuthenticodeBinary -FilePath $dummyExe -Version "0.2.170" -ExplicitVersionOverride $false -ManifestSigVerified $true
    }

    $script:mockSig = [pscustomobject]@{
        Status                = "NotSigned"
        TimeStamperCertificate = $null
        SignerCertificate     = $null
    }
    Assert-ErrContains "authenticode: unsigned latest release fails closed" "Authenticode signature missing" {
        Verify-AuthenticodeBinary -FilePath $dummyExe -Version "0.2.170" -ExplicitVersionOverride $false -ManifestSigVerified $true
    }
    Assert-ErrContains "authenticode: unsigned release at 0.2.131 floor fails closed" "Authenticode signature missing" {
        Verify-AuthenticodeBinary -FilePath $dummyExe -Version "0.2.131" -ExplicitVersionOverride $true -ManifestSigVerified $true
    }
    Assert-ErrContains "authenticode: unsigned pre-0.2.131 without ed25519 fails closed" "unverified legacy release" {
        Verify-AuthenticodeBinary -FilePath $dummyExe -Version "0.2.130" -ExplicitVersionOverride $true -ManifestSigVerified $false
    }
    Assert-Succeeds "authenticode: unsigned pre-0.2.131 with verified ed25519 allowed with warning" {
        Verify-AuthenticodeBinary -FilePath $dummyExe -Version "0.2.130" -ExplicitVersionOverride $true -ManifestSigVerified $true
    }
    Assert-ErrContains "authenticode: unsigned pre-0.2.131 without explicit override fails closed" "Authenticode signature missing" {
        Verify-AuthenticodeBinary -FilePath $dummyExe -Version "0.2.130" -ExplicitVersionOverride $false -ManifestSigVerified $true
    }

    $script:mockSig = [pscustomobject]@{
        Status                = "HashMismatch"
        TimeStamperCertificate = $null
        SignerCertificate     = $null
    }
    Assert-ErrContains "authenticode: HashMismatch always fails closed even on legacy override" "Status: HashMismatch" {
        Verify-AuthenticodeBinary -FilePath $dummyExe -Version "0.2.130" -ExplicitVersionOverride $true -ManifestSigVerified $true
    }

    # Unmock and verify against the real Get-AuthenticodeSignature cmdlet:
    # - an unsigned .ps1 file returns Status = NotSigned (missing signature)
    # - a non-PE text file named .exe returns Status = UnknownError (also fails closed)
    Remove-Item Function:\Get-AuthenticodeSignature
    $dummyUnsignedPs1 = Join-Path $tempRoot "unsigned.ps1"
    [System.IO.File]::WriteAllText($dummyUnsignedPs1, "Write-Output 'unsigned'`r`n")
    Assert-ErrContains "authenticode: real Get-AuthenticodeSignature rejects unsigned script (NotSigned)" "Authenticode signature missing" {
        Verify-AuthenticodeBinary -FilePath $dummyUnsignedPs1 -Version "0.2.170" -ExplicitVersionOverride $false -ManifestSigVerified $true
    }
    Assert-ErrContains "authenticode: real Get-AuthenticodeSignature rejects non-PE exe (UnknownError)" "Status: UnknownError" {
        Verify-AuthenticodeBinary -FilePath $dummyExe -Version "0.2.170" -ExplicitVersionOverride $false -ManifestSigVerified $true
    }

    # -- 5. Verify-ExtractedVersion & Invoke-NativeCommand ------------

    $cmdMatch = Join-Path $tempRoot "fake-match.cmd"
    [System.IO.File]::WriteAllText($cmdMatch, "@echo off`r`necho Freenet version: 0.2.170 (abc1234)`r`nexit /b 0`r`n")
    Assert-Succeeds "version bind: matching extracted binary passes" {
        Verify-ExtractedVersion -BinaryPath $cmdMatch -ExpectedVersion "0.2.170"
    }
    Assert-Succeeds "version bind: build metadata suffix ignored" {
        Verify-ExtractedVersion -BinaryPath $cmdMatch -ExpectedVersion "0.2.170+build1"
    }

    $cmdStderr = Join-Path $tempRoot "fake-stderr.cmd"
    [System.IO.File]::WriteAllText(
        $cmdStderr,
        "@echo off`r`necho WARNING: benign stderr line 1>&2`r`necho Freenet version: 0.2.170 (abc1234)`r`nexit /b 0`r`n"
    )
    Assert-Succeeds "version bind: benign stderr does not throw NativeCommandError under Stop" {
        Verify-ExtractedVersion -BinaryPath $cmdStderr -ExpectedVersion "0.2.170"
    }

    $cmdReplay = Join-Path $tempRoot "fake-replay.cmd"
    [System.IO.File]::WriteAllText($cmdReplay, "@echo off`r`necho Freenet version: 0.2.131 (oldhash)`r`nexit /b 0`r`n")
    Assert-ErrContains "version bind: replayed older binary fails closed" "expected '0.2.170'" {
        Verify-ExtractedVersion -BinaryPath $cmdReplay -ExpectedVersion "0.2.170"
    }

    $cmdNonZero = Join-Path $tempRoot "fake-nonzero.cmd"
    [System.IO.File]::WriteAllText($cmdNonZero, "@echo off`r`necho Freenet version: 0.2.170 (abc1234)`r`nexit /b 1`r`n")
    Assert-ErrContains "version bind: non-zero exit fails closed even with matching text" "exited with code 1" {
        Verify-ExtractedVersion -BinaryPath $cmdNonZero -ExpectedVersion "0.2.170"
    }

    $cmdGarbage = Join-Path $tempRoot "fake-garbage.cmd"
    [System.IO.File]::WriteAllText($cmdGarbage, "@echo off`r`necho not a version`r`nexit /b 0`r`n")
    Assert-ErrContains "version bind: unparseable --version output fails closed" "expected '0.2.170'" {
        Verify-ExtractedVersion -BinaryPath $cmdGarbage -ExpectedVersion "0.2.170"
    }

    # -- 6. Resolve-VersionFromReleaseUrl & Get-LatestFreenetVersion ---

    Assert-Eq "release redirect: parses standard tag with leading v" "0.2.174" (
        Resolve-VersionFromReleaseUrl -Url "https://github.com/freenet/freenet-core/releases/tag/v0.2.174"
    )
    Assert-Eq "release redirect: parses prerelease with query/fragment/slash" "0.2.174-rc.1" (
        Resolve-VersionFromReleaseUrl -Url "https://github.com/freenet/freenet-core/releases/tag/0.2.174-rc.1/?a=1#top"
    )
    Assert-Eq "release redirect: parses build metadata with surrounding whitespace" "0.2.174+build1" (
        Resolve-VersionFromReleaseUrl -Url "  https://github.com/freenet/freenet-core/releases/tag/v0.2.174+build1`r`n"
    )
    Assert-Eq "release redirect: rejects /releases/latest" $null (
        Resolve-VersionFromReleaseUrl -Url "https://github.com/freenet/freenet-core/releases/latest"
    )
    Assert-Eq "release redirect: rejects unrelated repo" $null (
        Resolve-VersionFromReleaseUrl -Url "https://github.com/evil/freenet-core/releases/tag/v1.0.0"
    )
    Assert-Eq "release redirect: rejects non-HTTPS URL" $null (
        Resolve-VersionFromReleaseUrl -Url "http://github.com/freenet/freenet-core/releases/tag/v0.2.174"
    )
    Assert-Eq "release redirect: rejects double-v prefix" $null (
        Resolve-VersionFromReleaseUrl -Url "https://github.com/freenet/freenet-core/releases/tag/vv0.2.174"
    )
    Assert-Eq "release redirect: rejects non-semver tag" $null (
        Resolve-VersionFromReleaseUrl -Url "https://github.com/freenet/freenet-core/releases/tag/not-a-version"
    )
    Assert-Eq "release redirect: rejects traversal/nested tag" $null (
        Resolve-VersionFromReleaseUrl -Url "https://github.com/freenet/freenet-core/releases/tag/v0.2.174/extra"
    )
    Assert-Eq "release redirect: rejects empty string" $null (
        Resolve-VersionFromReleaseUrl -Url ""
    )
    Assert-Eq "release redirect: rejects null" $null (
        Resolve-VersionFromReleaseUrl -Url $null
    )

    # Loopback HTTP stub exercising Get-LatestFreenetVersion end-to-end on both
    # Windows PowerShell 5.1 (.NET Framework) and PowerShell 7 (.NET Core).
    function Invoke-OneShotHttpServer {
        param([string]$RawResponse)
        $listener = [System.Net.Sockets.TcpListener]::new([System.Net.IPAddress]::Loopback, 0)
        $listener.Start()
        $port = $listener.LocalEndpoint.Port
        $ps = [powershell]::Create()
        $ps.AddScript({
            param($L, $Resp)
            try {
                $client = $L.AcceptTcpClient()
                try {
                    $client.ReceiveTimeout = 2000
                    $stream = $client.GetStream()
                    $buf = New-Object byte[] 2048
                    $reqText = ""
                    while ($reqText -notmatch "`r`n`r`n") {
                        $n = $stream.Read($buf, 0, $buf.Length)
                        if ($n -le 0) { break }
                        $reqText += [System.Text.Encoding]::ASCII.GetString($buf, 0, $n)
                    }
                    $bytes = [System.Text.Encoding]::ASCII.GetBytes($Resp)
                    $stream.Write($bytes, 0, $bytes.Length)
                    $stream.Flush()
                } finally {
                    $client.Close()
                }
            } catch [System.Net.Sockets.SocketException] {
                # Expected if the test stops the listener before a client connects.
            } catch [System.ObjectDisposedException] {
                # Expected if the listener is disposed during teardown.
            } finally {
                $L.Stop()
            }
        }).AddArgument($listener).AddArgument($RawResponse) | Out-Null
        $handle = $ps.BeginInvoke()
        return @{ Port = $port; PS = $ps; Handle = $handle; Listener = $listener }
    }

    function Stop-OneShotHttpServer {
        param($Srv)
        try { $Srv.Listener.Stop() } catch {}
        try { $Srv.PS.EndInvoke($Srv.Handle) | Out-Null } catch {}
        $Srv.PS.Dispose()
    }

    $script:apiCalls = 0
    $script:mockApiTag = "v0.2.173"
    $script:mockApiThrow = $false
    function Invoke-RestMethod {
        param($Uri, $Headers)
        $script:apiCalls++
        if ($script:mockApiThrow) {
            throw "HTTP 403 rate limit exceeded"
        }
        return [pscustomobject]@{ tag_name = $script:mockApiTag }
    }

    try {
        # (a) Valid 302 redirect returns version directly without calling Invoke-RestMethod.
        $srv = Invoke-OneShotHttpServer "HTTP/1.1 302 Found`r`nLocation: https://github.com/freenet/freenet-core/releases/tag/v0.2.174`r`nContent-Length: 0`r`nConnection: close`r`n`r`n"
        try {
            $script:apiCalls = 0
            $got = Get-LatestFreenetVersion -LatestUrl "http://127.0.0.1:$($srv.Port)/releases/latest" -ApiUrl "http://127.0.0.1:1/unused"
            Assert-Eq "Get-LatestFreenetVersion: 302 redirect resolves version" "0.2.174" $got
            Assert-Eq "Get-LatestFreenetVersion: 302 redirect skips REST API" 0 $script:apiCalls
        } finally {
            Stop-OneShotHttpServer $srv
        }

        # (b) Redirect to unrelated/invalid URL falls back to REST API.
        $srv = Invoke-OneShotHttpServer "HTTP/1.1 302 Found`r`nLocation: https://github.com/freenet/freenet-core/releases/latest`r`nContent-Length: 0`r`nConnection: close`r`n`r`n"
        try {
            $script:apiCalls = 0
            $script:mockApiTag = "v0.2.173"
            $script:mockApiThrow = $false
            $got = Get-LatestFreenetVersion -LatestUrl "http://127.0.0.1:$($srv.Port)/releases/latest" -ApiUrl "http://127.0.0.1:1/api"
            Assert-Eq "Get-LatestFreenetVersion: invalid redirect falls back to API" "0.2.173" $got
            Assert-Eq "Get-LatestFreenetVersion: fallback invoked REST API once" 1 $script:apiCalls
        } finally {
            Stop-OneShotHttpServer $srv
        }

        # (c) HTTP 500 on redirect falls back to REST API.
        $srv = Invoke-OneShotHttpServer "HTTP/1.1 500 Internal Server Error`r`nContent-Length: 0`r`nConnection: close`r`n`r`n"
        try {
            $script:apiCalls = 0
            $script:mockApiTag = "0.2.172"
            $got = Get-LatestFreenetVersion -LatestUrl "http://127.0.0.1:$($srv.Port)/releases/latest" -ApiUrl "http://127.0.0.1:1/api"
            Assert-Eq "Get-LatestFreenetVersion: HTTP 500 falls back to API" "0.2.172" $got
            Assert-Eq "Get-LatestFreenetVersion: HTTP 500 invoked REST API once" 1 $script:apiCalls
        } finally {
            Stop-OneShotHttpServer $srv
        }

        # (d) Both redirect and API failing throws the API error after falling back once.
        $srv = Invoke-OneShotHttpServer "HTTP/1.1 500 Internal Server Error`r`nContent-Length: 0`r`nConnection: close`r`n`r`n"
        try {
            $script:apiCalls = 0
            $script:mockApiThrow = $true
            $errMsg = ""
            try {
                $null = Get-LatestFreenetVersion -LatestUrl "http://127.0.0.1:$($srv.Port)/releases/latest" -ApiUrl "http://127.0.0.1:1/api"
            } catch {
                $errMsg = $_.Exception.Message
            }
            Assert-Eq "Get-LatestFreenetVersion: both-fail attempted REST API once" 1 $script:apiCalls
            Assert-Eq "Get-LatestFreenetVersion: throws API error when both fail" $true ($errMsg -like "*rate limit*")
        } finally {
            Stop-OneShotHttpServer $srv
        }
    } finally {
        Remove-Item Function:\Invoke-RestMethod -ErrorAction SilentlyContinue
    }

    # -- 7. Invoke-DownloadFile and $ProgressPreference scoping -------

    # (a) Dot-sourcing install.ps1 must NOT mutate caller's $ProgressPreference.
    $prevLibEnv2 = $env:FREENET_INSTALL_PS1_LIB
    try {
        $env:FREENET_INSTALL_PS1_LIB = "1"
        $prefOut = (& $psExe -NoProfile -ExecutionPolicy Bypass -Command "`$ProgressPreference = 'Continue'; . '$escapedInstallPs1'; Write-Output `$ProgressPreference") | Out-String
        Assert-Eq "dot-sourcing install.ps1 preserves caller ProgressPreference" "Continue" $prefOut.Trim()
    } finally {
        $env:FREENET_INSTALL_PS1_LIB = $prevLibEnv2
    }

    # (b) Invoke-DownloadFile suppresses $ProgressPreference for Invoke-WebRequest
    #     and does not leak SilentlyContinue back to the caller.
    $script:iwrCalls = 0
    $script:iwrObservedProgress = $null
    $script:iwrObservedUri = $null
    $script:iwrObservedOutFile = $null
    $script:iwrObservedBasic = $false
    function Invoke-WebRequest {
        param(
            [string]$Uri,
            [string]$OutFile,
            [switch]$UseBasicParsing
        )
        $script:iwrCalls++
        $script:iwrObservedProgress = $ProgressPreference
        $script:iwrObservedUri = $Uri
        $script:iwrObservedOutFile = $OutFile
        $script:iwrObservedBasic = [bool]$UseBasicParsing
    }
    $savedProgress = $ProgressPreference
    try {
        $ProgressPreference = "Continue"
        $dlOut = Join-Path $tempRoot "dl-test.bin"
        Invoke-DownloadFile -Uri "https://example.invalid/freenet.zip" -OutFile $dlOut
        Assert-Eq "Invoke-DownloadFile invokes Invoke-WebRequest once" 1 $script:iwrCalls
        Assert-Eq "Invoke-DownloadFile sets ProgressPreference=SilentlyContinue inside Invoke-WebRequest" "SilentlyContinue" ([string]$script:iwrObservedProgress)
        Assert-Eq "Invoke-DownloadFile passes -UseBasicParsing" $true $script:iwrObservedBasic
        Assert-Eq "Invoke-DownloadFile forwards Uri" "https://example.invalid/freenet.zip" $script:iwrObservedUri
        Assert-Eq "Invoke-DownloadFile forwards OutFile" $dlOut $script:iwrObservedOutFile
        Assert-Eq "Invoke-DownloadFile does not leak ProgressPreference to caller" "Continue" ([string]$ProgressPreference)
    } finally {
        $ProgressPreference = $savedProgress
        Remove-Item Function:\Invoke-WebRequest -ErrorAction SilentlyContinue
    }

    # Invoke-FreenetInstall must stop on errors whatever the caller's preference.
    $script:installEap = $null
    & {
        function Enable-Tls12IfLegacy { $script:installEap = $ErrorActionPreference; throw "end of test" }
        $ErrorActionPreference = "Continue"
        try { Invoke-FreenetInstall } catch { }
    }
    Assert-Eq "Invoke-FreenetInstall runs its helpers with ErrorActionPreference=Stop" "Stop" ([string]$script:installEap)

    # Functions from script modules do not inherit that preference, so without
    # -ErrorAction Stop the install would carry on after they fail.
    $installAst = [System.Management.Automation.Language.Parser]::ParseFile($installPs1, [ref]$null, [ref]$null)
    $moduleCalls = @($installAst.FindAll({
        param($node)
        $node -is [System.Management.Automation.Language.CommandAst] -and
            @("Get-FileHash", "Expand-Archive") -contains $node.GetCommandName()
    }, $true) | ForEach-Object { $_.Extent.Text })
    Assert-Eq "install.ps1 calls to script-module functions are found" $true ($moduleCalls.Count -gt 0)
    Assert-Eq "install.ps1 calls script-module functions with -ErrorAction Stop" "" (@($moduleCalls | Where-Object { $_ -notmatch '-ErrorAction Stop\b' }) -join "; ")

    # (c) Get-LatestFreenetVersion API fallback runs Invoke-RestMethod with
    #     $ProgressPreference=SilentlyContinue without leaking to the caller.
    $script:irmObservedProgress = $null
    function Invoke-RestMethod {
        param($Uri, $Headers)
        $script:irmObservedProgress = $ProgressPreference
        return [pscustomobject]@{ tag_name = "v0.2.178" }
    }
    $savedProgress2 = $ProgressPreference
    $srv = Invoke-OneShotHttpServer "HTTP/1.1 500 Internal Server Error`r`nContent-Length: 0`r`nConnection: close`r`n`r`n"
    try {
        $ProgressPreference = "Continue"
        $got = Get-LatestFreenetVersion -LatestUrl "http://127.0.0.1:$($srv.Port)/releases/latest" -ApiUrl "http://127.0.0.1:1/api"
        Assert-Eq "Get-LatestFreenetVersion fallback returns version" "0.2.178" $got
        Assert-Eq "Get-LatestFreenetVersion sets ProgressPreference=SilentlyContinue for Invoke-RestMethod" "SilentlyContinue" ([string]$script:irmObservedProgress)
        Assert-Eq "Get-LatestFreenetVersion does not leak ProgressPreference to caller" "Continue" ([string]$ProgressPreference)
    } finally {
        $ProgressPreference = $savedProgress2
        Stop-OneShotHttpServer $srv
        Remove-Item Function:\Invoke-RestMethod -ErrorAction SilentlyContinue
    }

    # (d) Invoke-FreenetInstall body suppresses $ProgressPreference locally
    #     and delegates all downloads through Invoke-DownloadFile rather than raw Invoke-WebRequest.
    $installFnDef = (Get-Command Invoke-FreenetInstall).Definition
    Assert-Eq "Invoke-FreenetInstall sets local ProgressPreference=SilentlyContinue" $true ($installFnDef -match '\$ProgressPreference\s*=\s*["'']SilentlyContinue["'']')
    Assert-Eq "Invoke-FreenetInstall does not call raw Invoke-WebRequest directly" $false ($installFnDef -match '\bInvoke-WebRequest\b')

    # Here because section 8 replaces Test-IsElevated.
    # The integrity level in the process token is another way to tell. GitHub's
    # runners are elevated, so there this checks the $true side.
    $highIntegrity = [bool](@(& "$env:SystemRoot\System32\whoami.exe" /groups) -match 'S-1-16-(12288|16384)')
    Assert-Eq "Test-IsElevated agrees with the integrity level" $highIntegrity (Test-IsElevated)

    # -- 8. Upgrades stop and restart a running node ------------------

    # The whole installer runs here with real files and processes. Only the
    # network, the signatures, the user's PATH and the waits are replaced, and
    # freenet.exe is a program that logs "<its version> <arguments>".
    function New-FakeFreenet($Path, $Version) {
        $src = "$Path.cs"
        [System.IO.File]::WriteAllText($src, @"
using System;
using System.IO;
class FakeFreenet {
    static int Main(string[] args) {
        string call = string.Join(" ", args);
        string telemetry = Environment.GetEnvironmentVariable("FREENET_TELEMETRY_ENABLED");
        if (call == "service start" && !string.IsNullOrEmpty(telemetry)) call += " with telemetry variable";
        File.AppendAllText(Environment.GetEnvironmentVariable("FAKE_FREENET_LOG"), "$Version " + call + "\n");
        if (call == "--version") Console.WriteLine("Freenet version: $Version (abc1234)");
        if (call == "service stop") return int.Parse(Environment.GetEnvironmentVariable("FAKE_FREENET_STOP_EXIT"));
        if (call.StartsWith("service start")) return int.Parse(Environment.GetEnvironmentVariable("FAKE_FREENET_START_EXIT"));
        if (call.StartsWith("set-telemetry-preference")) {
            int code = int.Parse(Environment.GetEnvironmentVariable("FAKE_FREENET_TELEMETRY_EXIT"));
            if (code == 2) Console.Error.WriteLine("error: unrecognized subcommand");
            return code;
        }
        return 0;
    }
}
"@)
        $csc = Join-Path $env:SystemRoot "Microsoft.NET\Framework64\v4.0.30319\csc.exe"
        $r = Invoke-NativeCommand -FilePath $csc -Arguments @("/nologo", "/out:$Path", $src)
        if ($r.ExitCode -ne 0) { throw "csc failed: $($r.Output)" }
    }

    $flowRoot = Join-Path $tempRoot "flow"
    $flowRelease = Join-Path $flowRoot "release"
    New-Item -ItemType Directory -Path $flowRelease | Out-Null
    $fakeOld = Join-Path $flowRoot "old.exe"
    New-FakeFreenet $fakeOld "0.2.100"
    New-FakeFreenet (Join-Path $flowRoot "freenet.exe") "0.2.200"
    Copy-Item (Join-Path $flowRoot "freenet.exe") (Join-Path $flowRoot "fdev.exe")
    $sums = ""
    foreach ($tool in "freenet", "fdev") {
        $zip = Join-Path $flowRelease "$tool-x86_64-pc-windows-msvc.zip"
        Compress-Archive -Path (Join-Path $flowRoot "$tool.exe") -DestinationPath $zip
        $sums += "$((Get-FileHash -Path $zip -Algorithm SHA256).Hash.ToLower())  $(Split-Path -Leaf $zip)`n"
    }
    [System.IO.File]::WriteAllText((Join-Path $flowRelease "SHA256SUMS.txt"), $sums)
    [System.IO.File]::WriteAllText((Join-Path $flowRelease "SHA256SUMS.txt.sig"), "unused")

    $script:failDownload = $null
    $script:rejectBinary = $null
    $script:flowWarnings = @()
    function Invoke-DownloadFile {
        param($Uri, $OutFile)
        $name = Split-Path -Leaf $Uri
        if ($name -eq $script:failDownload) { throw "download failed" }
        Copy-Item -Path (Join-Path $flowRelease $name) -Destination $OutFile
    }
    function Verify-ManifestSignature { return $true }
    function Verify-AuthenticodeBinary {
        param($FilePath)
        if ((Split-Path -Leaf $FilePath) -eq $script:rejectBinary) { Write-Err "bad signature" }
    }
    function Add-InstallDirToPath { }
    function Start-Sleep { }
    function Write-Warn($msg) { $script:flowWarnings += $msg }
    $script:elevated = $false
    function Test-IsElevated { return $script:elevated }

    # Upgrade an install of 0.2.100 to 0.2.200 and report what happened.
    function Invoke-TestUpgrade {
        param(
            [int]$StopExit = 0,
            [int]$StartExit = 0,
            [int]$TelemetryExit = 0,
            [string]$FailDownload,
            [string]$RejectBinary,
            [switch]$LockInstalled,
            [switch]$Damaged,
            [switch]$Fresh,
            [switch]$Elevated
        )
        $dir = Join-Path $flowRoot "bin-$([Guid]::NewGuid().ToString('N'))"
        New-Item -ItemType Directory -Path $dir | Out-Null
        $installed = Join-Path $dir "freenet.exe"
        if ($Damaged) {
            [System.IO.File]::WriteAllText($installed, "not a program")
        } elseif (-not $Fresh) {
            Copy-Item $fakeOld $installed
        }
        $log = "$dir.log"
        [System.IO.File]::WriteAllText($log, "")
        $script:failDownload = $FailDownload
        $script:rejectBinary = $RejectBinary
        $script:flowWarnings = @()
        $script:elevated = [bool]$Elevated
        $output = New-Object System.Text.StringBuilder
        $vars = @{
            FREENET_INSTALL_DIR       = $dir
            FREENET_VERSION           = "0.2.200"
            FREENET_NO_SERVICE        = "1"
            FREENET_TELEMETRY_ENABLED = "false"
            FAKE_FREENET_LOG          = $log
            FAKE_FREENET_STOP_EXIT    = "$StopExit"
            FAKE_FREENET_START_EXIT   = "$StartExit"
            FAKE_FREENET_TELEMETRY_EXIT = "$TelemetryExit"
        }
        $saved = @{}
        foreach ($name in $vars.Keys) {
            $saved[$name] = [Environment]::GetEnvironmentVariable($name)
            [Environment]::SetEnvironmentVariable($name, $vars[$name])
        }
        $lock = $null
        $err = ""
        try {
            if ($LockInstalled) {
                # Can still be run, but not replaced.
                $lock = [System.IO.File]::Open($installed, "Open", "Read", "ReadWrite")
            }
            Invoke-FreenetInstall 6>&1 | ForEach-Object { $null = $output.AppendLine("$_") }
        } catch {
            $err = $_.Exception.Message
        } finally {
            if ($lock) { $lock.Dispose() }
            foreach ($name in $vars.Keys) {
                [Environment]::SetEnvironmentVariable($name, $saved[$name])
            }
        }
        $isOld = (Get-FileHash $installed).Hash -eq (Get-FileHash $fakeOld).Hash
        return @{
            Error     = $err
            Output    = $output.ToString()
            Warnings  = ($script:flowWarnings -join " ")
            Calls     = (@(Get-Content $log) -join "; ")
            Installed = $(if ($isOld) { "old" } else { "new" })
            Files     = (@(Get-ChildItem $dir | Sort-Object Name | ForEach-Object { $_.Name }) -join " ")
        }
    }
    $prepared = "0.2.200 --version; 0.2.200 set-telemetry-preference --enabled=false"
    $replaced = "$prepared; 0.2.200 service stop; 0.2.200 --version"

    $r = Invoke-TestUpgrade
    Assert-Eq "upgrade, node running: succeeds" "" $r.Error
    Assert-Eq "upgrade, node running: stops it late and starts the new version" "$replaced; 0.2.200 service start" $r.Calls
    Assert-Eq "upgrade, node running: new version installed" "new" $r.Installed
    Assert-Eq "upgrade, node running: only the new files left" "fdev.exe freenet.exe" $r.Files

    $r = Invoke-TestUpgrade -StopExit 1
    Assert-Eq "upgrade, node not running: succeeds" "" $r.Error
    Assert-Eq "upgrade, node not running: does not start it" $replaced $r.Calls
    Assert-Eq "upgrade, node not running: new version installed" "new" $r.Installed

    $r = Invoke-TestUpgrade -FailDownload "SHA256SUMS.txt"
    Assert-Eq "upgrade, download fails: reports it" $true ($r.Error -like "*Failed to download SHA256SUMS.txt*")
    Assert-Eq "upgrade, download fails: node never stopped" "" $r.Calls
    Assert-Eq "upgrade, download fails: old version kept" "old" $r.Installed

    $r = Invoke-TestUpgrade -RejectBinary "fdev.exe"
    Assert-Eq "upgrade, last verification fails: reports it" $true ($r.Error -like "*bad signature*")
    Assert-Eq "upgrade, last verification fails: node never stopped" "0.2.200 --version" $r.Calls
    Assert-Eq "upgrade, last verification fails: old version kept" "old" $r.Installed

    $r = Invoke-TestUpgrade -LockInstalled
    Assert-Eq "upgrade, replacement fails: reports it" $true ($r.Error -like "*Could not replace*")
    Assert-Eq "upgrade, replacement fails: old version started again" "$prepared; 0.2.200 service stop; 0.2.100 service start" $r.Calls
    Assert-Eq "upgrade, replacement fails: old version kept" "old" $r.Installed
    Assert-Eq "upgrade, replacement fails: no other files left" "fdev.exe freenet.exe" $r.Files

    $r = Invoke-TestUpgrade -StartExit 1
    Assert-Eq "upgrade, restart fails: still succeeds" "" $r.Error
    Assert-Eq "upgrade, restart fails: tried once" "$replaced; 0.2.200 service start" $r.Calls
    Assert-Eq "upgrade, restart fails: warns" $true (($script:flowWarnings -join " ") -like "*could not be started again: exit code 1*")

    $r = Invoke-TestUpgrade -Damaged
    Assert-Eq "upgrade, installed version damaged: succeeds" "" $r.Error
    Assert-Eq "upgrade, installed version damaged: restarts the node" "$replaced; 0.2.200 service start" $r.Calls

    $r = Invoke-TestUpgrade -Fresh
    Assert-Eq "first install: succeeds" "" $r.Error
    Assert-Eq "first install: stops and starts nothing" "$prepared; 0.2.200 --version" $r.Calls
    Assert-Eq "first install: only the new files left" "fdev.exe freenet.exe" $r.Files

    # Releases up to 0.2.177, which FREENET_VERSION can ask for.
    $r = Invoke-TestUpgrade -TelemetryExit 2
    Assert-Eq "release without the telemetry command: is installed" "new" $r.Installed
    Assert-Eq "release without the telemetry command: succeeds" "" $r.Error
    Assert-Eq "release without the telemetry command: restarts the node" "$replaced; 0.2.200 service start" $r.Calls
    $env:FAKE_FREENET_LOG = Join-Path $flowRoot "telemetry.log"
    try {
        $ErrorActionPreference = "Stop"
        foreach ($case in @(0, $false, "answered before"), @(1, $true, "never asked"), @(2, $false, "release without the command")) {
            $env:FAKE_FREENET_TELEMETRY_EXIT = "$($case[0])"
            Assert-Eq "ask about telemetry, $($case[2])" $case[1] (Test-TelemetryUnanswered -FilePath $fakeOld)
        }
    } finally {
        Remove-Item Env:FAKE_FREENET_LOG, Env:FAKE_FREENET_TELEMETRY_EXIT
    }

    # The new file can be held or removed by a virus scanner after the old one
    # was moved aside.
    $swapDir = Join-Path $flowRoot "swap"
    New-Item -ItemType Directory -Path $swapDir | Out-Null
    $swapDest = Join-Path $swapDir "freenet.exe"
    [System.IO.File]::WriteAllText($swapDest, "old")
    $swapFailed = $false
    try {
        Install-StagedBinary -StagedPath (Join-Path $swapDir "missing.new") -DestPath $swapDest
    } catch {
        $swapFailed = $true
    }
    Assert-Eq "new file cannot be moved into place: fails" $true $swapFailed
    Assert-Eq "new file cannot be moved into place: old file is back" "old" ([System.IO.File]::ReadAllText($swapDest))
    Assert-Eq "new file cannot be moved into place: no other files left" 1 @(Get-ChildItem $swapDir).Count

    # A file that an earlier run in the same window could not delete.
    $leftover = Join-Path $swapDir "freenet.old.$PID.0"
    [System.IO.File]::WriteAllText($leftover, "leftover")
    [System.IO.File]::WriteAllText("$swapDest.new", "new")
    Install-StagedBinary -StagedPath "$swapDest.new" -DestPath $swapDest
    Assert-Eq "backup left by an earlier run: new file installed" "new" ([System.IO.File]::ReadAllText($swapDest))
    Remove-Item $swapDest
    try { Install-StagedBinary -StagedPath "$swapDest.new" -DestPath $swapDest } catch { }
    Assert-Eq "backup left by an earlier run: never installed" $false (Test-Path $swapDest)

    # The restart after a failure relies on a finally block being able to run
    # programs after the real Write-Err, which the tests above replace.
    $finallyLog = Join-Path $flowRoot "finally.log"
    $finallyScript = @'
$env:FREENET_INSTALL_PS1_LIB = '1'
. '{0}'
$env:FAKE_FREENET_LOG = '{1}'
$env:FAKE_FREENET_START_EXIT = '0'
try {{ try {{ Write-Err 'x' }} finally {{ $null = Start-Freenet -FilePath '{2}' }} }} catch {{ }}
'@ -f $escapedInstallPs1, ($finallyLog -replace "'", "''"), ($fakeOld -replace "'", "''")
    & $psExe -NoProfile -ExecutionPolicy Bypass -Command $finallyScript | Out-Null
    $finallyCalls = if (Test-Path $finallyLog) { (Get-Content $finallyLog) -join "; " } else { "" }
    Assert-Eq "a finally block can start Freenet after the real Write-Err" "0.2.100 service start" $finallyCalls

    # -- 9. Installing as Administrator --------------------------------

    # It warns, but does not refuse or leave the node stopped: with UAC off, and
    # on GitHub's runners, there is no normal window.
    $r = Invoke-TestUpgrade -Elevated
    Assert-Eq "as Administrator, node running: succeeds" "" $r.Error
    Assert-Eq "as Administrator, node running: still restarts it" "$replaced; 0.2.200 service start" $r.Calls
    Assert-Eq "as Administrator, node running: warns first" $true ($script:flowWarnings[0] -like "*running as Administrator*")
    Assert-Eq "as Administrator, node running: says how to undo it" $true ($r.Warnings -like "*now runs as Administrator*freenet service stop*freenet service start*normal PowerShell window*")
    Assert-Eq "as Administrator, node running: repeats it at the end" $true ($r.Output -like "*installation complete*now runs as Administrator*")

    $r = Invoke-TestUpgrade -Elevated -StopExit 1
    Assert-Eq "as Administrator, node not running: does not start it" $replaced $r.Calls
    Assert-Eq "as Administrator, node not running: does not say it was restarted" $false ("$($r.Warnings) $($r.Output)" -like "*now runs as Administrator*")
    Assert-Eq "as Administrator, node not running: start it from a normal window" $true ($r.Output -like "*To start Freenet now, in a new PowerShell window (not as Administrator)*")

    $r = Invoke-TestUpgrade -Elevated -StartExit 1
    Assert-Eq "as Administrator, restart fails: does not say it was restarted" $false ("$($r.Warnings) $($r.Output)" -like "*now runs as Administrator*")
    Assert-Eq "as Administrator, restart fails: start it from a normal window" $true ($r.Warnings -like "*Start it in a normal PowerShell window*")

    $r = Invoke-TestUpgrade -Elevated -FailDownload "SHA256SUMS.txt"
    Assert-Eq "as Administrator: warns before downloading" $true ($r.Warnings -like "*running as Administrator*")
    Assert-Eq "as Administrator, node not touched: does not say it was restarted" $false ($r.Warnings -like "*now runs as Administrator*")

    $r = Invoke-TestUpgrade -Elevated -LockInstalled
    Assert-Eq "as Administrator, replacement fails: says how to undo the restart" $true ($r.Warnings -like "*now runs as Administrator*")

    $r = Invoke-TestUpgrade -Elevated -Fresh
    Assert-Eq "as Administrator, first install: succeeds" "" $r.Error
    Assert-Eq "as Administrator, first install: start it from a normal window" $true ($r.Output -like "*To start Freenet now, in a new PowerShell window (not as Administrator)*")

    $r = Invoke-TestUpgrade
    Assert-Eq "normal user, node running: no warnings" "" $r.Warnings
    $r = Invoke-TestUpgrade -Fresh
    Assert-Eq "normal user, first install: no warnings" "" $r.Warnings
    Assert-Eq "normal user, first install: plain start hint" $true ($r.Output -like "*To start Freenet now:*")

    # Autostart is a per-user registry entry, so this never helped.
    Assert-Eq "never suggests running as Administrator" $false ([System.IO.File]::ReadAllText($installPs1) -like "*need to run as Administrator*")

} finally {
    if (Test-Path $tempRoot) {
        Remove-Item -Path $tempRoot -Recurse -Force -ErrorAction SilentlyContinue
    }
}

Write-Host ""
if ($script:fails -eq 0) {
    Write-Host "All install.ps1 unit tests passed."
    exit 0
} else {
    Write-Host "$($script:fails) test(s) failed." -ForegroundColor Red
    exit 1
}
