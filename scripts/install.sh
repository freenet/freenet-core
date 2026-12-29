#!/bin/sh
# Freenet installer script
# Usage: curl -fsSL https://freenet.org/install.sh | sh
#
# This script installs Freenet to ~/.local/bin/ and sets up a supervised
# service so the node auto-updates.
#
# A *supervised* install registers a service manager (systemd on Linux,
# launchd on macOS) that catches the node's "update needed" exit (code 42)
# and runs `freenet update`. An UNSUPERVISED node detects a new release,
# exits to update, and never restarts on the new version - so it silently
# stops updating. This installer therefore sets up supervision by DEFAULT.
#
# On Linux it prefers a system service when it can elevate (root or sudo) -
# most reliable on the servers/VPS that dominate the node population - and
# otherwise installs a user service WITH lingering enabled (so it still runs
# when nobody is logged in). It only leaves a node unsupervised when you
# explicitly opt out, or on a Linux system that does not run systemd (Void,
# Alpine, Devuan and others). There the installer skips the service and names
# the init system it detected. On runit (Void) and OpenRC (Alpine, Gentoo) it
# prints the one command that installs a service; elsewhere it prints how to
# run the node by hand (#5125).
#
# Options (via environment variables):
#   FREENET_INSTALL_DIR  - Installation directory (default: ~/.local/bin)
#   FREENET_NO_SERVICE   - Set to 1 to install WITHOUT a service. The node
#                          will NOT auto-update until you set one up.
#                          A service you already have is left in place.
#   FREENET_VERSION      - Specific version to install (default: latest)
#   FREENET_TELEMETRY_ENABLED - Set to true/false to skip the telemetry prompt
#
# NOTE: This file is mirrored at hugo-site/static/install.sh in
# freenet/web (served from https://freenet.org/install.sh). Keep the
# two in sync. In particular, the service-install prompt below MUST
# keep its $0 + /dev/tty handling so that `curl | sh` users can
# answer the prompt - see https://github.com/freenet/web/pull/42 and
# its companion PR in this repo for context. A previous fix was
# already lost once via a bulk resync.

set -eu

# Ed25519 public key that signs every release's SHA256SUMS.txt, as 64 lowercase
# hex characters (raw 32-byte key). MUST equal FREENET_RELEASE_PUBKEY in
# crates/core/src/bin/commands/update.rs, docker/freenet-node/release-signing-key.der,
# scripts/gateway-auto-update.sh, scripts/install.ps1, and EXPECTED_PUBKEY_HEX
# in .github/workflows/cross-compile.yml.
# Assigned unconditionally, never from the environment.
RELEASE_PUBKEY_HEX="eb2986604e34a3f985279a7e70852f3764d3347fe82074d92b1e4bc6336f8664"

# The same Ed25519 public key in OpenSSH form (the base64 of the
# "ssh-ed25519" wire blob), used to check SHA256SUMS.txt.sshsig with
# `ssh-keygen -Y verify` when OpenSSL >= 3.0 is unavailable. It MUST encode the
# same 32 bytes as RELEASE_PUBKEY_HEX; scripts/test-install-sh.sh decodes it
# and fails if they drift. The namespace and principal must match
# scripts/release-sshsig-sign.sh. Assigned unconditionally, never from the
# environment.
RELEASE_PUBKEY_SSH_ED25519="AAAAC3NzaC1lZDI1NTE5AAAAIOsphmBONKP5hSeafnCFLzdk0zR/6CB02SseS8Yzb4Zk"
RELEASE_SSHSIG_NAMESPACE="freenet-release"
RELEASE_SSHSIG_PRINCIPAL="freenet-release"

# Colors for output (if terminal supports it)
if [ -t 1 ]; then
    RED='\033[0;31m'
    GREEN='\033[0;32m'
    YELLOW='\033[1;33m'
    BLUE='\033[0;34m'
    NC='\033[0m' # No Color
else
    RED=''
    GREEN=''
    YELLOW=''
    BLUE=''
    NC=''
fi

info() {
    printf "${BLUE}info:${NC} %s\n" "$1"
}

success() {
    printf "${GREEN}success:${NC} %s\n" "$1"
}

warn() {
    printf "${YELLOW}warning:${NC} %s\n" "$1"
}

error() {
    printf "${RED}error:${NC} %s\n" "$1" >&2
    exit 1
}

# Detect the operating system
detect_os() {
    os=$(uname -s)
    case "$os" in
        Linux)
            echo "linux"
            ;;
        Darwin)
            echo "macos"
            ;;
        MINGW*|MSYS*|CYGWIN*)
            error "For Windows, use PowerShell: irm https://freenet.org/install.ps1 | iex"
            ;;
        *)
            error "Unsupported operating system: $os"
            ;;
    esac
}

# Detect the CPU architecture
detect_arch() {
    arch=$(uname -m)
    case "$arch" in
        x86_64|amd64)
            echo "x86_64"
            ;;
        aarch64|arm64)
            echo "aarch64"
            ;;
        armv7l)
            error "32-bit ARM is not supported. Please use a 64-bit system."
            ;;
        i386|i686)
            error "32-bit x86 is not supported. Please use a 64-bit system."
            ;;
        *)
            error "Unsupported architecture: $arch"
            ;;
    esac
}

# Build the target triple for downloading (primary choice)
get_target_triple() {
    os=$1
    arch=$2

    case "$os" in
        linux)
            # Use musl for static linking - works on all Linux distros regardless of glibc version
            echo "${arch}-unknown-linux-musl"
            ;;
        macos)
            echo "${arch}-apple-darwin"
            ;;
    esac
}

# Get fallback target triple for older releases that don't have musl binaries
get_fallback_target_triple() {
    os=$1
    arch=$2

    case "$os" in
        linux)
            echo "${arch}-unknown-linux-gnu"
            ;;
        *)
            # No fallback needed for non-Linux
            echo ""
            ;;
    esac
}

# Check if a command exists
has_cmd() {
    command -v "$1" >/dev/null 2>&1
}

# Download a file using curl or wget
download() {
    url=$1
    dest=$2

    if has_cmd curl; then
        curl --proto '=https' --tlsv1.2 -fsSL "$url" -o "$dest"
    elif has_cmd wget; then
        wget -q "$url" -O "$dest"
    else
        error "Neither curl nor wget found. Please install one of them."
    fi
}

# Try to download, return 0 on success, 1 on failure (without exiting)
try_download() {
    url=$1
    dest=$2

    if has_cmd curl; then
        curl --proto '=https' --tlsv1.2 -fsSL "$url" -o "$dest" 2>/dev/null
    elif has_cmd wget; then
        wget -q "$url" -O "$dest" 2>/dev/null
    else
        return 1
    fi
}

# Validate and normalize a Freenet version string. Strips at most one leading
# 'v' and enforces strict semver so FREENET_VERSION cannot traverse URL paths.
# Uses ENVIRON (not `awk -v`) because POSIX awk unescapes backslash sequences
# in `-v` assignments.
validate_version() {
    raw_ver=$1
    norm_ver=${raw_ver#v}
    if [ -z "$norm_ver" ]; then
        error "Invalid version: empty version string."
    fi
    if ! LC_ALL=C FREENET_VER="$norm_ver" awk 'BEGIN { exit (ENVIRON["FREENET_VER"] ~ /^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.]+)?(\+[0-9A-Za-z.-]+)?$/ ? 0 : 1) }'; then
        error "Invalid version '$raw_ver': expected strict semver X.Y.Z."
    fi
    printf '%s\n' "$norm_ver"
}

# Verify the extracted freenet binary reports the requested release version
# before moving it into install_dir. Stops cross-release replay/downgrade
# (archive filenames in SHA256SUMS.txt carry no version number).
verify_extracted_version() {
    bin_path=$1
    expected_ver=${2%%+*}

    if ! ver_out=$("$bin_path" --version 2>&1); then
        error "Extracted freenet binary failed to run --version; refusing to install."
    fi
    reported_ver=$(printf '%s\n' "$ver_out" \
        | LC_ALL=C grep -oE '[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.]+)?' \
        | head -n1 || true)
    if [ "$reported_ver" != "$expected_ver" ]; then
        error "Extracted freenet binary reported version '${reported_ver:-unknown}', expected '$expected_ver'; refusing to install."
    fi
}

# Verify SHA256 checksum of a file (fail closed if no tool is available or on mismatch)
verify_checksum() {
    file=$1
    expected_hash=$(printf '%s' "$2" | LC_ALL=C tr 'ABCDEF' 'abcdef')
    filename=$(basename "$file")

    case "$expected_hash" in
        *[!0123456789abcdef]*)
            error "Invalid expected SHA256 checksum for $filename; refusing to install."
            ;;
    esac
    if [ "${#expected_hash}" -ne 64 ]; then
        error "Invalid expected SHA256 checksum length for $filename; refusing to install."
    fi
    if [ ! -f "$file" ]; then
        error "File not found for checksum verification: $file"
    fi

    if has_cmd sha256sum; then
        hash_out=$(sha256sum "$file") || error "Failed to compute SHA256 checksum for $filename."
        actual_hash=$(printf '%s\n' "$hash_out" | LC_ALL=C awk '{print tolower($1)}')
    elif has_cmd shasum; then
        hash_out=$(shasum -a 256 "$file") || error "Failed to compute SHA256 checksum for $filename."
        actual_hash=$(printf '%s\n' "$hash_out" | LC_ALL=C awk '{print tolower($1)}')
    elif has_cmd openssl; then
        hash_out=$(openssl dgst -sha256 "$file") || error "Failed to compute SHA256 checksum for $filename."
        actual_hash=$(printf '%s\n' "$hash_out" | LC_ALL=C awk '{print tolower($NF)}')
    else
        error "No SHA256 verification tool found (need sha256sum, shasum, or openssl); refusing to install an unverified binary."
    fi

    case "$actual_hash" in
        *[!0123456789abcdef]*)
            error "Failed to parse SHA256 checksum for $filename; refusing to install."
            ;;
    esac
    if [ "${#actual_hash}" -ne 64 ]; then
        error "Failed to compute SHA256 checksum for $filename; refusing to install."
    fi

    if [ "$actual_hash" != "$expected_hash" ]; then
        error "Checksum verification failed for $filename
Expected: $expected_hash
Got:      $actual_hash
The download may be corrupted or tampered with."
    fi
}

# Get expected SHA256 checksum from SHA256SUMS.txt using an exact filename match.
# Strips an optional leading '*' (binary-mode sha256sum), lowercases the hash,
# validates 64-hex format, and fails closed on missing, duplicate, or malformed entries.
get_expected_checksum() {
    checksums_file=$1
    filename=$2

    if [ -z "$filename" ]; then
        error "Empty filename passed to get_expected_checksum."
    fi
    if [ ! -s "$checksums_file" ]; then
        error "Checksum manifest is missing or empty; refusing to install."
    fi

    matches=$(LC_ALL=C awk -v f="$filename" '
        {
            sub(/\r$/, "")
        }
        NF == 2 {
            n = $2
            sub(/^\*/, "", n)
            if (n == f) {
                print tolower($1)
            }
        }
    ' "$checksums_file")

    if [ -z "$matches" ]; then
        error "Checksum not found for $filename in SHA256SUMS.txt; refusing to install."
    fi

    match_count=$(printf '%s\n' "$matches" | wc -l | tr -d '[:space:]')
    if [ "$match_count" -ne 1 ]; then
        error "Expected exactly one checksum entry for $filename in SHA256SUMS.txt, found $match_count; refusing to install."
    fi

    case "$matches" in
        *[!0123456789abcdef]*)
            error "Malformed checksum for $filename in SHA256SUMS.txt; refusing to install."
            ;;
    esac
    if [ "${#matches}" -ne 64 ]; then
        error "Malformed checksum for $filename in SHA256SUMS.txt (expected 64 hex chars, got ${#matches}); refusing to install."
    fi

    printf '%s\n' "$matches"
}

# Return 0 if the given openssl command is OpenSSL >= 3.0 (required for raw
# ed25519 `pkeyutl -verify -rawin`). Rejects LibreSSL and OpenSSL < 3.
is_openssl_v3() {
    ossl_cmd=$1
    ver_line=$("$ossl_cmd" version 2>/dev/null || true)
    case "$ver_line" in
        "OpenSSL "*)
            ver_rest=${ver_line#"OpenSSL "}
            major=${ver_rest%%.*}
            case "$major" in
                ''|*[!0-9]*) return 1 ;;
            esac
            [ "$major" -ge 3 ]
            ;;
        *)
            return 1
            ;;
    esac
}

# Locate an OpenSSL >= 3.0 binary, checking PATH first, then common Homebrew
# locations on macOS (stock macOS ships LibreSSL, which lacks raw ed25519
# `pkeyutl -rawin` verification).
find_openssl_v3() {
    if has_cmd openssl && is_openssl_v3 openssl; then
        printf '%s\n' "openssl"
        return 0
    fi
    # RHEL/Rocky/Alma 8 provide OpenSSL 3 as the `openssl3` package (EPEL),
    # whose binary is `openssl3`, beside a 1.1.1 `openssl`.
    if has_cmd openssl3 && is_openssl_v3 openssl3; then
        printf '%s\n' "openssl3"
        return 0
    fi
    for candidate in \
        /opt/homebrew/opt/openssl@3/bin/openssl \
        /usr/local/opt/openssl@3/bin/openssl
    do
        if [ -x "$candidate" ] && is_openssl_v3 "$candidate"; then
            printf '%s\n' "$candidate"
            return 0
        fi
    done
    return 1
}

# Write the 44-byte Ed25519 SubjectPublicKeyInfo DER file for a 64-hex-char
# raw public key. Uses POSIX octal printf escapes (\NNN) because POSIX sh
# (including dash) does not interpret \xHH escapes in printf format strings.
write_release_pubkey_der() {
    out_file=$1
    key_hex=$2

    case "$key_hex" in
        *[!0123456789abcdef]*)
            printf '%s\n' "Built-in release public key is malformed." >&2
            return 1
            ;;
    esac
    if [ "${#key_hex}" -ne 64 ]; then
        printf '%s\n' "Built-in release public key has invalid length (${#key_hex} hex chars, expected 64)." >&2
        return 1
    fi

    full_hex="302a300506032b6570032100${key_hex}"
    octal_seq=$(awk -v h="$full_hex" '
        BEGIN {
            for (i = 1; i <= length(h); i += 2) {
                b = substr(h, i, 2)
                hi = index("0123456789abcdef", substr(b, 1, 1)) - 1
                lo = index("0123456789abcdef", substr(b, 2, 1)) - 1
                printf "\\%03o", hi * 16 + lo
            }
        }
    ')
    # shellcheck disable=SC2059
    printf "$octal_seq" > "$out_file"

    der_size=$(wc -c < "$out_file" | tr -d '[:space:]')
    if [ "$der_size" != "44" ]; then
        printf '%s\n' "Encoded release public key DER has invalid length (${der_size} bytes, expected 44)." >&2
        return 1
    fi
}

# Return 0 if `ssh-keygen` exists and supports `-Y verify` (OpenSSH >= 8.1).
# OpenSSH 8.0 answers `-Y verify` with "Unsupported operation", and older
# versions reject `-Y` as an unknown option. If this guesses wrong (reports
# support that is not there), a working .sshsig fails verification, and that is
# fatal by design: it cannot be told apart from a bad signature.
ssh_keygen_supports_verify() {
    has_cmd ssh-keygen || return 1
    probe=$(ssh-keygen -Y verify 2>&1 </dev/null || true)
    case "$probe" in
        *[Uu]nsupported*|*"illegal option"*|*"unknown option"*|*"invalid option"*)
            return 1
            ;;
    esac
    return 0
}

# Verify the raw 64-byte Ed25519 signature SHA256SUMS.txt.sig with OpenSSL >= 3.0.
verify_manifest_signature_openssl() {
    ossl=$1
    manifest_file=$2
    sig_file=$3

    if [ ! -f "$sig_file" ]; then
        error "SHA256SUMS.txt.sig is missing; refusing to install an unverified release."
    fi
    sig_size=$(wc -c < "$sig_file" | tr -d '[:space:]')
    case "$sig_size" in
        ''|*[!0-9]*)
            error "Could not determine size of SHA256SUMS.txt.sig; refusing to install."
            ;;
    esac
    if [ "$sig_size" -ne 64 ]; then
        error "SHA256SUMS.txt.sig has invalid length (${sig_size} bytes, expected 64); refusing to install."
    fi

    key_dir=$(mktemp -d)
    pubkey_der="$key_dir/release-pubkey.der"
    if ! write_release_pubkey_der "$pubkey_der" "$RELEASE_PUBKEY_HEX"; then
        rm -rf "$key_dir"
        error "Failed to encode built-in release public key; refusing to install."
    fi

    if "$ossl" pkeyutl -verify -pubin -keyform DER -inkey "$pubkey_der" \
        -rawin -in "$manifest_file" -sigfile "$sig_file" >/dev/null 2>&1; then
        rm -rf "$key_dir"
        info "Release manifest signature verified."
    else
        rm -rf "$key_dir"
        error "Release signature verification failed for SHA256SUMS.txt. The release may be corrupted or tampered with; refusing to install."
    fi
}

# Verify the OpenSSH signature SHA256SUMS.txt.sshsig with `ssh-keygen -Y verify`
# against the pinned release key, namespace and principal.
verify_manifest_signature_sshsig() {
    manifest_file=$1
    sshsig_file=$2

    if [ -z "$sshsig_file" ] || [ ! -e "$sshsig_file" ]; then
        warn_unverified "OpenSSL >= 3.0 was not found, and SHA256SUMS.txt.sshsig is not published for this release, so ssh-keygen cannot verify it either."
        return 0
    fi

    key_dir=$(mktemp -d)
    allowed="$key_dir/allowed_signers"
    printf '%s namespaces="%s" ssh-ed25519 %s\n' \
        "$RELEASE_SSHSIG_PRINCIPAL" "$RELEASE_SSHSIG_NAMESPACE" "$RELEASE_PUBKEY_SSH_ED25519" > "$allowed"

    if ssh-keygen -Y verify -f "$allowed" -I "$RELEASE_SSHSIG_PRINCIPAL" \
        -n "$RELEASE_SSHSIG_NAMESPACE" -s "$sshsig_file" < "$manifest_file" >/dev/null 2>&1; then
        rm -rf "$key_dir"
        info "Verified SHA256SUMS.txt.sshsig with ssh-keygen (OpenSSL >= 3.0 not found)."
        info "Release manifest signature verified."
    else
        rm -rf "$key_dir"
        error "Release signature verification failed for SHA256SUMS.txt (checked SHA256SUMS.txt.sshsig with ssh-keygen). The release may be corrupted or tampered with; refusing to install."
    fi
}

# Where to get a verifier, by platform. Debian 10 and Ubuntu 18.04 ship
# neither OpenSSL 3 nor OpenSSH 8.1; they need a newer OS or a newer container.
VERIFIER_INSTALL_HINT="Install a verifier: OpenSSL 3 (macOS: 'brew install openssl@3'; RHEL/Rocky/Alma 8: 'dnf install openssl3' from EPEL, which provides the 'openssl3' binary; Amazon Linux 2 has no openssl3 package, so use OpenSSH >= 8.1 or Amazon Linux 2023; Debian 12+ and Ubuntu 22.04+: the 'openssl' package) or OpenSSH >= 8.1 for 'ssh-keygen -Y verify' (Debian 11+ and Ubuntu 20.04+: the 'openssh-client' package), then re-run. Debian 10 and Ubuntu 18.04 have neither; use a newer OS."

# The install continues, but the release signature was NOT checked. Say so
# plainly, and say how to get a verifier. $1 = why nothing could verify.
warn_unverified() {
    warn "!!! The release signature was NOT verified !!!"
    warn "$1"
    warn "The downloaded files are checked only against a checksum list that is itself"
    warn "unauthenticated, so anyone able to alter the download can make this install"
    warn "run their code. Continuing without verification."
    warn "$VERIFIER_INSTALL_HINT"
}

# Verify the release signature over SHA256SUMS.txt.
#   1. OpenSSL >= 3.0 present and a SHA256SUMS.txt.sig present: verify the raw
#      Ed25519 signature. A malformed, empty or wrong one is fatal. A missing
#      one continues with step 2 (then 3), as if OpenSSL were absent.
#   2. Otherwise, `ssh-keygen -Y verify` available (OpenSSH >= 8.1, e.g. stock
#      macOS, or Linux distributions still on OpenSSL 1.1.1): verify
#      SHA256SUMS.txt.sshsig, the same key's OpenSSH signature. A signature
#      that is published but does not verify is fatal.
#   3. Otherwise (no verifier, or a release that does not publish a .sshsig):
#      warn loudly (warn_unverified) and continue with SHA256 checksum
#      verification. This never refuses an install for lack of a verifier.
#   $1 = SHA256SUMS.txt, $2 = SHA256SUMS.txt.sig, $3 = SHA256SUMS.txt.sshsig
#   ($3 may be empty or a missing file when the release does not publish one).
verify_manifest_signature() {
    manifest_file=$1
    sig_file=$2
    sshsig_file=${3:-}

    if [ ! -s "$manifest_file" ]; then
        error "SHA256SUMS.txt is missing or empty; refusing to install."
    fi

    ossl=$(find_openssl_v3 || true)
    # A raw .sig that is there is checked, and a bad one is fatal. One that is
    # missing (the release does not publish it, or it could not be downloaded)
    # is not a bad signature: fall through to the other verifier.
    if [ -n "$ossl" ] && [ -f "$sig_file" ]; then
        verify_manifest_signature_openssl "$ossl" "$manifest_file" "$sig_file"
        return 0
    fi

    if ssh_keygen_supports_verify; then
        verify_manifest_signature_sshsig "$manifest_file" "$sshsig_file"
        return 0
    fi

    if [ -n "$ossl" ]; then
        warn_unverified "SHA256SUMS.txt.sig is not available, and ssh-keygen with '-Y verify' (OpenSSH >= 8.1) was not found."
    else
        warn_unverified "Neither OpenSSL >= 3.0 nor ssh-keygen with '-Y verify' (OpenSSH >= 8.1) was found."
    fi
    return 0
}

# Extract a strict-semver version string from a GitHub release tag URL
# (e.g. https://github.com/freenet/freenet-core/releases/tag/v0.2.174 -> 0.2.174).
# Prints nothing and returns 1 if the URL does not point at a semver release tag
# so callers can fall back to the REST API.
parse_tag_from_release_url() {
    raw_url=$1
    clean_url=$(printf '%s' "$raw_url" | tr -d '\r')
    clean_url=${clean_url%%[?#]*}
    clean_url=${clean_url%/}
    case "$clean_url" in
        https://github.com/freenet/freenet-core/releases/tag/*)
            tag=${clean_url#https://github.com/freenet/freenet-core/releases/tag/}
            case "$tag" in
                ''|*/*) return 1 ;;
            esac
            ver=${tag#v}
            if ! LC_ALL=C FREENET_VER="$ver" awk 'BEGIN { exit (ENVIRON["FREENET_VER"] ~ /^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.]+)?(\+[0-9A-Za-z.-]+)?$/ ? 0 : 1) }'; then
                return 1
            fi
            printf '%s\n' "$ver"
            return 0
            ;;
        *)
            return 1
            ;;
    esac
}

# Resolve latest release tag via GitHub's web redirect (avoids unauthenticated
# api.github.com 60 req/hr IP rate limits on shared networks).
fetch_latest_version_redirect() {
    latest_url="https://github.com/freenet/freenet-core/releases/latest"

    if has_cmd curl; then
        effective_url=$(curl --proto '=https' --tlsv1.2 -fsSIL -o /dev/null -w '%{url_effective}' "$latest_url" 2>/dev/null || true)
        parse_tag_from_release_url "$effective_url" || true
    elif has_cmd wget; then
        loc_url=$(wget -S --spider "$latest_url" 2>&1 | LC_ALL=C awk '
            tolower($1) == "location:" && $2 ~ /\/releases\/tag\// { url = $2 }
            END { if (url != "") print url }
        ' || true)
        parse_tag_from_release_url "$loc_url" || true
    fi
}

# Fallback: resolve latest release tag via GitHub REST API.
fetch_latest_version_api() {
    api_url="https://api.github.com/repos/freenet/freenet-core/releases/latest"

    if has_cmd curl; then
        body=$(curl --proto '=https' --tlsv1.2 -fsSL "$api_url" 2>/dev/null || true)
    elif has_cmd wget; then
        body=$(wget -qO- "$api_url" 2>/dev/null || true)
    else
        return 0
    fi

    printf '%s\n' "$body" | grep '"tag_name"' | head -n1 | sed -E 's/.*"tag_name": *"v?([^"]+)".*/\1/' || true
}

# Get the latest version from GitHub (web redirect first, REST API fallback)
get_latest_version() {
    if ! has_cmd curl && ! has_cmd wget; then
        error "Neither curl nor wget found. Please install one of them."
    fi

    version=$(fetch_latest_version_redirect || true)
    if [ -z "$version" ]; then
        version=$(fetch_latest_version_api || true)
    fi

    if [ -z "$version" ]; then
        error "Failed to fetch latest version from GitHub"
    fi

    printf '%s\n' "$version"
}

# Check if directory is in PATH
check_path() {
    dir=$1
    case ":${PATH:-}:" in
        *":$dir:"*)
            return 0
            ;;
        *)
            return 1
            ;;
    esac
}

# Print $1 as a single shell word that can be pasted as is: unchanged when it
# holds only safe characters, otherwise single-quoted (an embedded ' becomes
# '\''). A trailing newline in $1 is lost to the command substitution; install
# paths do not end in one.
shell_word() {
    case "$1" in
        *[!A-Za-z0-9_./+-]*)
            printf "'%s'\n" "$(printf '%s' "$1" | sed "s/'/'\\\\''/g")"
            ;;
        *)
            printf '%s\n' "$1"
            ;;
    esac
}

# Name to show in follow-up instructions for the installed binary $1 (an
# absolute path). The bare command is shown only when `freenet` on PATH
# resolves to exactly this binary: if the install dir is not on PATH a bare
# `freenet` fails with "command not found", and if an older copy (e.g. from
# `cargo install`) comes earlier on PATH it would run that one instead.
# Otherwise the full path is shown, as a single shell word.
freenet_cmd() {
    if [ "$(command -v freenet 2>/dev/null || true)" = "$1" ]; then
        printf '%s\n' freenet
        return 0
    fi
    shell_word "$1"
}

# Provide shell-specific PATH instructions
print_path_instructions() {
    dir=$1
    shell=${SHELL:-}
    shell=${shell%/}
    shell=${shell##*/}

    # The line to add to a POSIX shell's config, and the argument for fish.
    # The default dir keeps the portable $HOME form; any other dir is named
    # as is, quoted when it holds characters a shell would split or expand.
    # `append` is 1 when the dir needs no quoting, so the line can be shown
    # inside a single-quoted `echo '...' >> ~/.bashrc` one-liner; a quoted
    # dir would nest quotes there, so the line to add is shown instead.
    append=1
    if [ -n "${HOME:-}" ] && [ "$dir" = "$HOME/.local/bin" ]; then
        # Literal text for the user to paste; must not expand here.
        # shellcheck disable=SC2016
        rc_line='export PATH="$HOME/.local/bin:$PATH"'
        # shellcheck disable=SC2088
        fish_dir='~/.local/bin'
    else
        word=$(shell_word "$dir")
        case "$word" in
            "'"*)
                rc_line="export PATH=$word:\"\$PATH\""
                append=0
                ;;
            *)
                rc_line="export PATH=\"$word:\$PATH\""
                ;;
        esac
        # fish reads \\ and \' as escapes inside single quotes, so it gets
        # its own quoting rather than the POSIX '\'' form.
        case "$dir" in
            *[!A-Za-z0-9_./+-]*)
                fish_dir="'$(printf '%s' "$dir" | sed -e 's/\\/\\\\/g' -e "s/'/\\\\'/g")'"
                ;;
            *)
                fish_dir=$dir
                ;;
        esac
    fi

    warn "$dir is not in your PATH"
    echo ""

    case "$shell" in
        bash|zsh)
            if [ "$append" = "1" ]; then
                echo "Add it to your PATH by running:"
                echo ""
                printf "  echo '%s' >> ~/.%src\n" "$rc_line" "$shell"
            else
                printf 'Add it to your PATH by adding this line to ~/.%src:\n' "$shell"
                echo ""
                printf '  %s\n' "$rc_line"
            fi
            echo ""
            echo "Then reload your shell:"
            printf '  source ~/.%src\n' "$shell"
            ;;
        fish)
            echo "Add it to your PATH by running:"
            echo ""
            printf '  fish_add_path %s\n' "$fish_dir"
            ;;
        *)
            echo "Add it to your PATH by adding this line to your shell configuration:"
            echo ""
            printf '  %s\n' "$rc_line"
            echo ""
            echo "Add this line to your shell's configuration file."
            ;;
    esac
    echo ""
}

# ── Service supervision helpers ───────────────────────────────────────────
#
# A supervised install lets the node auto-update (the service manager catches
# exit code 42 and runs `freenet update`). These helpers decide WHAT kind of
# supervised service to set up. The pure decision functions
# (`decide_linux_service_mode`, `resolve_service_action`) delegate every
# environment probe to small overridable helpers so the test suite
# (scripts/test-install-sh.sh) can exercise the logic without real root/sudo.

# True if running as uid 0.
is_root() {
    [ "$(id -u 2>/dev/null)" = "0" ]
}

# How this run became root, if it did: "sudo" or "doas" (see note_doas_user).
root_via=sudo

# `curl ... | doas sh` (Alpine ships doas, not sudo) sets DOAS_USER instead of
# SUDO_USER. Treat it as `curl ... | sudo sh`: from here on SUDO_USER is the user who
# became root, and what the comments below say of sudo holds for doas too. The binary
# also looks at SUDO_USER first, then DOAS_USER.
note_doas_user() {
    if is_root && [ -z "${SUDO_USER:-}" ] && [ "${DOAS_USER:-root}" != "root" ]; then
        SUDO_USER=$DOAS_USER
        root_via=doas
    fi
}

# As root, run the command "$@" as the user who ran sudo, with that user's HOME.
# After doas use su, as doas.conf need not let root run commands as another user. -s:
# that user's own shell may be fish, say.
as_sudo_user() {
    if [ "$root_via" = "doas" ]; then
        # shellcheck disable=SC2016  # expanded by the shell that su starts
        su -s /bin/sh -c '"$@"' -- "$SUDO_USER" sh "$@"
    else
        sudo -H -u "$SUDO_USER" -- "$@"
    fi
}

# True if sudo can run WITHOUT an interactive password prompt.
sudo_noninteractive_ok() {
    has_cmd sudo && sudo -n true 2>/dev/null
}

# True if a system-wide systemd unit already exists where `freenet service
# install --system` writes it.
has_system_unit() {
    [ -f /etc/systemd/system/freenet.service ]
}

# Echo the unit file of a freenet system service that systemd loads from
# anywhere else (a distribution package's in /usr/lib/systemd/system, say).
# Empty if there is none. Only meaningful when has_system_unit is false: a unit
# in /etc/systemd/system overrides the others. -s: a masked unit is a link to
# /dev/null or an empty file.
other_system_unit() {
    has_cmd systemctl || return 0
    other_unit=$(systemctl show -p FragmentPath freenet 2>/dev/null \
        | sed -n 's/^FragmentPath=//p' | head -n1)
    if [ -s "$other_unit" ]; then
        printf '%s\n' "$other_unit"
    fi
}

# True if a user systemd unit already exists for the invoking user.
has_user_unit() {
    [ -f "${HOME:-}/.config/systemd/user/freenet.service" ]
}

# True if this is root by way of sudo (`curl ... | sudo sh`) and the user who ran
# sudo has a user systemd unit. sudo usually sets HOME=/root, so has_user_unit
# does not see it. Root cannot refresh that service: `systemctl --user` would talk
# to root's service manager.
sudo_user_has_unit() {
    if ! is_root || [ "${SUDO_USER:-root}" = "root" ] || ! has_cmd getent; then
        return 1
    fi
    sudo_user_home=$(getent passwd "$SUDO_USER" 2>/dev/null | cut -d: -f6)
    [ -n "$sudo_user_home" ] && [ -f "$sudo_user_home/.config/systemd/user/freenet.service" ]
}

# True if this is root by way of sudo and `test $1 $2` (such as -x and a path) fails
# for the user who ran sudo. sudo usually sets HOME=/root, so the binary is under
# root's home, where that user cannot run it.
sudo_user_lacks() {
    is_root && [ "${SUDO_USER:-root}" != "root" ] &&
        ! as_sudo_user test "$1" "$2" 2>/dev/null
}

# Echo the `User=` value of the existing system unit (empty if none/unset).
existing_system_unit_user() {
    [ -f /etc/systemd/system/freenet.service ] || return 0
    sed -n 's/^User=//p' /etc/systemd/system/freenet.service 2>/dev/null | head -n1
}

# Echo the binary path the existing system unit launches (the first field of
# its `ExecStart=`, which the template renders as `<binary> network`). Empty if
# there is no unit / no ExecStart. Used to tell whether a freshly downloaded
# binary actually lands where the running service looks for it.
existing_system_unit_binary() {
    [ -f /etc/systemd/system/freenet.service ] || return 0
    sed -n 's/^ExecStart=//p' /etc/systemd/system/freenet.service 2>/dev/null \
        | head -n1 | awk '{print $1}'
}

# True if the binary $1 that a unit runs is the installed binary $2. -ef: the unit
# holds a resolved path, $2 may go through a symlink or `//`. A shell without -ef just
# compares the strings.
is_same_binary() {
    # shellcheck disable=SC3013
    [ "$1" = "$2" ] || [ "$1" -ef "$2" ] 2>/dev/null
}

# Decide whether it is safe to refresh an existing system unit. The binary
# derives the service `User=` (and home/log/ExecStart paths) from the user the
# refresh runs as, so refreshing as a DIFFERENT user would silently re-point
# the service and orphan the original node's data/identity. Only refresh when
# the unit's current user matches (or can't be determined). Pure + testable.
#   $1 = existing `User=` value (may be empty)
#   $2 = user the refresh would run as
# Echoes "refresh" or "skip".
should_refresh_system_unit() {
    if [ -z "$1" ] || [ "$1" = "$2" ]; then
        echo "refresh"
    else
        echo "skip"
    fi
}

# Set had_system_unit, had_sudo_user_unit and had_user_unit ("1"/"0") to the
# services that exist now.
# setup_service does so before it installs one: an install that fails may leave a
# unit file behind, which is not an existing service.
note_existing_units() {
    had_system_unit=0
    if has_system_unit; then
        had_system_unit=1
    fi
    had_sudo_user_unit=0
    if sudo_user_has_unit; then
        had_sudo_user_unit=1
    fi
    had_user_unit=0
    if has_user_unit; then
        had_user_unit=1
    fi
}

# Decide whether a fresh supervised Linux install should be a system service
# or a user service. Pure function so it is unit-testable.
#   $1 = am_root       ("1"/"0")
#   $2 = can_elevate   ("1"/"0" - root, or sudo available)
#   $3 = install_dir   (path to the install directory, to detect user-local dirs)
#   $4 = selinux       ("1"/"0" - SELinux enabled; passed in, not probed, so
#                       this stays a pure function and stays unit-testable)
# Echoes "system" or "user". A system service is preferred whenever we can
# elevate, EXCEPT on an SELinux system where the binary lives under $HOME: there
# the binary's context is correct for user execution, and a system service
# running it would inherit init_t and trigger denials (#4924). Off SELinux the
# behaviour is exactly what it was before.
decide_linux_service_mode() {
    # A binary in a user-local directory (e.g. ~/.local/bin, ~/projects) uses a
    # user service ON SELINUX SYSTEMS ONLY: the binary's context there is
    # correct for user execution, and a system service running it would inherit
    # init_t and trigger denials (#4924).
    #
    # The SELinux condition is what makes this a bug fix rather than a policy
    # change. $install_dir defaults to $HOME/.local/bin for everyone, so
    # applying the rule unconditionally would silently flip every ordinary
    # Linux install from a system service to a user service — losing start-at-
    # boot and survive-logout for the large majority of users who have no
    # SELinux at all. Gate first, then decide.
    # `[ "$1" != "1" ]`: never route a ROOT install here. `curl | sudo sh` resets
    # HOME to /root, so install_dir becomes /root/.local/bin and matches the
    # `*/.local/*` arm below. Without this guard that lands in `setup_service`'s
    # user branch, which — unlike the system branch (four root guards) — has
    # none, and `install_user_service` would either fail obscurely for uid 0 or
    # install a root-owned user service running the node as root out of /root.
    # A root install keeps the system service and its guards; SELinux routing is
    # for a user installing their own binary under their own home.
    if [ "${4:-0}" = "1" ] && [ "$1" != "1" ] && is_user_local_dir "$3"; then
        echo "user"
        return
    fi
    if [ "$1" = "1" ] || [ "$2" = "1" ]; then
        echo "system"
    else
        echo "user"
    fi
}

# Does this install directory belong to the invoking user rather than the system?
#   $1 = install_dir
# Used both by the routing decision and by the existing-system-unit warning, so
# the two cannot drift apart.
is_user_local_dir() {
    case "$1" in
        */.local/*) return 0 ;;
    esac
    # The `case` is deliberate: "${HOME}/"* requires a path separator after
    # $HOME. A plain "$HOME"* prefix match would also match siblings like
    # /home/aliceproject when HOME=/home/alice (see the prefix-match regression
    # tests in scripts/test-install-sh.sh).
    [ -n "${HOME:-}" ] && case "$1" in "${HOME}/"*) return 0 ;; esac
    return 1
}

# Is SELinux actually in force on this machine?
#
# `selinuxenabled` exits 0 only when SELinux is enabled, and is absent
# entirely on the systems that never had it — so the common case answers "no"
# without running anything. Permissive counts as enabled on purpose: the
# denials are logged rather than enforced, and an install that only works
# until someone runs `setenforce 1` is not an install that works.
selinux_active() {
    # `/sys/fs/selinux/enforce` is what `selinuxenabled` checks internally, and
    # checking it directly removes a PATH dependency that would otherwise make
    # this whole fix a silent no-op: `selinuxenabled` lives in /usr/sbin, which
    # a `curl | sh` run from cron or a non-login RHEL shell need not have.
    [ -e /sys/fs/selinux/enforce ] && return 0
    # stdout is redirected as well as stderr on purpose. `resolve_service_action`
    # is consumed via command substitution and matched by a `case` with no
    # default arm, so one stray line here would install NO service at all and
    # say nothing — the silent unsupervised node this installer exists to stop.
    has_cmd selinuxenabled && selinuxenabled >/dev/null 2>&1
}

# Restore SELinux context on installed binaries (no-op on non-SELinux systems).
# Without this, binaries moved from /tmp may inherit an incorrect label
# (e.g. gconf_home_t) that blocks execution by systemd.
#   $1 = install_dir
restore_install_context() {
    if has_cmd restorecon; then
        # `|| true` is required (non-SELinux systems, and `set -e`), but a
        # genuine refusal must not be silent: the user would then hit exactly
        # the 203/EXEC from #4924 with nothing pointing at the cause.
        if ! restorecon -v "$1/freenet" "$1/fdev" >/dev/null 2>&1; then
            warn "Could not restore the SELinux context on the installed binaries."
            warn "If the service fails to start with status=203/EXEC, run:"
            warn "    restorecon -v $1/freenet $1/fdev"
        fi
    fi
}

# Resolve the effective Linux service action, honoring any existing install so
# a re-run refreshes it instead of creating a duplicate of the other type.
#   $1 = interactive ("1"/"0")
#   $2 = install_dir (path to the install directory)
# Echoes "system", "user", "keep" (a system service this installer did not set
# up exists: install nothing over or beside it), or "sudo-user" (the user who ran
# sudo has a user service: likewise).
resolve_service_action() {
    interactive=$1
    install_dir=${2:-"$HOME/.local/bin"}

    # Existing install wins: refresh the same kind we already have.
    if has_system_unit; then
        # Deliberate, and it leaves half of #4924 unfixed for exactly the people
        # who reported it: an affected user already HAS a system unit — that unit
        # is the bug — so this returns before the SELinux routing below can run.
        # The relabel half (`restore_install_context`, 203/EXEC) still reaches
        # them because it runs unconditionally; the init_t AVCs do not. Creating
        # a second unit here would be worse (duplicate services, orphaned data).
        # `setup_service` explains it to the user — NOT here: `warn` writes to
        # stdout, and this function's stdout IS its return value.
        echo "system"
        return
    fi
    if sudo_user_has_unit; then
        echo "sudo-user"
        return
    fi
    if has_user_unit; then
        echo "user"
        return
    fi
    if [ -n "$(other_system_unit)" ]; then
        echo "keep"
        return
    fi

    am_root=0
    if is_root; then
        am_root=1
    fi

    can_elevate=0
    if [ "$am_root" = "1" ]; then
        can_elevate=1
    elif sudo_noninteractive_ok; then
        can_elevate=1
    elif [ "$interactive" = "1" ] && has_cmd sudo; then
        # An interactive run can prompt for the sudo password.
        can_elevate=1
    fi

    selinux=0
    if selinux_active; then
        selinux=1
    fi

    decide_linux_service_mode "$am_root" "$can_elevate" "$install_dir" "$selinux"
}

# Loud warning printed whenever a node is left unsupervised. $2 = "warn-only"
# skips the `service install` commands, for callers where they cannot work. Nor
# are they printed beside a stopped system service: they could re-point its unit
# to another user or to a binary its user cannot run, override it, or add a second
# service. Beside a user service, only the command that refreshes it is printed.
# As root they are not printed either: they would name a binary that is usually
# under /root, where the user the service runs as cannot run it.
# The order of these checks is that of resolve_service_action.
# No command line carries a trailing `# ...` comment (see print_closing_hints).
# If this run stopped a user service, the node need not end up unsupervised:
# start that service again, first of all, instead of warning. Likewise a launchd
# agent that is already loaded on macOS. An active system service was never
# stopped and still supervises a node, so say that instead.
warn_unsupervised() {
    bin=$1
    if [ "${user_service_stopped:-0}" = "1" ]; then
        keep_existing_user_service
        if [ "${system_service_was_active:-0}" = "1" ]; then
            explain_system_service "$bin"
        fi
        return 0
    fi
    if restart_loaded_macos_agent "$bin"; then
        return 0
    fi
    if [ "${system_service_was_active:-0}" = "1" ]; then
        explain_system_service "$bin"
        return 0
    fi
    if [ -z "${had_user_unit:-}" ]; then
        note_existing_units
    fi
    if [ "$had_system_unit" != "1" ] && [ "$had_sudo_user_unit" = "1" ]; then
        explain_sudo_user_unit
        return 0
    fi
    echo ""
    warn "Freenet is installed but NOT running under a service manager."
    warn "An unsupervised node detects new releases, exits to update, and does"
    warn "NOT restart on the new version - so it silently STOPS auto-updating."
    echo ""
    if [ "${2:-}" = "warn-only" ]; then
        return 0
    fi
    if [ "$had_system_unit" = "1" ]; then
        explain_system_service "$bin" 0
        return 0
    fi
    if [ "$had_user_unit" = "1" ]; then
        echo "Freenet already has a user service. To make it run this version, run:"
        printf '  %s service install\n' "$(shell_word "$bin")"
        echo ""
        return 0
    fi
    if ! has_system_unit; then
        idle_unit=$(other_system_unit)
        if [ -n "$idle_unit" ]; then
            explain_other_system_unit "$idle_unit" 0
            return 0
        fi
    fi
    if is_root; then
        explain_rerun_without_root
        return 0
    fi
    echo "To set up auto-updating supervision later, run ONE of these."
    echo "A system service (best on servers):"
    printf '  %s %s service install --system\n' "$(root_cmd)" "$(shell_word "$bin")"
    echo "A user service (enables lingering):"
    printf '  %s service install\n' "$(shell_word "$bin")"
    echo ""
}

# Say how to get a service after a run as root that set up none.
explain_rerun_without_root() {
    if [ "${SUDO_USER:-root}" = "root" ]; then
        echo "To set up auto-updating supervision later, log in as the non-root user the"
        echo "node should run as, and re-run the installer there:"
    else
        echo "To set up auto-updating supervision later, re-run the installer as"
        # printf, not echo: dash's echo expands the backslash in DOMAIN\name.
        printf "'%s' WITHOUT %s:\n" "$SUDO_USER" "$root_via"
    fi
    echo "  curl -fsSL https://freenet.org/install.sh | sh"
    echo ""
}

# Say that the user who ran sudo has a user service (see sudo_user_has_unit), which
# this run left alone, and how to update it. No hint to run a node by hand after
# this: it would be a second one if that service runs.
explain_sudo_user_unit() {
    # Read by main.
    # shellcheck disable=SC2034
    loop_hint_shown=1
    echo ""
    warn "'$SUDO_USER' already has a Freenet user service. This run used $root_via, so it left"
    warn "that service as it is, and set up no other. To make it run this version,"
    warn "re-run the installer as '$SUDO_USER' WITHOUT $root_via:"
    warn "  curl -fsSL https://freenet.org/install.sh | sh"
    echo ""
}

# Say that the systemd system service with the unit file $1, which this installer
# did not set up (see other_system_unit), was left alone, and how to replace it.
#   $2 = was_active ("1"/"0")
# `service install --system` would write a unit that overrides that one, for the
# current user: the node would change user and data directory. A user service
# would be a second node beside it.
explain_other_system_unit() {
    warn "Freenet already has a system service that this installer did not set up:"
    warn "  $1"
    warn "It was left as it is, and this run set up no other service. If it came from"
    warn "a package, your package manager updates it."
    if [ "$2" = "1" ]; then
        warn "It still runs the version it was started with. To restart it:"
        warn "  $(root_cmd) systemctl restart freenet"
    else
        warn "It is not running. To start it:"
        warn "  $(root_cmd) systemctl start freenet"
    fi
    # No `service install --system` command here: it would skip the checks in the
    # system) branch of setup_service. A re-run goes through them.
    warn "To run the version from this installer as the service instead, first stop and"
    warn "remove that one (uninstall its package, if it has one). Then log in as the"
    warn "user the node should run as, and re-run the installer without $(root_cmd):"
    warn "  curl -fsSL https://freenet.org/install.sh | sh"
    warn "The new service may not use the old one's data and identity."
}

# Say how to move the existing systemd system service to the new version, when
# this run installed the binary $1 but neither started nor restarted that service.
#   $2 = was_active ("1"/"0", optional, defaults to "1")
explain_system_service() {
    service_bin=$(existing_system_unit_binary)
    case "$service_bin" in
        /*/freenet) ;;
        # No unit where `freenet service install` writes it (a distribution
        # package's, say), or a hand-written one that runs something else.
        *) service_bin="" ;;
    esac
    echo ""
    if [ "${2:-1}" = "1" ]; then
        service_verb=restart
        info "Your existing Freenet system service was not restarted, so it still runs"
        info "the version it was started with."
    else
        service_verb=start
        info "Your existing Freenet system service was not running, and was not started."
    fi
    if is_same_binary "$service_bin" "$1"; then
        echo "To switch it to the version just installed, run:"
        echo "  $(root_cmd) systemctl $service_verb freenet"
    elif [ -n "$service_bin" ]; then
        service_user=$(existing_system_unit_user)
        warn "It runs '$service_bin', which this run did NOT update."
        warn "To update it, run this as '${service_user:-root}':"
        warn "  curl -fsSL https://freenet.org/install.sh | FREENET_INSTALL_DIR=$(shell_word "$(dirname "$service_bin")") sh"
    else
        warn "The installer could not tell which binary it runs. If that is"
        warn "'$1', switch it to the new version with:"
        warn "  $(root_cmd) systemctl $service_verb freenet"
    fi
    echo ""
}

# True if systemd is the running init system AND systemctl is available.
#   $1 = filesystem root (optional; tests pass a fake tree)
# `/run/systemd/system` is the marker sd_booted(3) checks: it exists only when
# systemd booted the machine. systemctl alone is not enough - a container, or a
# Devuan box with the package installed, can have it without systemd as PID 1.
# Without both of these the installer does not run `freenet service install`:
# on Linux it supports systemd, and runit and OpenRC through a separate
# root-only path that warn_no_systemd points to (#5125).
systemd_running() {
    has_cmd systemctl && [ -d "${1:-}/run/systemd/system" ]
}

# Best-effort name of the running init system, shown to the user when systemd
# is missing so the message (and any bug report) says what they actually run.
#   $1 = filesystem root (optional; tests pass a fake tree)
# Echoes systemd, runit, openrc, s6, dinit, sysvinit, or unknown. Only paths
# are probed, never commands, so nothing here can print to stdout except the
# answer. Only runtime markers under /run count for runit, OpenRC, s6 and
# dinit: their /etc directories also exist where the package is merely
# installed (Debian, Devuan, Artix). OpenRC (Alpine, Gentoo, Devuan's option) can sit on
# top of a sysvinit-style /etc/inittab, so inittab is the last guess.
detect_init_system() {
    r=${1:-}
    if [ -d "$r/run/systemd/system" ]; then
        echo "systemd"
    elif [ -d "$r/run/runit" ]; then
        echo "runit"
    elif [ -d "$r/run/openrc" ]; then
        echo "openrc"
    elif [ -d "$r/run/s6-rc" ] || [ -d "$r/run/s6" ]; then
        echo "s6"
    elif [ -e "$r/run/dinitctl" ]; then
        echo "dinit"
    elif [ -f "$r/etc/inittab" ]; then
        echo "sysvinit"
    else
        echo "unknown"
    fi
}

# True if `freenet service install --system` already wrote a runit service
# (Void and Debian keep it in /etc/sv, Artix in /etc/runit/sv).
#   $1 = filesystem root (optional; tests pass a fake tree)
has_runit_service() {
    [ -f "${1:-}/etc/sv/freenet/run" ] || [ -f "${1:-}/etc/runit/sv/freenet/run" ]
}

# True if `freenet service install --system` already wrote an OpenRC service.
# Checks our supervisor helper or our marker line in /etc/init.d/freenet so a
# foreign /etc/init.d/freenet is not mistaken for ours.
#   $1 = filesystem root (optional; tests pass a fake tree)
has_openrc_service() {
    [ -f "${1:-}/etc/freenet/openrc-supervisor" ] ||
        { [ -f "${1:-}/etc/init.d/freenet" ] &&
            grep -q '^# Managed by freenet service install$' "${1:-}/etc/init.d/freenet" 2>/dev/null; }
}

# The command that runs another as root here: the one this run used, if any.
# Alpine ships doas, not sudo.
root_cmd() {
    if [ "$root_via" = "doas" ] || { ! has_cmd sudo && has_cmd doas; }; then echo doas; else echo sudo; fi
}

# Explain, on a Linux host without systemd, why no service was set up and how
# to keep the node running and updating (#5125). On runit and OpenRC that is
# `sudo freenet service install --system`, which writes the host's service; the
# installer does not run it itself because it needs root and must run the node
# as the invoking user. The full binary path is printed because sudo's PATH
# usually lacks ~/.local/bin. Every other init system gets the loop below.
# After `curl ... | sudo sh` none of that works if the user who ran sudo cannot run
# this binary, and a service that is already there runs another one. As root, no
# `service install` command is printed either, as in warn_unsupervised.
#   $1 = installed binary, $2 = detected init system (detect_init_system)
# The printed loop follows the same contract as the systemd unit and
# nix/freenet-node.sh: FREENET_SUPERVISED=1 tells the node a supervisor will
# apply its update (#4580); exit 0 or 43 (another node already holds the port)
# stops without updating, as the unit's ExecStopPost skips them. Exit 47 (a
# non-Freenet process holds the client API port) checks for a newer release
# and stops unless one was installed: a release can cause a 47 itself
# (#6842), and a loop that stopped at once left the node on that release for
# good. That update gets FREENET_POST_STOP_EXIT_CODE set but empty: with 47
# in it the updater skips the check, and an empty one still marks the run as
# the supervisor's, so an auto-update opt-out (#6664) recorded by an earlier
# start that held the port still applies. The
# runit and OpenRC scripts do the same at their give-up cap; the systemd unit and
# the other wrappers still never update on 47. The node catches TERM and INT
# and exits 0, so `kill <pid>` ends the loop too. Any other exit, including
# a signal the node does not catch (KILL gives 137), runs `freenet update` with the stop status in FREENET_POST_STOP_EXIT_CODE so
# crash-loop rollback still works. Ctrl-C at the terminal ends the whole loop.
# Unlike the unit it has no growing restart delay or start limit: it is a
# stopgap for s6, dinit, sysvinit and the rest until #5125 adds service support
# for them. It is meant for a terminal multiplexer, not a runit/s6/OpenRC
# service: those signal the shell running the loop, not the node, so stopping
# the service would orphan the node.
# printf, not echo, for lines carrying the path: dash's echo expands
# backslashes.
warn_no_systemd() {
    cmd=$(freenet_cmd "$1")
    echo ""
    if sudo_user_lacks -x "$1"; then
        warn "This run used $root_via, so it put Freenet where '$SUDO_USER' cannot run it, and"
        warn "set up or updated no service."
        explain_rerun_without_root
        return 0
    fi
    case "$2" in
        systemd)
            # systemd is booted but systemctl is not on PATH (a restricted
            # PATH under sudo or cron). Supported; only the PATH is wrong.
            warn "systemd is running but 'systemctl' was not found on PATH, so the"
            warn "Freenet service could not be set up. Re-run the installer from a"
            warn "normal login shell to get an auto-updating service."
            warn "Until then Freenet is installed but NOT running under a service"
            warn "manager. A node started by hand exits when a new release is out"
            warn "and does not restart on its own."
            ;;
        runit)
            if has_runit_service ""; then
                # An upgrade: the service already runs the binary just
                # replaced, but the running node is still the old version.
                # The service is system-wide, so the closing hints must say
                # uninstalling needs sudo (print_closing_hints).
                installed_service_mode=system
                echo "The Freenet runit service is installed. To run the new version now:"
                printf '  %s %s service restart\n' "$(root_cmd)" "$(shell_word "$1")"
                echo ""
                return 0
            fi
            warn "This system uses runit, not systemd, so the installer did not set up"
            warn "a service. Freenet is installed but NOT running under a service"
            warn "manager. A node started by hand exits when a new release is out"
            warn "and does not restart on its own."
            echo ""
            if is_root; then
                explain_rerun_without_root
                return 0
            fi
            echo "To run Freenet as a runit service that restarts and updates it, run:"
            printf '  %s %s service install --system\n' "$(root_cmd)" "$(shell_word "$1")"
            echo ""
            return 0
            ;;
        openrc)
            if has_openrc_service ""; then
                installed_service_mode=system
                echo "The Freenet OpenRC service is installed. To run the new version now:"
                printf '  %s %s service restart\n' "$(root_cmd)" "$(shell_word "$1")"
                echo ""
                return 0
            fi
            warn "This system uses OpenRC, not systemd, so the installer did not set up"
            warn "a service. Freenet is installed but NOT running under a service"
            warn "manager. A node started by hand exits when a new release is out"
            warn "and does not restart on its own."
            echo ""
            if is_root; then
                explain_rerun_without_root
                return 0
            fi
            echo "To run Freenet as an OpenRC service that restarts and updates it, run:"
            printf '  %s %s service install --system\n' "$(root_cmd)" "$(shell_word "$1")"
            echo ""
            return 0
            ;;
        unknown)
            warn "This system does not use systemd, and the installer could not tell"
            warn "which init system it uses."
            ;;
        *)
            warn "This system does not use systemd (init system looks like: $2)."
            ;;
    esac
    if [ "$2" != "systemd" ]; then
        warn "Freenet's service setup supports systemd, runit and OpenRC on Linux, so"
        warn "Freenet is installed but NOT running under a service manager. A node"
        warn "started by hand exits when a new release is out and does not restart"
        warn "on its own."
    fi
    echo ""
    echo "To keep it running and updating, run this loop (sh/bash syntax) in a"
    echo "terminal that stays open, such as a tmux or screen session (not as an"
    echo "init script: stopping that would stop the loop but leave the node running):"
    echo "  while :; do"
    printf '    FREENET_SUPERVISED=1 %s network; s=$?\n' "$cmd"
    # shellcheck disable=SC2016  # $s is for the user's shell, not ours
    echo '    case $s in'
    echo '      0|43) break ;;'
    printf '      47) FREENET_POST_STOP_EXIT_CODE= %s update --quiet || break ;;\n' "$cmd"
    # shellcheck disable=SC2016  # $s is for the user's shell, not ours
    printf '      *) FREENET_POST_STOP_EXIT_CODE=$s %s update --quiet ;;\n' "$cmd"
    echo '    esac'
    echo "    sleep 10"
    echo "  done"
    echo "Start the loop again after a reboot; nothing restarts it for you."
    echo ""
    if [ "$2" != "systemd" ]; then
        echo "Service support for init systems other than systemd is tracked at:"
        echo "  https://github.com/freenet/freenet-core/issues/5125"
        echo ""
    fi
}

# True if the Linux systemd freenet service ("system" or "user") is active.
linux_service_is_active() {
    has_cmd systemctl || return 1
    if [ "$1" = "system" ]; then
        systemctl is-active --quiet freenet 2>/dev/null
    else
        systemctl --user is-active --quiet freenet 2>/dev/null
    fi
}

# Decide whether to start, restart, or leave stopped a Linux systemd service
# after `service install` succeeds. Pure function so it is unit-testable. An
# active service is restarted even without an existing unit (its file was deleted
# while it ran, say): `start` would do nothing to it.
#   $1 = had_existing_unit ("1"/"0")
#   $2 = was_active        ("1"/"0")
# Echoes "start", "restart", or "none".
decide_linux_service_start_action() {
    if [ "$2" = "1" ]; then
        echo "restart"
    elif [ "$1" != "1" ]; then
        echo "start"
    else
        echo "none"
    fi
}

# Register the freenet:// URL handler for the desktop user after a --system
# service install (user service install already registers it inside the binary).
# Skips silently on headless servers without xdg-open and honors any prior
# `freenet service url-handler unregister` opt-out, including when running
# against pre-#6714 binaries that predate `--respect-opt-out`. Never fails the install.
register_linux_url_handler() {
    bin=$1
    has_cmd xdg-open || return 0
    if is_root; then
        if [ -z "${SUDO_USER:-}" ] || { [ "$root_via" = "sudo" ] && ! has_cmd sudo; }; then
            return 0
        fi
        if reg_out=$(as_sudo_user "$bin" service url-handler register --respect-opt-out 2>&1); then
            if [ -n "$reg_out" ]; then
                printf '%s\n' "$reg_out"
            fi
        else
            case "$reg_out" in
                *"unexpected argument"*)
                    # Older binary without --respect-opt-out: check opt-out markers
                    # in SUDO_USER's home before registering.
                    # shellcheck disable=SC2016  # expanded by that user's shell
                    if ! as_sudo_user sh -c '[ -f "$HOME/.local/share/freenet/.url-handler-opt-out" ] || { [ -n "${XDG_DATA_HOME:-}" ] && [ -f "$XDG_DATA_HOME/freenet/.url-handler-opt-out" ]; }' 2>/dev/null; then
                        as_sudo_user "$bin" service url-handler register || true
                    fi
                    ;;
                *"unrecognized subcommand"*)
                    ;;
                *)
                    ;;
            esac
        fi
    else
        if reg_out=$("$bin" service url-handler register --respect-opt-out 2>&1); then
            if [ -n "$reg_out" ]; then
                printf '%s\n' "$reg_out"
            fi
        else
            case "$reg_out" in
                *"unexpected argument"*)
                    if [ ! -f "${HOME:-}/.local/share/freenet/.url-handler-opt-out" ] \
                        && { [ -z "${XDG_DATA_HOME:-}" ] || [ ! -f "$XDG_DATA_HOME/freenet/.url-handler-opt-out" ]; }; then
                        "$bin" service url-handler register || true
                    fi
                    ;;
                *"unrecognized subcommand"*)
                    ;;
                *)
                    ;;
            esac
        fi
    fi
}

# Closing instructions printed at the end of every install, for the install
# dir $1; $2 is "1" when a service started the node; $3 is "1" when
# how to run Freenet was already printed or a system service is already running
# the node (see loop_hint_shown); $4 is "system" when a system service was
# installed, so uninstalling needs sudo. The first lines say whether the service
# started Freenet and where the dashboard is, then the PATH fix (if needed), then
# how to uninstall. After `curl ... | sudo sh` the user who ran sudo may be unable
# to run this binary: then no command to run it and no PATH fix. If that user cannot
# run or delete it, say how to remove just this copy with sudo (uninstall.sh without
# sudo would remove that user's own install), or the service that runs it.
# No command line carries a trailing
# `# ...` comment, so a pasted line runs as is (zsh does not treat `#` as a
# comment in an interactive shell unless `interactivecomments` is set).
print_closing_hints() {
    freenet_bin=$(freenet_cmd "$1/freenet")
    as_root=$(root_cmd)
    cannot_run=0
    if sudo_user_lacks -x "$1/freenet"; then
        cannot_run=1
    fi
    needs_sudo=$cannot_run
    if sudo_user_lacks -w "$1"; then
        needs_sudo=1
    fi
    # printf, not echo: dash's echo would expand backslashes in the path.
    echo ""
    if [ "${2:-0}" = "1" ]; then
        success "Freenet service started. Open http://127.0.0.1:7509/ to see your dashboard."
        echo "  (The dashboard can take a few seconds to come up.)"
    elif [ "${3:-0}" = "1" ] || [ "$cannot_run" = "1" ]; then
        # The advice just printed (a restart loop, or how to restart the macOS
        # agent) would be contradicted by a bare `freenet network` (#5125).
        # Beside a running system service it would start a second node.
        echo "Once running, open http://127.0.0.1:7509/ to view your Freenet dashboard."
    else
        echo "To run Freenet manually instead:"
        printf '  %s network\n' "$freenet_bin"
        echo ""
        echo "Once running, open http://127.0.0.1:7509/ to view your Freenet dashboard."
    fi
    echo ""
    if [ "$cannot_run" = "0" ] && ! check_path "$1"; then
        print_path_instructions "$1"
    fi
    if [ "${4:-}" = "system" ] || {
        [ "$needs_sudo" = "1" ] && is_same_binary "$(existing_system_unit_binary)" "$1/freenet"
    }; then
        # A system service: without sudo, `freenet uninstall` fails with
        # "Permission denied". Always the full path, even when `freenet` is on
        # the user's PATH: sudo's secure_path typically excludes the install
        # dir, so a bare `sudo freenet` fails with "command not found".
        echo "Freenet is installed as a system service, so uninstalling it needs $as_root."
        echo "To uninstall Freenet completely, run:"
        printf '  %s %s uninstall\n' "$as_root" "$(shell_word "$1/freenet")"
        return
    fi
    if [ "$needs_sudo" = "1" ]; then
        printf '%s\n' "This run used $root_via, so '$SUDO_USER' cannot uninstall this copy of Freenet"
        echo "without it. To remove this copy, run:"
        printf '  %s rm %s %s\n' "$as_root" "$(shell_word "$1/freenet")" "$(shell_word "$1/fdev")"
        return
    fi
    echo "To uninstall Freenet completely, run:"
    printf '  %s uninstall\n' "$freenet_bin"
    echo "If that does not work, use:"
    echo "  curl -fsSL https://freenet.org/uninstall.sh | sh"
    echo ""
    echo "Do NOT prefix these commands with '$as_root'. This installer placed Freenet"
    printf '%s\n' "under $1, which is typically not on $as_root's PATH, and under $as_root"
    echo "it would act on root's files instead of yours. Only use $as_root if you"
    echo "originally installed with 'freenet service install --system'."
}

# Install a supervised service for the freenet binary "$1", choosing system vs
# user (Linux) and falling back to an unsupervised install with a loud warning
# only as a last resort.
#   $1 = bin
#   $2 = interactive ("1"/"0")
#   $3 = system_was_active ("1"/"0", optional, defaults to "0")
#   $4 = user_was_active   ("1"/"0", optional, defaults to "0")
save_telemetry_preference() {
    bin=$1
    enabled=$2
    if is_root && [ -n "${SUDO_USER:-}" ]; then
        as_sudo_user "$bin" set-telemetry-preference --enabled="$enabled"
    else
        "$bin" set-telemetry-preference --enabled="$enabled"
    fi
}

telemetry_already_prompted() {
    bin=$1
    if is_root && [ -n "${SUDO_USER:-}" ]; then
        as_sudo_user "$bin" set-telemetry-preference --check-prompted >/dev/null 2>&1
    else
        "$bin" set-telemetry-preference --check-prompted >/dev/null 2>&1
    fi
}

# Configure opt-in telemetry before starting the service (#6516).
#   $1 = bin
#   $2 = answer_src ("tty", "stdin", or "")
#   $3 = has_tty ("1" if interactive terminal or /dev/tty is available, "0" otherwise)
# Only prompts when has_tty=1 so piped automation such as
# `printf 'n\n' | sh install.sh` still feeds its answer to the service prompt.
configure_telemetry() {
    bin=$1
    src=$2
    tty_ok=${3:-0}

    if [ -n "${FREENET_TELEMETRY_ENABLED:-}" ]; then
        case "$FREENET_TELEMETRY_ENABLED" in
            true|TRUE|1|yes|YES)
                if save_telemetry_preference "$bin" true; then
                    info "Telemetry enabled (FREENET_TELEMETRY_ENABLED=$FREENET_TELEMETRY_ENABLED)."
                else
                    warn "Could not save telemetry preference; you can set it in the node dashboard or config.toml."
                fi
                ;;
            *)
                if save_telemetry_preference "$bin" false; then
                    info "Telemetry kept off (FREENET_TELEMETRY_ENABLED=$FREENET_TELEMETRY_ENABLED)."
                else
                    warn "Could not save telemetry preference; you can set it in the node dashboard or config.toml."
                fi
                ;;
        esac
        return
    fi

    if [ -z "$src" ] || [ "$tty_ok" != "1" ]; then
        info "Telemetry is off by default. You can turn it on anytime in the node dashboard or config.toml."
        return
    fi

    # The answer could not be saved. Whoever re-runs the installer as advised (see
    # explain_rerun_without_root) is asked then.
    if sudo_user_lacks -x "$bin"; then
        return
    fi

    if telemetry_already_prompted "$bin"; then
        return
    fi

    echo ""
    echo "Freenet can send node telemetry to the public dashboard at https://telemetry.freenet.org to help improve the network."
    echo "This includes your node's public IP address and port, public key, peer connections, contract keys, OS/architecture, version, and operation timings. Contract content is never sent."
    printf "Share node telemetry? [y/N] "
    tel_response=""
    if [ "$src" = "tty" ]; then
        read -r tel_response </dev/tty || tel_response=""
    else
        read -r tel_response || tel_response=""
    fi
    case "$tel_response" in
        [yY]|[yY][eE][sS])
            if save_telemetry_preference "$bin" true; then
                info "Telemetry enabled. You can change this anytime in the node dashboard or config.toml."
            else
                warn "Could not save telemetry preference; you can enable it in the node dashboard or config.toml."
            fi
            ;;
        *)
            if save_telemetry_preference "$bin" false; then
                info "Telemetry kept off. You can turn it on anytime in the node dashboard or config.toml."
            else
                warn "Could not save telemetry preference; telemetry remains off by default."
            fi
            ;;
    esac
}

setup_service() {
    bin=$1
    interactive=$2
    system_was_active=${3:-0}
    user_was_active=${4:-0}

    if [ "$os" = "macos" ]; then
        # launchd user agent; no system/lingering distinction on macOS.
        info "Setting up the Freenet service (launchd user agent)..."
        if "$bin" service install; then
            if ! restart_loaded_macos_agent "$bin"; then
                success "Service installed. Start it with: $(freenet_cmd "$bin") service start"
            fi
        else
            warn "Service installation failed."
            warn_unsupervised "$bin"
        fi
        return
    fi

    # Linux. `main` already checks this before offering a service; checking
    # again here keeps every caller from running a `service install` that can
    # only fail without systemd (#5125).
    if ! systemd_running ""; then
        warn_no_systemd "$bin" "$(detect_init_system "")"
        return
    fi

    note_existing_units

    action=$(resolve_service_action "$interactive" "$(dirname "$bin")")

    # The existing-system-unit early return in resolve_service_action keeps the
    # system service, which is right (a second unit would orphan the first's
    # data) but leaves half of #4924 unfixed for precisely the users who
    # reported it: the relabel below fixes their 203/EXEC, the init_t AVCs need
    # the user-service routing that early return skips. Say so rather than
    # leaving them with silence and a service that still gets denied.
    if [ "$action" = "system" ] && has_system_unit \
        && selinux_active && is_user_local_dir "$(dirname "$bin")"; then
        warn "SELinux is enabled and Freenet is installed under your home"
        warn "directory, but an existing SYSTEM service was found and is kept."
        warn "A system service running a home-directory binary inherits init_t"
        warn "and can be denied by SELinux (see issue #4924)."
        warn "To switch to a user service:"
        warn "    $(root_cmd) $(shell_word "$bin") service uninstall --system"
        warn "    then re-run this installer"
    fi

    case "$action" in
        system)
            # Refresh guard: an existing system unit is re-templated using the
            # user the refresh runs as. Refreshing it as a DIFFERENT user would
            # silently re-point the service (User=/home/log/ExecStart) and
            # orphan the original node. Skip the refresh in that case.
            if has_system_unit; then
                refresh_user="${SUDO_USER:-$(id -un 2>/dev/null)}"
                existing_user=$(existing_system_unit_user)
                if [ "$(should_refresh_system_unit "$existing_user" "$refresh_user")" = "skip" ]; then
                    warn "An existing system service runs as user '$existing_user'."
                    warn "Not refreshing it as '$refresh_user' - that would re-point the"
                    warn "service and orphan the original node's data/identity."
                    # Whether a restart is enough depends on WHERE this run put
                    # the new binary: by default under '$refresh_user's home,
                    # while the unit still runs '$existing_user's binary.
                    explain_system_service "$bin" "$system_was_active"
                    return
                fi
            fi

            if is_root; then
                # `curl ... | sudo sh` sets SUDO_USER, which the binary uses as
                # the non-root service user; a pure-root login has no such user
                # (root running sudo has SUDO_USER=root) and the binary refuses
                # to run the node as root.
                if [ "${SUDO_USER:-root}" = "root" ]; then
                    # Name the curl command, not a local file: someone who ran
                    # `curl ... | sh` has no install.sh on disk.
                    warn "Running as root, not through sudo or doas from a user: the service must"
                    warn "run as a non-root user. Log in as that user (for example"
                    warn "with 'su - <user>') and re-run the installer there:"
                    warn "  curl -fsSL https://freenet.org/install.sh | sh"
                    # Both `service install` commands fail from a root login
                    # with no other SUDO_USER, so print only the warning.
                    warn_unsupervised "$bin" warn-only
                    return
                fi
                # The system unit runs as $SUDO_USER and points ExecStart at
                # $bin. With `curl | sudo sh`, HOME is usually /root, so $bin
                # lands under /root/.local/bin which $SUDO_USER cannot traverse:
                # the unit would install but fail to start. Verify the service
                # user can actually execute the binary before creating a unit
                # that points at it. (As root, `sudo -u` needs no password.)
                if sudo_user_lacks -x "$bin"; then
                    warn "The installed binary at '$bin' is not accessible to user"
                    warn "'$SUDO_USER' (it looks like it was installed under root's"
                    warn "home). A system service pointing there would fail to start."
                    warn "Re-run the installer as '$SUDO_USER' WITHOUT $root_via:"
                    warn "  curl -fsSL https://freenet.org/install.sh | sh"
                    # A `sudo ... service install --system` here would create
                    # the unit that cannot start, so print only the warning.
                    warn_unsupervised "$bin" warn-only
                    return
                fi
                # Executing the binary is not enough: the auto-update path
                # (ExecStopPost -> `freenet update`, run as $SUDO_USER) REPLACES
                # the binary in place. replace_binary writes a temp file in the
                # binary's directory and renames it over the binary, so it needs
                # WRITE permission on that DIRECTORY (rename/unlink are governed
                # by directory perms, not the file's own mode/owner). A
                # root-owned install dir the service user can read+execute but
                # not write (e.g. FREENET_INSTALL_DIR=/usr/local/bin under
                # `curl | sudo sh`) passes the exec check above yet would fail
                # EVERY auto-update -- the exact silent "stops updating" failure
                # this installer exists to prevent. Refuse to set up a service
                # that cannot update itself.
                bindir=$(dirname "$bin")
                if sudo_user_lacks -w "$bindir"; then
                    warn "The install directory '$bindir' is not writable by the"
                    warn "service user '$SUDO_USER', so the node could not replace its"
                    warn "own binary when auto-updating (it would silently stop"
                    warn "updating). Install to a user-writable location instead -"
                    warn "e.g. re-run as '$SUDO_USER' WITHOUT $root_via (which defaults"
                    warn "to a writable directory under their home):"
                    warn "  curl -fsSL https://freenet.org/install.sh | sh"
                    # A `sudo ... service install --system` here would create
                    # the unit that cannot update, so print only the warning.
                    warn_unsupervised "$bin" warn-only
                    return
                fi
                info "Setting up a system service (running as '$SUDO_USER')..."
                if "$bin" service install --system; then
                    register_linux_url_handler "$bin"
                    start_action=$(decide_linux_service_start_action "$had_system_unit" "$system_was_active")
                    apply_linux_service_start "system" "$bin" "$start_action"
                else
                    warn "System service installation failed."
                    warn_unsupervised "$bin"
                fi
                return
            fi
            info "Setting up a system service (requires sudo)..."
            if sudo -- "$bin" service install --system; then
                register_linux_url_handler "$bin"
                start_action=$(decide_linux_service_start_action "$had_system_unit" "$system_was_active")
                apply_linux_service_start "system" "$bin" "$start_action"
            elif [ "$had_system_unit" = "1" ]; then
                # We picked "system" to REFRESH an existing system unit, but the
                # sudo refresh failed (e.g. no passwordless sudo in a scripted
                # rerun). Do NOT fall back to a user service - that would leave
                # BOTH a system and a user service installed (the duplicate the
                # existing-install routing exists to prevent). The unit is as it
                # was, so it may not run the binary this run installed.
                installed_service_mode=system
                warn "Could not refresh the existing system service (needs $(root_cmd))."
                warn "To refresh it so that it runs '$bin', run:"
                warn "  $(root_cmd) $(shell_word "$bin") service install --system"
                if [ "$system_was_active" = "1" ]; then
                    warn "  $(root_cmd) systemctl restart freenet"
                fi
                echo ""
                warn "Or leave its unit as it is:"
                explain_system_service "$bin" "$system_was_active"
            else
                warn "System service install via sudo failed; falling back to a user service."
                if "$bin" service install; then
                    start_action=$(decide_linux_service_start_action "$had_user_unit" "$user_was_active")
                    apply_linux_service_start "user" "$bin" "$start_action"
                else
                    warn "User service installation failed."
                    warn_unsupervised "$bin"
                fi
            fi
            ;;
        user)
            info "Setting up a user service (with lingering, so it runs when logged out)..."
            if "$bin" service install; then
                start_action=$(decide_linux_service_start_action "$had_user_unit" "$user_was_active")
                apply_linux_service_start "user" "$bin" "$start_action"
            else
                warn "User service installation failed."
                warn_unsupervised "$bin"
            fi
            ;;
        keep)
            explain_other_system_unit "$(other_system_unit)" "$system_was_active"
            ;;
        sudo-user)
            explain_sudo_user_unit
            ;;
        *)
            # Unreachable by construction — but a `case` with no default arm
            # fails SILENTLY, installing no service and saying nothing, which is
            # the one outcome this installer must never produce. If a helper
            # inside resolve_service_action ever leaks a line to stdout, the
            # captured value stops matching and we land here. Say so and fall
            # back to the loud unsupervised warning.
            warn "Could not determine the service type (got: '$action')."
            warn_unsupervised "$bin"
            ;;
    esac
}

# Print the post-install success blurb when the service is installed but not started.
#   $1 = "system" or "user"
#   $2 = absolute path to the installed freenet binary
#   $3 = action verb ("start" or "restart", optional, defaults to "start")
# The system start command uses the ABSOLUTE binary path: it runs under sudo,
# whose secure_path typically excludes ~/.local/bin, so a bare `sudo freenet`
# would fail with "command not found".
print_service_success() {
    bin=$2
    verb=${3:-start}
    if [ "$verb" = "restart" ]; then
        verb_cap="Restart"
    else
        verb_cap="Start"
    fi
    echo ""
    if [ "$1" = "system" ]; then
        success "System service installed! $verb_cap it with: $(root_cmd) $(shell_word "$bin") service $verb --system"
        echo "  (equivalently: $(root_cmd) systemctl $verb freenet)"
    else
        success "Service installed! $verb_cap it with: $(freenet_cmd "$bin") service $verb"
    fi
}

# Print the post-install success blurb when the service is running.
#   $1 = "system" or "user"
#   $2 = "start" or "restart"
print_service_running() {
    svc_mode=$1
    start_action=$2
    echo ""
    if [ "$svc_mode" = "system" ]; then
        if [ "$start_action" = "restart" ]; then
            success "System service restarted!"
        else
            success "System service installed and started!"
        fi
    else
        if [ "$start_action" = "restart" ]; then
            success "Service restarted!"
        else
            success "Service installed and started!"
        fi
    fi
    # Read by print_closing_hints, which leads with "Freenet service started".
    freenet_running=1
}

# Start or restart the Linux systemd service after `service install` succeeds,
# falling back to manual start/restart instructions if systemd cannot start the
# unit (e.g. inside a container without PID 1 systemd). Never fails the install.
#   $1 = "system" or "user"
#   $2 = absolute path to the installed freenet binary
#   $3 = start action ("start", "restart", or "none")
apply_linux_service_start() {
    svc_mode=$1
    bin=$2
    start_action=$3
    # Read by main's print_closing_hints call: a system service needs
    # `sudo <full path> uninstall`. Set before any start attempt, because the
    # unit is installed whether or not the start below succeeds.
    installed_service_mode=$svc_mode

    if [ "$start_action" = "none" ]; then
        print_service_success "$svc_mode" "$bin" "start"
        return 0
    fi

    if [ "$start_action" = "restart" ]; then
        verb="Restarting"
    else
        verb="Starting"
    fi

    if [ "$svc_mode" = "system" ]; then
        info "$verb Freenet system service..."
        if is_root; then
            if "$bin" service "$start_action" --system; then
                print_service_running "system" "$start_action"
                return 0
            fi
        else
            if sudo -- "$bin" service "$start_action" --system; then
                print_service_running "system" "$start_action"
                return 0
            fi
        fi
        warn "Could not $start_action the system service automatically."
        print_service_success "system" "$bin" "$start_action"
    else
        info "$verb Freenet user service..."
        if "$bin" service "$start_action"; then
            print_service_running "user" "$start_action"
            return 0
        fi
        warn "Could not $start_action the user service automatically."
        print_service_success "user" "$bin" "$start_action"
    fi
}

# Start the user service that main() stopped to replace the binary. Prints only
# on failure; returns non-zero then.
start_stopped_user_service() {
    start_rc=0
    systemctl --user start freenet || start_rc=$?
    # Cleared only now, so that a signal which interrupts the start leaves the
    # exit trap to do it, but a start that failed is not repeated.
    user_service_stopped=0
    if [ "$start_rc" -ne 0 ]; then
        warn "The installer stopped your Freenet user service and could not start it again."
        warn "Start it with: systemctl --user start freenet"
    fi
    return "$start_rc"
}

# Put back the user service this run stopped, when no other service took over.
keep_existing_user_service() {
    echo ""
    info "Keeping your existing Freenet user service and starting it again..."
    if start_stopped_user_service; then
        print_service_running "user" "restart"
    fi
}

# On macOS, make a launchd agent that is already loaded run the new binary "$1".
# Returns non-zero, printing nothing, when no agent is loaded. Otherwise returns 0
# even if the restart failed, having said what to do: that must not fail the
# install. main() leaves the agent running while it replaces the binary, because
# the agent exits 0 when stopped and launchd does not restart it after that.
restart_loaded_macos_agent() {
    [ "${os:-}" = "macos" ] || return 1
    agent_domain="gui/$(id -u)"
    if ! launchctl print "$agent_domain/org.freenet.node" >/dev/null 2>&1; then
        # Where an agent loaded over SSH can end up.
        agent_domain="user/$(id -u)"
        launchctl print "$agent_domain/org.freenet.node" >/dev/null 2>&1 || return 1
    fi
    echo ""
    if [ "${agent_domain%%/*}" = "gui" ] \
        && [ -f "${HOME:-}/Library/LaunchAgents/org.freenet.node.plist" ]; then
        info "Restarting your existing Freenet service on the new version..."
        # `restart`, not `start`: `start` does nothing to a loaded agent.
        if "$1" service restart; then
            print_service_running "user" "restart"
            return 0
        fi
        warn "Could not restart the Freenet service. Restart it with:"
        printf '  %s service restart\n' "$(freenet_cmd "$1")"
        loop_hint_shown=1
        return 0
    fi
    # `service restart` unloads the agent, then loads it from its plist into the
    # desktop session. Without either of those it would leave the node down.
    warn "Your existing Freenet service still runs the old version. Restart it with:"
    printf '  launchctl kickstart -k %s/org.freenet.node\n' "$agent_domain"
    loop_hint_shown=1
}

# Cleanup for every way out of main(), run by its EXIT and signal traps. If the
# script ends after stopping the user service and before starting it again, start
# it here. The shell keeps the original exit status.
main_exit_trap() {
    # Closing a terminal sends HUP twice, and people press Ctrl-C twice. A
    # second signal must not cut this short; systemctl inherits the setting.
    trap '' HUP INT PIPE TERM
    # Nor may a failure here skip the rest or replace the exit status.
    set +e
    rm -rf "$tmp_dir"
    if [ "$user_service_stopped" = "1" ] && start_stopped_user_service; then
        # Not print_service_running: the new binary may be what failed.
        warn "This installer stops your Freenet user service while it replaces the"
        warn "binary, and has now asked systemd to start it again. Check it with:"
        warn "  systemctl --user status freenet"
    fi
}

# Main installation logic
main() {
    info "Freenet Installer"
    echo ""
    note_doas_user

    # Detect platform
    os=$(detect_os)
    arch=$(detect_arch)
    target=$(get_target_triple "$os" "$arch")
    fallback_target=$(get_fallback_target_triple "$os" "$arch")
    using_fallback=false

    info "Detected platform: $os ($arch)"

    # Get and validate version (strips optional leading 'v', enforces strict semver)
    if [ -n "${FREENET_VERSION:-}" ]; then
        version=$(validate_version "$FREENET_VERSION")
        info "Installing specified version: $version"
    else
        info "Fetching latest version..."
        version=$(validate_version "$(get_latest_version)")
        info "Latest version: $version"
    fi

    # Set install directory
    install_dir="${FREENET_INSTALL_DIR:-$HOME/.local/bin}"

    # Create install directory if it doesn't exist
    if [ ! -d "$install_dir" ]; then
        info "Creating directory: $install_dir"
        mkdir -p "$install_dir"
    fi

    # Create temp directory for download
    tmp_dir=$(mktemp -d)
    # Set to 1 while a user service that this run stopped is still down.
    user_service_stopped=0
    trap main_exit_trap EXIT
    # dash skips the EXIT trap when a signal kills it. Clean up here rather than
    # only `exit`: a signal that lands as the EXIT trap begins would end that
    # trap before it did anything.
    trap 'main_exit_trap; exit 129' HUP
    trap 'main_exit_trap; exit 130' INT
    trap 'main_exit_trap; exit 141' PIPE
    trap 'main_exit_trap; exit 143' TERM

    # Download and authenticate checksum manifest before trusting any binary
    info "Downloading checksums..."
    checksums_url="https://github.com/freenet/freenet-core/releases/download/v${version}/SHA256SUMS.txt"
    if ! download "$checksums_url" "$tmp_dir/SHA256SUMS.txt"; then
        error "Failed to download SHA256SUMS.txt for version $version; refusing to install an unverified release."
    fi
    if [ ! -s "$tmp_dir/SHA256SUMS.txt" ]; then
        error "SHA256SUMS.txt is empty for version $version; refusing to install."
    fi

    info "Downloading release signature..."
    sig_url="https://github.com/freenet/freenet-core/releases/download/v${version}/SHA256SUMS.txt.sig"
    # A signature that cannot be downloaded is not a bad signature: the
    # verifier below warns and carries on. Only one that is present and does
    # not verify stops the install.
    if ! try_download "$sig_url" "$tmp_dir/SHA256SUMS.txt.sig"; then
        rm -f "$tmp_dir/SHA256SUMS.txt.sig"
        warn "Could not download SHA256SUMS.txt.sig for version $version."
    fi
    # The OpenSSH signature is used only when OpenSSL >= 3.0 is unavailable.
    # Releases before it was introduced do not publish it; a missing file is
    # handled by verify_manifest_signature.
    sshsig_url="https://github.com/freenet/freenet-core/releases/download/v${version}/SHA256SUMS.txt.sshsig"
    if ! try_download "$sshsig_url" "$tmp_dir/SHA256SUMS.txt.sshsig"; then
        rm -f "$tmp_dir/SHA256SUMS.txt.sshsig"
    fi
    verify_manifest_signature "$tmp_dir/SHA256SUMS.txt" "$tmp_dir/SHA256SUMS.txt.sig" "$tmp_dir/SHA256SUMS.txt.sshsig"

    # Download freenet (try musl first, fall back to gnu for older releases)
    info "Downloading freenet..."
    freenet_archive="freenet-${target}.tar.gz"
    freenet_url="https://github.com/freenet/freenet-core/releases/download/v${version}/${freenet_archive}"

    if ! try_download "$freenet_url" "$tmp_dir/freenet.tar.gz"; then
        # Try fallback target (gnu) for older releases
        if [ -n "$fallback_target" ]; then
            warn "Musl binary not available, trying glibc version..."
            freenet_archive="freenet-${fallback_target}.tar.gz"
            freenet_url="https://github.com/freenet/freenet-core/releases/download/v${version}/${freenet_archive}"
            if ! try_download "$freenet_url" "$tmp_dir/freenet.tar.gz"; then
                error "Failed to download freenet binary for version $version"
            fi
            using_fallback=true
        else
            error "Failed to download freenet binary for version $version"
        fi
    fi

    # Verify freenet checksum (fail closed)
    expected_hash=$(get_expected_checksum "$tmp_dir/SHA256SUMS.txt" "$freenet_archive")
    info "Verifying freenet checksum..."
    verify_checksum "$tmp_dir/freenet.tar.gz" "$expected_hash"

    # Download fdev (use same target as freenet)
    info "Downloading fdev..."
    if [ "$using_fallback" = true ]; then
        fdev_archive="fdev-${fallback_target}.tar.gz"
    else
        fdev_archive="fdev-${target}.tar.gz"
    fi
    fdev_url="https://github.com/freenet/freenet-core/releases/download/v${version}/${fdev_archive}"

    if ! try_download "$fdev_url" "$tmp_dir/fdev.tar.gz"; then
        error "Failed to download fdev binary for version $version"
    fi

    # Verify fdev checksum (fail closed)
    expected_hash=$(get_expected_checksum "$tmp_dir/SHA256SUMS.txt" "$fdev_archive")
    info "Verifying fdev checksum..."
    verify_checksum "$tmp_dir/fdev.tar.gz" "$expected_hash"

    # Warn about glibc compatibility if using fallback
    if [ "$using_fallback" = true ]; then
        warn "Using glibc-linked binary. If you see 'GLIBC_X.XX not found' errors,"
        warn "please upgrade to a newer Freenet version or build from source."
    fi

    # Extract binaries
    info "Extracting binaries..."
    tar -xzf "$tmp_dir/freenet.tar.gz" -C "$tmp_dir"
    tar -xzf "$tmp_dir/fdev.tar.gz" -C "$tmp_dir"

    # Verify extracted binaries exist and report the expected version BEFORE
    # stopping any running service or moving binaries into install_dir.
    if [ ! -f "$tmp_dir/freenet" ]; then
        error "Failed to extract freenet binary from archive"
    fi
    if [ ! -f "$tmp_dir/fdev" ]; then
        error "Failed to extract fdev binary from archive"
    fi
    chmod +x "$tmp_dir/freenet" "$tmp_dir/fdev"
    verify_extracted_version "$tmp_dir/freenet" "$version"

    # Snapshot whether Linux systemd services were already active BEFORE we
    # stop the user service for binary replacement below.
    system_service_was_active=0
    user_service_was_active=0
    had_user_unit="" # not looked yet, see note_existing_units
    if [ "$os" = "linux" ]; then
        if linux_service_is_active "system"; then
            system_service_was_active=1
        fi
        if linux_service_is_active "user"; then
            user_service_was_active=1
        fi
    fi

    # Check if freenet is already installed and running
    if [ -f "$install_dir/freenet" ]; then
        # Check if freenet is running
        if pgrep -x freenet >/dev/null 2>&1; then
            # Not on macOS: see restart_loaded_macos_agent.
            if has_cmd systemctl && systemctl --user is-active freenet >/dev/null 2>&1; then
                warn "Freenet is currently running. Stopping service..."
                # Set before the stop, so an interrupted stop is undone too.
                user_service_stopped=1
                user_service_was_active=1
                systemctl --user stop freenet
            fi
        fi

        # Get current version for comparison
        current_version=$("$install_dir/freenet" --version 2>/dev/null | grep -oE '[0-9]+\.[0-9]+\.[0-9]+' || echo "unknown")
        if [ "$current_version" = "$version" ]; then
            info "Freenet $version is already installed"
        else
            info "Upgrading from $current_version to $version"
        fi
    fi

    # Install binaries (all paths quoted for safety with spaces/special chars)
    info "Installing to $install_dir..."
    mv -- "$tmp_dir/freenet" "$install_dir/freenet"
    mv -- "$tmp_dir/fdev" "$install_dir/fdev"
    chmod +x "$install_dir/freenet" "$install_dir/fdev"

    restore_install_context "$install_dir"

    # Verify the installed binary works
    if ! "$install_dir/freenet" --version >/dev/null 2>&1; then
        error "Installed binary verification failed. The binary may be corrupted or incompatible with your system."
    fi

    success "Freenet $version installed successfully!"
    echo ""
    # Set to 1 by print_service_running when a service started the node.
    freenet_running=0
    # "system" or "user" once setup_service installs a Linux service.
    installed_service_mode=""

    # Set up a supervised service so the node auto-updates, UNLESS the user
    # opted out with FREENET_NO_SERVICE=1. Supervision is the default because
    # an unsupervised node silently stops updating (it exits to update and
    # never restarts on the new version).
    #
    # When the script is piped via `curl ... | sh`, sh reads its own script
    # source from stdin. A plain `read` would consume bytes of script source
    # instead of the user's answer, so we redirect from /dev/tty in that case.
    #
    # We detect "sh is reading the script from stdin" via $0: when sh runs a
    # script file, $0 is the script path; when sh reads its source from stdin,
    # $0 is the shell name itself (e.g. "sh", "bash"). In the script-file case
    # we read from stdin as before, so automation like
    # `printf 'n\n' | sh install.sh` still works. The shell-name allowlist
    # covers shells likely to appear as `curl ... | <shell>`.
    #
    # `{ true </dev/tty; } 2>/dev/null` is used instead of `[ -r /dev/tty ]`:
    # the access check can succeed even when the process has no controlling
    # terminal and the subsequent open(2) fails with ENXIO. Probe by actually
    # opening /dev/tty.
    #
    # `read -r response || response=""` keeps EOF (e.g. Ctrl-D, closed stdin)
    # from aborting the script under `set -eu`.
    # answer_src: where to read y/n answers from ("tty", "stdin", or ""
    # for none). has_tty: whether a real terminal exists, used to decide
    # whether an interactive sudo password prompt is possible.
    answer_src=""
    has_tty=0
    case "${0##*/}" in
        sh|bash|dash|ash|zsh|ksh|mksh|pdksh|yash|busybox|-sh|-bash|-dash|-ash|-zsh|-ksh|-mksh|-yash)
            # `curl | sh` form: the script source is on stdin, so the only
            # place an answer can come from is the controlling terminal.
            if { true </dev/tty; } 2>/dev/null; then
                answer_src="tty"
                has_tty=1
            fi
            ;;
        *)
            # Script ran as a file: stdin carries the answer (a terminal OR
            # a pipe), preserving automation like
            # `printf 'n\n' | sh install.sh`. An empty/EOF read keeps the
            # supervised default.
            answer_src="stdin"
            if [ -t 0 ]; then
                has_tty=1
            fi
            ;;
    esac

    # Ask about node telemetry before starting the service so the first boot
    # picks up the user's choice (#6516). Only prompts on a real TTY so piped
    # stdin like `printf 'n\n' | sh install.sh` still reaches the service prompt.
    configure_telemetry "$install_dir/freenet" "$answer_src" "$has_tty"

    # Set to 1 to leave out the hint to run the node by hand: warn_no_systemd
    # printed a restart loop, restart_loaded_macos_agent printed how to restart
    # the agent, or a system service already runs the node.
    loop_hint_shown=0
    if [ "$os" = "linux" ] && ! systemd_running ""; then
        # Void (runit), Alpine (OpenRC), Devuan (sysvinit) and similar: the
        # installer's service setup is systemd-only, so do not offer a service
        # that can only fail. Say what was detected, and either the runit/OpenRC
        # service command or how to run by hand (#5125).
        # First, so FREENET_NO_SERVICE=1 here also gets this advice rather
        # than warn_unsupervised's `service install` commands, which would fail.
        warn_no_systemd "$install_dir/freenet" "$(detect_init_system "")"
        loop_hint_shown=1
    elif [ "${FREENET_NO_SERVICE:-0}" = "1" ]; then
        info "FREENET_NO_SERVICE is set: not setting up a service."
        warn_unsupervised "$install_dir/freenet"
    else
        echo ""
        decline=0
        if [ -n "$answer_src" ]; then
            # Default is YES (supervision) - note the [Y/n].
            printf "Set up Freenet to run as an auto-updating background service? [Y/n] "
            response=""
            if [ "$answer_src" = "tty" ]; then
                read -r response </dev/tty || response=""
            else
                read -r response || response=""
            fi
            case "$response" in
                [nN]|[nN][oO]) decline=1 ;;
                *) decline=0 ;;
            esac
        else
            info "No interactive terminal detected; setting up supervision by default."
            info "(set FREENET_NO_SERVICE=1 to install without a service)"
        fi

        if [ "$decline" = "1" ]; then
            info "Skipping service installation at your request."
            warn_unsupervised "$install_dir/freenet"
        else
            setup_service "$install_dir/freenet" "$has_tty" "$system_service_was_active" "$user_service_was_active"
            # setup_service normally starts a service itself, or says how when
            # starting the user service fails. If it left a system service
            # stopped or untouched, the node is still down: put the old user
            # service back. Two units are safe, as a second node finds the port
            # taken and exits.
            if [ "$freenet_running" = "1" ] || [ "$installed_service_mode" = "user" ]; then
                user_service_stopped=0
            elif [ "$user_service_stopped" = "1" ]; then
                keep_existing_user_service
            fi
        fi
    fi

    # A system service that was active before this run still is, even where
    # nothing above touched it: no hint to run a second node by hand. If its unit
    # is where the uninstaller looks, uninstalling needs sudo.
    if [ "$system_service_was_active" = "1" ]; then
        loop_hint_shown=1
        if [ -z "$installed_service_mode" ] && has_system_unit; then
            installed_service_mode=system
        fi
    fi
    print_closing_hints "$install_dir" "$freenet_running" "$loop_hint_shown" "$installed_service_mode"
    echo ""
    echo "For more information, visit: https://freenet.org"
}

# Run main function, unless this file is being sourced by the test suite
# (scripts/test-install-sh.sh sets FREENET_INSTALL_SH_LIB=1) purely to load
# the helper functions for unit testing without performing an install.
if [ "${FREENET_INSTALL_SH_LIB:-0}" != "1" ]; then
    main "$@"
fi
