// Shared with build.rs so the build-time check and the encoder cannot drift.
#[path = "../../../build/version_floor.rs"]
mod version_floor;

use crate::config::{MIN_COMPATIBLE_VERSION, PCK_VERSION};
use version_floor::check_floor;

/// New-format marker byte. Old peers see major=0xFF (!=their major) → clean reject.
const NEW_FORMAT_MARKER: u8 = 0xFF;
/// Format version byte in position 7. Old peers see reserved!=0 → clean reject.
const FORMAT_VERSION: u8 = 1;
/// Format byte for a floor in a DIFFERENT major.minor series than the version
/// (e.g. 1.0.0 advertising floor 0.2.N). Emitted only in that case; a floor in
/// the same series is always format 1, byte-identical to earlier releases.
///
/// Layout: `[0xFF, major, minor, patch_hi, patch_lo, f_hi, f_lo, 2]` where
/// `u16::from_be_bytes([f_hi, f_lo])` is `0x8000 | major_back << 14 |
/// floor_minor << 8 | floor_patch` (`major_back` is 0 or 1, `floor_minor` < 64,
/// `floor_patch` < 256; the floor major is `major - major_back`).
///
/// Releases before this one parse bytes 5-6 as `min_patch` in the SENDER's
/// series (format byte is not inspected). The `0x8000` bit makes that value at
/// least 32768, above any real patch, so they see "remote requires a newer
/// version than ours" (whenever the sender's major.minor is at least theirs, which
/// is always the case for a real successor release): a clean handshake reject
/// plus the urgent-update path,
/// never a misparse as compatible.
const FORMAT_CROSS_SERIES: u8 = 2;
const CROSS_FLAG: u16 = 0x8000;

/// Our version in the new 8-byte wire format.
///
/// Layout: `[0xFF, major, minor, patch_hi, patch_lo, min_patch_hi, min_patch_lo, format]`
/// with format=1 when the floor shares the version's major.minor, or format=2
/// (see `FORMAT_CROSS_SERIES`) when it does not.
///
/// Old peers (0.1.152 and earlier) used: `[major, minor, patch_u8, flags(4), reserved=0]`
/// They see byte[0]=0xFF as major mismatch → clean ack_error. No crypto confusion.
pub(super) const PROTOC_VERSION: [u8; 8] = encode_new_format(PCK_VERSION, MIN_COMPATIBLE_VERSION);

/// This build's version tuple, the one [`PROTOC_VERSION`] advertises.
pub(crate) const OWN_VERSION: (u8, u8, u16) = parse_semver(PCK_VERSION);

/// This build's compatibility floor, the one [`PROTOC_VERSION`] advertises.
/// May be in the previous major.minor series (format 2, `FORMAT_CROSS_SERIES`).
pub(crate) const OWN_FLOOR: (u8, u8, u16) = parse_semver(MIN_COMPATIBLE_VERSION);

/// Parsed version info from an 8-byte wire version field.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct VersionInfo {
    pub version: (u8, u8, u16),
    /// None for old-format peers (they don't advertise min_compatible).
    pub min_compatible: Option<(u8, u8, u16)>,
}

impl std::fmt::Display for VersionInfo {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let (maj, min, pat) = self.version;
        write!(f, "{maj}.{min}.{pat}")
    }
}

/// Encode version + min_compatible into the new 8-byte format.
const fn encode_new_format(version: &str, min_compatible: &str) -> [u8; 8] {
    encode_wire(parse_semver(version), parse_semver(min_compatible))
}

/// Encode a version and floor tuple. Format 1 when the floor shares the
/// version's major.minor (byte-identical to releases before the bridge),
/// format 2 otherwise. Panics (at compile time for the constant) if the floor
/// exceeds the version or cannot be represented.
const fn encode_wire(version: (u8, u8, u16), floor: (u8, u8, u16)) -> [u8; 8] {
    let (major, minor, patch) = version;
    let (f_major, f_minor, f_patch) = floor;
    if let Err(why) = check_floor(version, floor) {
        panic!("{}", why);
    }
    if f_major == major && f_minor == minor {
        return [
            NEW_FORMAT_MARKER,
            major,
            minor,
            (patch >> 8) as u8,
            patch as u8,
            (f_patch >> 8) as u8,
            f_patch as u8,
            FORMAT_VERSION,
        ];
    }
    let major_back = major - f_major;
    let packed: u16 = CROSS_FLAG | ((major_back as u16) << 14) | ((f_minor as u16) << 8) | f_patch;
    [
        NEW_FORMAT_MARKER,
        major,
        minor,
        (patch >> 8) as u8,
        patch as u8,
        (packed >> 8) as u8,
        packed as u8,
        FORMAT_CROSS_SERIES,
    ]
}

/// `version` in the new 8-byte format, with this binary's min_compatible,
/// for a simulated node that advertises an older version (see
/// `UdpTransportConfig::advertised_version_override`).
pub(super) fn encode_version(version: (u8, u8, u16)) -> [u8; 8] {
    encode_version_from(PROTOC_VERSION, version)
}

fn encode_version_from(base: [u8; 8], version: (u8, u8, u16)) -> [u8; 8] {
    let floor = parse_version_bytes(&base)
        .min_compatible
        .expect("new-format base always carries a floor");
    encode_wire(version, floor)
}

/// Parse "X.Y.Z" or "X.Y.Z-prerelease" into (major, minor, patch as u16).
const fn parse_semver(version: &str) -> (u8, u8, u16) {
    let mut major = 0u8;
    let mut minor = 0u8;
    let mut patch = 0u16;
    let mut state = 0u8; // 0: major, 1: minor, 2: patch

    let bytes = version.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        let c = bytes[i];
        if c == b'.' {
            state += 1;
        } else if c >= b'0' && c <= b'9' {
            let digit = (c - b'0') as u16;
            match state {
                0 => major = (major as u16 * 10 + digit) as u8,
                1 => minor = (minor as u16 * 10 + digit) as u8,
                2 => patch = patch * 10 + digit,
                _ => {}
            }
        } else {
            break; // Pre-release suffix — ignored for wire format.
        }
        i += 1;
    }
    (major, minor, patch)
}

/// [`parse_semver`] for text a remote peer sent: `None` when a component does
/// not fit the wire width (`u8.u8.u16`) instead of overflowing (a debug
/// panic, or a silent wrap in release) or truncating ("256.0.0" reading as
/// 0.0.0). Callers must treat `None` as "not newer than us".
fn try_parse_semver(version: &str) -> Option<(u8, u8, u16)> {
    let mut parts = [0u32; 3];
    let mut state = 0usize;
    for c in version.bytes() {
        if c == b'.' {
            state += 1;
        } else if c.is_ascii_digit() {
            if let Some(part) = parts.get_mut(state) {
                *part = part.checked_mul(10)?.checked_add(u32::from(c - b'0'))?;
            }
        } else {
            break; // Pre-release suffix.
        }
    }
    Some((
        u8::try_from(parts[0]).ok()?,
        u8::try_from(parts[1]).ok()?,
        u16::try_from(parts[2]).ok()?,
    ))
}

/// Parse 8 version bytes. Detects old (byte[7]==0) vs new (byte[0]==0xFF, byte[7]!=0).
pub(super) fn parse_version_bytes(bytes: &[u8; 8]) -> VersionInfo {
    if bytes[0] == NEW_FORMAT_MARKER && bytes[7] != 0 {
        // New format
        let major = bytes[1];
        let minor = bytes[2];
        let patch = u16::from_be_bytes([bytes[3], bytes[4]]);
        let min_patch = u16::from_be_bytes([bytes[5], bytes[6]]);
        if bytes[7] == FORMAT_CROSS_SERIES && min_patch & CROSS_FLAG != 0 {
            let major_back = ((min_patch >> 14) & 1) as u8;
            let floor = (
                major.saturating_sub(major_back),
                ((min_patch >> 8) & 0x3F) as u8,
                min_patch & 0xFF,
            );
            return VersionInfo {
                version: (major, minor, patch),
                min_compatible: Some(floor),
            };
        }
        VersionInfo {
            version: (major, minor, patch),
            min_compatible: Some((major, minor, min_patch)),
        }
    } else {
        // Old format: [major, minor, patch_u8, flags(4), reserved=0]
        let major = bytes[0];
        let minor = bytes[1];
        let patch = bytes[2] as u16;
        VersionInfo {
            version: (major, minor, patch),
            min_compatible: None,
        }
    }
}

/// Version tuple comparison: returns true if a >= b.
/// Uses lexicographic tuple ordering, which matches semver precedence.
pub(super) fn ver_ge(a: (u8, u8, u16), b: (u8, u8, u16)) -> bool {
    a >= b
}

/// Returns true if the remote's min_compatible exceeds our local version,
/// meaning we MUST update to connect to this peer.
pub(super) fn remote_requires_newer_than_us(local: &[u8; 8], remote_bytes: &[u8; 8]) -> bool {
    let remote_info = parse_version_bytes(remote_bytes);
    let local_info = parse_version_bytes(local);
    remote_info
        .min_compatible
        .is_some_and(|min| !ver_ge(local_info.version, min))
}

/// Bidirectional compatibility check.
///
/// - Old remote (no min_compatible): check `remote_ver >= local_min_compatible`
/// - New remote: check both directions
pub(super) fn is_compatible(local: &[u8; 8], remote: &[u8; 8]) -> Result<VersionInfo, String> {
    let local_info = parse_version_bytes(local);
    let remote_info = parse_version_bytes(remote);

    // Check: remote version >= our min_compatible
    if let Some(local_min) = local_info.min_compatible {
        if !ver_ge(remote_info.version, local_min) {
            return Err(format!(
                "remote {} too old for our min_compatible {}.{}.{}",
                remote_info, local_min.0, local_min.1, local_min.2,
            ));
        }
    }

    // Check: our version >= remote's min_compatible (if remote is new-format)
    if let Some(remote_min) = remote_info.min_compatible {
        if !ver_ge(local_info.version, remote_min) {
            return Err(format!(
                "our {} too old for remote's min_compatible {}.{}.{}",
                local_info, remote_min.0, remote_min.1, remote_min.2,
            ));
        }
    }

    Ok(remote_info)
}

/// Minimum protocol version a peer must report in its intro packet before we
/// may answer it with the version-carrying
/// [`SymmetricMessagePayload::AckConnectionV2`](super::super::symmetric_message::SymmetricMessagePayload)
/// instead of the legacy `AckConnection` (#5161).
///
/// # Why a floor at all
///
/// The ack payload is bincode, so a peer that does not carry the `AckConnectionV2`
/// variant index cannot deserialize it. On this particular path the decode
/// failure is not a dropped connection but a handshake that never completes:
/// the joiner would be unable to connect to ANY upgraded gateway. So the new
/// form may only go to a peer already known to decode it.
///
/// # Why the usual bootstrapping problem does not arise
///
/// Unlike every other version-gated wire feature here, there is no chicken and
/// egg. The acceptor has already decrypted and parsed the joiner's intro packet
/// — which carries the joiner's version — BEFORE it builds the ack. So the gate
/// reads a version we already hold, and a pre-floor joiner receives byte-identical
/// traffic to today (`SymmetricMessage::ack_ok`, unmodified).
///
/// # Release-time check
///
/// Per the wire-gated-floor rule in `docs/RELEASING.md`, this MUST equal the
/// release that first EMITS `AckConnectionV2`, then be frozen. The crate is at
/// 0.2.119 and this ships in 0.2.120. A floor BELOW the shipping version sends
/// an undecodable ack to peers on the release just before, breaking their
/// handshakes outright during the 0-4h staggered rollout; a floor ABOVE it
/// silently leaves the bug in place against fully-capable peers.
/// `ack_version_floor_tracks_the_shipping_release` fails the build if a release
/// bump lifts `PCK_VERSION` to the floor without this having shipped, so the
/// release cannot silently outrun it in either direction.
pub(super) const GATEWAY_ACK_VERSION_MIN_VERSION: (u8, u8, u16) = (0, 2, 120);

/// Has the version-carrying ack actually SHIPPED, and in which release?
///
/// `Some(v)` — shipped in `v`, which must EQUAL the floor, frozen thereafter.
/// `None` — not yet shipped, so the floor is a PREDICTION about the next
/// release and must stay strictly ABOVE the current crate version.
///
/// Read only by `ack_version_floor_tracks_the_shipping_release`; it carries no
/// runtime behaviour by design, mirroring `HASH_FIRST_SHIPPED_IN`.
#[cfg_attr(not(test), allow(dead_code))]
pub(super) const ACK_VERSION_SHIPPED_IN: Option<(u8, u8, u16)> = Some((0, 2, 120));

/// Pure version-gate for [`GATEWAY_ACK_VERSION_MIN_VERSION`], mirroring
/// `node::version_supports_hash_first_summaries`: `true` iff `remote` is known
/// (`Some`) AND at least `floor`.
///
/// Fail-closed on `None`, which on this path means the intro packet was parsed
/// but yielded no usable version — send the legacy ack, exactly today's
/// behaviour. Takes an explicit `floor` so the predicate is unit-testable
/// independent of the production constant, and so simulations can exercise the
/// path before the crate version passes the real floor.
pub(super) fn version_supports_ack_version(
    remote: Option<(u8, u8, u16)>,
    floor: (u8, u8, u16),
) -> bool {
    remote.is_some_and(|v| v >= floor)
}

/// Check if a version mismatch from an old peer means WE need to update.
///
/// When an old peer rejects us (they do strict exact-match), parse their
/// version from the error. If their version >= our min_compatible, they're
/// compatible with us — they just don't know it. We don't need to update.
pub(super) fn old_peer_rejection_means_we_must_update(
    remote_version_str: &str,
    local: &[u8; 8],
) -> bool {
    let local_info = parse_version_bytes(local);
    // An unrepresentable remote version cannot be shown to be newer than us.
    let Some((rmaj, rmin, rpatch)) = try_parse_semver(remote_version_str) else {
        return false;
    };

    if let Some(local_min) = local_info.min_compatible {
        // If remote < our min, we don't care about their rejection
        // (they're too old for us anyway)
        if !ver_ge((rmaj, rmin, rpatch), local_min) {
            return false;
        }
    }

    // Remote is compatible with us. Check if WE are compatible with them.
    // Old peers have strict matching, so their "min_compatible" is effectively
    // their exact version. If our version < their version, we may need to update.
    // But actually, an old peer rejects anyone != their exact version.
    // Since we're new-format and they're old-format, they'll always reject us.
    // The question is: should we update? Only if they're NEWER than us.
    !ver_ge(local_info.version, (rmaj, rmin, rpatch))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The #5161 gate fails closed on an unknown version and is a plain `>=`
    /// against the floor. Both halves matter: `None` must NOT emit the new
    /// encoding (we would be guessing that a peer can decode a variant it may
    /// not carry), and the release exactly AT the floor must (a floor that
    /// excluded its own release would silently never activate).
    #[test]
    fn ack_version_gate_is_fail_closed_and_inclusive_at_the_floor() {
        const FLOOR: (u8, u8, u16) = (0, 2, 120);
        assert!(
            !version_supports_ack_version(None, FLOOR),
            "unknown version must not receive the version-carrying ack"
        );
        assert!(!version_supports_ack_version(Some((0, 2, 119)), FLOOR));
        assert!(!version_supports_ack_version(Some((0, 1, 65535)), FLOOR));
        assert!(version_supports_ack_version(Some(FLOOR), FLOOR));
        assert!(version_supports_ack_version(Some((0, 2, 121)), FLOOR));
        assert!(version_supports_ack_version(Some((0, 3, 0)), FLOOR));
        assert!(version_supports_ack_version(Some((1, 0, 0)), FLOOR));
    }

    /// Guard that the version-carrying ack ships in exactly the release its
    /// floor names, mirroring `hash_first_floor_tracks_the_shipping_release`.
    ///
    /// The failure this prevents is not cosmetic. If the floor goes stale — a
    /// slipped or renumbered release — every test here stays green while a peer
    /// running the real release at the floor reads as at-floor, receives an ack
    /// whose variant index it does not carry, and cannot complete the
    /// handshake at all. The moment a release bump lifts `PCK_VERSION` to the
    /// floor, this fails until someone consciously either confirms we are
    /// shipping it or raises the floor.
    #[test]
    fn ack_version_floor_tracks_the_shipping_release() {
        let crate_version = parse_semver(PCK_VERSION);
        match ACK_VERSION_SHIPPED_IN {
            Some(shipped) => {
                assert_eq!(
                    shipped, GATEWAY_ACK_VERSION_MIN_VERSION,
                    "the release that ships the version-carrying ack must EQUAL its floor"
                );
            }
            None => assert!(
                crate_version < GATEWAY_ACK_VERSION_MIN_VERSION,
                "floor {GATEWAY_ACK_VERSION_MIN_VERSION:?} is a PREDICTION about the next \
                 release, but the crate is already at {crate_version:?} — either flip \
                 ACK_VERSION_SHIPPED_IN to Some(floor) (we are shipping it) or raise the floor"
            ),
        }
    }

    /// Companion to the marker guard: the floor must never drop to or below a
    /// release known NOT to carry `AckConnectionV2`.
    ///
    /// Kept alongside the marker test rather than replaced by it, because the
    /// two catch different mistakes: this one catches the floor being
    /// LOWERED (e.g. someone "fixing" a gate that seems not to fire), the
    /// marker one catches the RELEASE advancing past a stationary floor. Once
    /// `ACK_VERSION_SHIPPED_IN` is `Some(...)`, the marker test's only
    /// remaining assertion is `shipped == floor` — trivially true forever —
    /// so without this companion nothing catches the floor being lowered.
    /// Mirrors `hash_first_floor_stays_above_every_release_without_the_variants`.
    #[test]
    fn ack_version_floor_stays_above_every_release_without_the_variants() {
        /// Last release that does NOT carry the `AckConnectionV2` variant.
        const LAST_RELEASE_WITHOUT_VARIANTS: (u8, u8, u16) = (0, 2, 119);
        assert!(
            GATEWAY_ACK_VERSION_MIN_VERSION > LAST_RELEASE_WITHOUT_VARIANTS,
            "GATEWAY_ACK_VERSION_MIN_VERSION ({GATEWAY_ACK_VERSION_MIN_VERSION:?}) dropped to \
             or below {LAST_RELEASE_WITHOUT_VARIANTS:?}, a release with no AckConnectionV2 \
             variant index. Sending it to those peers means the handshake never completes.",
        );
    }

    #[test]
    fn test_parse_semver() {
        assert_eq!(parse_semver("0.1.152"), (0, 1, 152));
        assert_eq!(parse_semver("0.1.256"), (0, 1, 256));
        assert_eq!(parse_semver("0.1.65535"), (0, 1, 65535));
        assert_eq!(parse_semver("1.2.3-alpha"), (1, 2, 3));
        assert_eq!(parse_semver("10.20.300"), (10, 20, 300));
    }

    #[test]
    fn test_new_format_roundtrip() {
        let encoded = encode_new_format("0.1.153", "0.1.152");
        let info = parse_version_bytes(&encoded);
        assert_eq!(info.version, (0, 1, 153));
        assert_eq!(info.min_compatible, Some((0, 1, 152)));
    }

    #[test]
    fn test_old_format_parsing() {
        // Old format: [major=0, minor=1, patch=152, flags(4), reserved=0]
        let old = [0u8, 1, 152, 0, 0, 0, 0, 0];
        let info = parse_version_bytes(&old);
        assert_eq!(info.version, (0, 1, 152));
        assert_eq!(info.min_compatible, None);
    }

    #[test]
    fn test_old_format_with_flags() {
        // Old format with pre-release flags: still old format because byte[7]=0
        let old = [0u8, 1, 152, 0x12, 0x34, 0x56, 0x78, 0];
        let info = parse_version_bytes(&old);
        assert_eq!(info.version, (0, 1, 152));
        assert_eq!(info.min_compatible, None);
    }

    #[test]
    fn test_new_accepts_old_compatible() {
        // New peer (0.1.153, min=0.1.152) accepts old peer (0.1.152)
        let new = encode_new_format("0.1.153", "0.1.152");
        let old = [0u8, 1, 152, 0, 0, 0, 0, 0];
        let result = is_compatible(&new, &old);
        assert!(result.is_ok(), "new should accept compatible old peer");
        assert_eq!(result.unwrap().version, (0, 1, 152));
    }

    #[test]
    fn test_new_rejects_old_incompatible() {
        // New peer (0.1.155, min=0.1.153) rejects old peer (0.1.152)
        let new = encode_new_format("0.1.155", "0.1.153");
        let old = [0u8, 1, 152, 0, 0, 0, 0, 0];
        let result = is_compatible(&new, &old);
        assert!(result.is_err(), "new should reject incompatible old peer");
    }

    #[test]
    fn test_new_to_new_bidirectional() {
        // Both new format, compatible
        let a = encode_new_format("0.1.155", "0.1.153");
        let b = encode_new_format("0.1.153", "0.1.152");
        assert!(is_compatible(&a, &b).is_ok());
        assert!(is_compatible(&b, &a).is_ok());
    }

    #[test]
    fn test_new_to_new_asymmetric_reject() {
        // A requires min 0.1.154, B is 0.1.153 → bidirectional check fails both ways
        // because B (0.1.153) < A's min (0.1.154)
        let a = encode_new_format("0.1.155", "0.1.154");
        let b = encode_new_format("0.1.153", "0.1.150");
        assert!(
            is_compatible(&a, &b).is_err(),
            "A should reject B (too old)"
        );
        assert!(
            is_compatible(&b, &a).is_err(),
            "B should also reject A (B knows it's too old for A's min)"
        );

        // One-way compatible: A requires min 0.1.152, B is 0.1.153 → both accept
        // B requires min 0.1.150, A is 0.1.155 → both accept
        let a2 = encode_new_format("0.1.155", "0.1.152");
        let b2 = encode_new_format("0.1.153", "0.1.150");
        assert!(is_compatible(&a2, &b2).is_ok(), "A2 should accept B2");
        assert!(is_compatible(&b2, &a2).is_ok(), "B2 should accept A2");
    }

    #[test]
    fn test_patch_256_and_above() {
        let v = encode_new_format("0.1.256", "0.1.200");
        let info = parse_version_bytes(&v);
        assert_eq!(info.version, (0, 1, 256));
        assert_eq!(info.min_compatible, Some((0, 1, 200)));

        let v2 = encode_new_format("0.1.65535", "0.1.1000");
        let info2 = parse_version_bytes(&v2);
        assert_eq!(info2.version, (0, 1, 65535));
        assert_eq!(info2.min_compatible, Some((0, 1, 1000)));
    }

    #[test]
    fn test_old_peer_rejection_analysis() {
        let local = encode_new_format("0.1.153", "0.1.152");

        // Old peer 0.1.152 rejects us — but 0.1.152 >= our min 0.1.152,
        // and 0.1.152 < 0.1.153 (our version), so we are newer. No update needed.
        assert!(
            !old_peer_rejection_means_we_must_update("0.1.152", &local),
            "should not trigger update when we are newer"
        );

        // Old peer 0.1.154 rejects us — they're newer. We should update.
        assert!(
            old_peer_rejection_means_we_must_update("0.1.154", &local),
            "should trigger update when remote is newer"
        );

        // Old peer 0.1.153 rejects us — same version. No update needed.
        assert!(
            !old_peer_rejection_means_we_must_update("0.1.153", &local),
            "should not trigger update for same version"
        );
    }

    #[test]
    fn encode_version_keeps_min_compatible_and_round_trips() {
        let ours = parse_version_bytes(&PROTOC_VERSION);
        let at_floor = parse_version_bytes(&encode_version(OWN_FLOOR));
        assert_eq!(at_floor.version, OWN_FLOOR);
        assert_eq!(at_floor.min_compatible, ours.min_compatible);
        assert_eq!(encode_version(ours.version), PROTOC_VERSION);
        let high_patch = (OWN_VERSION.0, OWN_VERSION.1, OWN_VERSION.2.max(300));
        let encoded_high = parse_version_bytes(&encode_version(high_patch));
        assert_eq!(
            encoded_high.version, high_patch,
            "a patch above 255 uses both bytes"
        );
        assert_eq!(encoded_high.min_compatible, ours.min_compatible);
    }

    #[test]
    fn own_version_is_the_advertised_version() {
        assert_eq!(OWN_VERSION, parse_version_bytes(&PROTOC_VERSION).version);
        assert_eq!(
            Some(OWN_FLOOR),
            parse_version_bytes(&PROTOC_VERSION).min_compatible
        );
    }

    #[test]
    fn test_protoc_version_is_new_format() {
        // Verify our compiled PROTOC_VERSION uses the new format
        assert_eq!(
            PROTOC_VERSION[0], NEW_FORMAT_MARKER,
            "byte 0 must be 0xFF marker"
        );
        let expected_format = if (OWN_VERSION.0, OWN_VERSION.1) == (OWN_FLOOR.0, OWN_FLOOR.1) {
            FORMAT_VERSION
        } else {
            FORMAT_CROSS_SERIES
        };
        assert_eq!(
            PROTOC_VERSION[7], expected_format,
            "byte 7 must match the series relationship between OWN_VERSION ({OWN_VERSION:?}) \
             and OWN_FLOOR ({OWN_FLOOR:?})"
        );
    }

    #[test]
    fn test_remote_requires_newer_than_us() {
        // Remote requires min 0.1.154, we are 0.1.153 → we are too old
        let local = encode_new_format("0.1.153", "0.1.152");
        let remote = encode_new_format("0.1.155", "0.1.154");
        assert!(remote_requires_newer_than_us(&local, &remote));

        // Remote requires min 0.1.152, we are 0.1.153 → we are fine
        let remote2 = encode_new_format("0.1.155", "0.1.152");
        assert!(!remote_requires_newer_than_us(&local, &remote2));

        // Old-format remote (no min_compatible) → never triggers urgent
        let old_remote = [0u8, 1, 155, 0, 0, 0, 0, 0];
        assert!(!remote_requires_newer_than_us(&local, &old_remote));
    }

    #[test]
    fn test_ver_ge() {
        assert!(ver_ge((0, 1, 153), (0, 1, 152)));
        assert!(ver_ge((0, 1, 152), (0, 1, 152)));
        assert!(!ver_ge((0, 1, 151), (0, 1, 152)));
        assert!(ver_ge((0, 2, 0), (0, 1, 999)));
        assert!(ver_ge((1, 0, 0), (0, 255, 65535)));
    }

    /// Format 1 inherits major.minor from the version; a floor in another
    /// series switches to format 2.
    #[test]
    fn test_min_compatible_format_follows_series() {
        // min_compatible always gets the same major.minor as the version
        let v = encode_new_format("0.1.200", "0.1.150");
        let info = parse_version_bytes(&v);
        assert_eq!(info.version, (0, 1, 200));
        assert_eq!(info.min_compatible, Some((0, 1, 150)));

        // A floor in a different series is carried by wire format 2 (the bridge).
        let v2 = encode_new_format("1.0.5", "0.1.3");
        assert_eq!(v2[7], FORMAT_CROSS_SERIES);
        let info2 = parse_version_bytes(&v2);
        assert_eq!(info2.version, (1, 0, 5));
        assert_eq!(info2.min_compatible, Some((0, 1, 3)));
    }

    /// Old peer well below our min_compatible should not trigger our self-update.
    #[test]
    fn test_old_peer_rejection_below_min_compatible() {
        let local = encode_new_format("0.1.153", "0.1.152");

        // Old peer 0.1.100 is WAY below our min_compatible (0.1.152).
        // Their rejection doesn't matter — they're too old for us anyway.
        assert!(
            !old_peer_rejection_means_we_must_update("0.1.100", &local),
            "should not trigger update for peer below our min_compatible"
        );
    }

    /// 0.2.120 and 0.2.121 cannot auto-update (#5221), so the shipped floor
    /// must refuse them. Both advertised min_compatible 0.2.64.
    ///
    /// Only the refusal is pinned against fixed versions: raising the floor
    /// further later is legitimate, so the accepting half is stated against
    /// whatever floor this build ships, not against 0.2.122.
    ///
    /// This exercises this build's comparison logic only. That the handshake
    /// sites act on a refusal is not covered here (#5835).
    #[test]
    fn shipped_floor_refuses_releases_that_cannot_auto_update() {
        for stranded in ["0.2.120", "0.2.121"] {
            let remote = encode_new_format(stranded, "0.2.64");
            assert!(
                is_compatible(&PROTOC_VERSION, &remote).is_err(),
                "{stranded} cannot auto-update (#5221) and must be refused, \
                 but the shipped floor {MIN_COMPATIBLE_VERSION} accepts it"
            );
            // Arguments swapped on purpose: this is the stranded peer's view
            // (it is "local") of our handshake bytes, i.e. whether it learns
            // that it is below our floor.
            assert!(
                remote_requires_newer_than_us(&remote, &PROTOC_VERSION),
                "a refused {stranded} peer must be told it is below our floor"
            );
        }

        let at_floor = encode_new_format(MIN_COMPATIBLE_VERSION, MIN_COMPATIBLE_VERSION);
        assert!(
            is_compatible(&PROTOC_VERSION, &at_floor).is_ok(),
            "a peer exactly at the shipped floor {MIN_COMPATIBLE_VERSION} must be accepted"
        );
    }

    /// 0.2.156 and earlier cannot decode cross-series wire format 2
    /// (`FORMAT_2_BRIDGE_MIN_FLOOR = 0.2.157`). Once the floor was raised to
    /// 0.2.157 in preparation for 1.0.0, pin that it does not silently regress
    /// below the bridge release while still on 0.2.x.
    #[test]
    fn shipped_floor_refuses_pre_format_2_bridge_releases() {
        let floor = parse_version_bytes(&PROTOC_VERSION)
            .min_compatible
            .expect("PROTOC_VERSION always carries a floor");
        assert!(
            ver_ge(floor, version_floor::FORMAT_2_BRIDGE_MIN_FLOOR),
            "shipped floor {floor:?} regressed below FORMAT_2_BRIDGE_MIN_FLOOR {:?}",
            version_floor::FORMAT_2_BRIDGE_MIN_FLOOR
        );
        let pre_bridge = encode_new_format("0.2.156", "0.2.122");
        assert!(
            is_compatible(&PROTOC_VERSION, &pre_bridge).is_err(),
            "pre-bridge 0.2.156 must be refused by floor {MIN_COMPATIBLE_VERSION}"
        );
        assert!(
            remote_requires_newer_than_us(&pre_bridge, &PROTOC_VERSION),
            "a refused 0.2.156 peer must learn it is below our floor"
        );
        assert!(
            !frozen_legacy::is_compatible(&pre_bridge, &PROTOC_VERSION),
            "0.2.156's frozen parser must reject our handshake bytes"
        );
        assert!(
            frozen_legacy::requires_newer(&pre_bridge, &PROTOC_VERSION),
            "0.2.156's frozen parser must trigger its update path"
        );
    }

    /// parse_semver with adversarial/malformed input.
    #[test]
    fn test_parse_semver_malformed() {
        assert_eq!(try_parse_semver("0.2.164"), Some((0, 2, 164)));
        assert_eq!(try_parse_semver("1.2.3-rc.1+b5"), Some((1, 2, 3)));
        assert_eq!(try_parse_semver("0.2.65535"), Some((0, 2, 65535)));
        for unrepresentable in ["0.2.70000", "256.0.0", "0.256.0", "99999999999.0.0"] {
            assert_eq!(try_parse_semver(unrepresentable), None, "{unrepresentable}");
        }
        // Peer-supplied text that overflows must fail safe: not "newer".
        let local = encode_new_format("0.1.153", "0.1.150");
        assert!(!old_peer_rejection_means_we_must_update(
            "0.2.70000",
            &local
        ));
        assert!(!old_peer_rejection_means_we_must_update("256.0.0", &local));
        // Empty string
        assert_eq!(parse_semver(""), (0, 0, 0));
        // Missing patch
        assert_eq!(parse_semver("0.1"), (0, 1, 0));
        // Non-numeric
        assert_eq!(parse_semver("abc"), (0, 0, 0));
        // Extra dots
        assert_eq!(parse_semver("0.1.2.3"), (0, 1, 2));
        // Leading zeros (parsed as decimal digits)
        assert_eq!(parse_semver("0.1.007"), (0, 1, 7));
    }

    /// Old-format always has byte[7]==0. New format always has byte[7]!=0.
    #[test]
    fn test_format_detection_byte7() {
        // Old format: byte[7] = 0
        let old = [0u8, 1, 152, 0, 0, 0, 0, 0];
        assert!(parse_version_bytes(&old).min_compatible.is_none());

        // New format: byte[7] = FORMAT_VERSION (1)
        let new = encode_new_format("0.1.153", "0.1.152");
        assert_eq!(new[7], FORMAT_VERSION);
        assert!(parse_version_bytes(&new).min_compatible.is_some());

        // Hypothetical old peer with major=255: byte[0]=0xFF, byte[7]=0
        // Should be parsed as OLD format (byte[7]==0)
        let old_255 = [0xFF, 1, 152, 0, 0, 0, 0, 0];
        let info = parse_version_bytes(&old_255);
        assert!(
            info.min_compatible.is_none(),
            "byte[0]=0xFF but byte[7]=0 → old format"
        );
        assert_eq!(info.version, (0xFF, 1, 152));
    }

    /// Both old-format peers: is_compatible always succeeds (no min_compatible check).
    #[test]
    fn test_both_old_format_always_compatible() {
        let a = [0u8, 1, 152, 0, 0, 0, 0, 0];
        let b = [0u8, 1, 151, 0, 0, 0, 0, 0];
        // Both old format — no range checking possible, both accept
        assert!(is_compatible(&a, &b).is_ok());
        assert!(is_compatible(&b, &a).is_ok());
    }

    /// With a same-series floor (wire format 1) the floor inherits major.minor
    /// from the version, so a 1.0.x peer's floor is (1, 0, _), which no 0.x peer
    /// satisfies. A cross-series floor (format 2) is covered by the bridge tests.
    #[test]
    fn test_cross_major_version_always_incompatible() {
        let v1 = encode_new_format("1.0.5", "1.0.3");
        let v0 = encode_new_format("0.1.200", "0.1.150");
        // v0 (0.1.200) < v1's min (1.0.3) → v1 rejects v0
        assert!(
            is_compatible(&v1, &v0).is_err(),
            "v1 should reject v0 (cross-major incompatible)"
        );
        // v1 (1.0.5) >= v0's min (0.1.150) → v0 accepts v1, but v1 (1.0.5) satisfies
        // v0's min anyway. However, the bidirectional check means v0 also checks
        // v1's min: v0 (0.1.200) < (1.0.3) → reject.
        assert!(
            is_compatible(&v0, &v1).is_err(),
            "v0 should also reject v1 (v0's version < v1's min)"
        );
    }
    // ---- version-floor bridge (cross-series floor, wire format 2) ----

    /// FROZEN copy of the pre-bridge parser, `is_compatible` and
    /// `remote_requires_newer_than_us` (as of 0.2.156). Never edit it to track
    /// the production code: it stands for binaries already in the field.
    mod frozen_legacy {
        pub type V = (u8, u8, u16);
        pub struct Info {
            pub version: V,
            pub min: Option<V>,
        }
        pub fn parse(b: &[u8; 8]) -> Info {
            if b[0] == 0xFF && b[7] != 0 {
                let p = u16::from_be_bytes([b[3], b[4]]);
                let m = u16::from_be_bytes([b[5], b[6]]);
                Info {
                    version: (b[1], b[2], p),
                    min: Some((b[1], b[2], m)),
                }
            } else {
                Info {
                    version: (b[0], b[1], b[2] as u16),
                    min: None,
                }
            }
        }
        pub fn is_compatible(local: &[u8; 8], remote: &[u8; 8]) -> bool {
            let (l, r) = (parse(local), parse(remote));
            if let Some(m) = l.min {
                if r.version < m {
                    return false;
                }
            }
            if let Some(m) = r.min {
                if l.version < m {
                    return false;
                }
            }
            true
        }
        pub fn requires_newer(local: &[u8; 8], remote: &[u8; 8]) -> bool {
            let (l, r) = (parse(local), parse(remote));
            r.min.is_some_and(|m| l.version < m)
        }
    }

    /// Same-series floors keep emitting today's exact bytes (format 1), and
    /// `PROTOC_VERSION` selects format 1 or 2 strictly by whether `OWN_FLOOR`
    /// shares `OWN_VERSION`'s major.minor series.
    #[test]
    fn same_series_floor_bytes_are_frozen() {
        assert_eq!(
            encode_new_format("0.2.156", "0.2.122"),
            [0xFF, 0, 2, 0, 156, 0, 122, 1]
        );
        assert_eq!(
            encode_new_format("0.2.300", "0.2.256"),
            [0xFF, 0, 2, 1, 44, 1, 0, 1]
        );
        let expected_format = if (OWN_VERSION.0, OWN_VERSION.1) == (OWN_FLOOR.0, OWN_FLOOR.1) {
            FORMAT_VERSION
        } else {
            FORMAT_CROSS_SERIES
        };
        assert_eq!(
            PROTOC_VERSION[7], expected_format,
            "same-series builds must stay on format 1; cross-series builds must use format 2"
        );
    }

    /// Frozen format-2 bytes: 1.0.0 with floor 0.2.158, and 0.3.1 with floor 0.2.9.
    #[test]
    fn cross_series_bytes_are_frozen() {
        // packed = 0x8000 | 1<<14 | 2<<8 | 158 = 0xC29E
        assert_eq!(
            encode_new_format("1.0.0", "0.2.158"),
            [0xFF, 1, 0, 0, 0, 0xC2, 0x9E, 2]
        );
        // packed = 0x8000 | 0<<14 | 2<<8 | 9 = 0x8209
        assert_eq!(
            encode_new_format("0.3.1", "0.2.9"),
            [0xFF, 0, 3, 0, 1, 0x82, 0x09, 2]
        );
    }

    #[test]
    fn cross_series_roundtrip() {
        for (v, f) in [
            ((1, 0, 0), (0, 2, 158)),
            ((1, 0, 7), (0, 63, 255)),
            ((0, 3, 1), (0, 2, 9)),
            ((2, 5, 40000), (1, 0, 0)),
            ((1, 4, 3), (1, 0, 0)),
        ] {
            let bytes = encode_wire(v, f);
            assert_eq!(bytes[7], FORMAT_CROSS_SERIES);
            let info = parse_version_bytes(&bytes);
            assert_eq!(info.version, v);
            assert_eq!(info.min_compatible, Some(f));
        }
        // Same series stays format 1 and roundtrips.
        let b = encode_wire((1, 0, 5), (1, 0, 2));
        assert_eq!(b[7], 1);
        assert_eq!(parse_version_bytes(&b).min_compatible, Some((1, 0, 2)));
    }

    #[test]
    #[should_panic(expected = "must not exceed")]
    fn floor_above_version_is_rejected() {
        let _ = encode_wire((1, 0, 0), (1, 0, 1));
    }

    #[test]
    #[should_panic(expected = "at most one below")]
    fn floor_two_majors_back_is_rejected() {
        let _ = encode_wire((2, 0, 0), (0, 2, 1));
    }

    #[test]
    #[should_panic(expected = "patch < 256")]
    fn unrepresentable_floor_patch_is_rejected() {
        let _ = encode_wire((1, 0, 0), (0, 2, 256));
    }

    #[test]
    #[should_panic(expected = "minor < 64")]
    fn unrepresentable_floor_minor_is_rejected() {
        let _ = encode_wire((1, 0, 0), (0, 64, 1));
    }

    /// The build-time check and the encoder share `check_floor`; pin its boundary.
    #[test]
    fn check_floor_boundaries() {
        assert!(check_floor((1, 0, 0), (0, 63, 255)).is_ok());
        assert!(check_floor((1, 0, 0), (0, 64, 0)).is_err());
        assert!(check_floor((1, 0, 0), (0, 0, 256)).is_err());
        assert!(check_floor((2, 0, 0), (0, 2, 1)).is_err());
        assert!(check_floor((1, 0, 0), (1, 0, 1)).is_err());
        assert!(check_floor((0, 2, 158), (0, 2, 122)).is_ok());
        // Same series has no minor/patch limits beyond <= version.
        assert!(check_floor((0, 200, 60000), (0, 200, 59999)).is_ok());
    }

    /// `build.rs` uses `check_build_floor` so a cross-series build (such as
    /// `1.0.0`) cannot ship with a floor below `0.2.157`, the first release
    /// that decodes wire format 2.
    #[test]
    fn check_build_floor_boundaries() {
        use version_floor::{FORMAT_2_BRIDGE_MIN_FLOOR, check_build_floor};

        assert_eq!(FORMAT_2_BRIDGE_MIN_FLOOR, (0, 2, 157));
        // Same-series builds below the bridge stay valid (they emit format 1).
        assert!(check_build_floor((0, 2, 170), (0, 2, 122)).is_ok());
        assert!(check_build_floor((0, 2, 156), (0, 2, 122)).is_ok());
        assert!(check_build_floor((1, 0, 0), (1, 0, 0)).is_ok());
        // Cross-series builds below 0.2.157 are rejected.
        let err = check_build_floor((1, 0, 0), (0, 2, 122)).unwrap_err();
        assert!(err.contains("0.2.157"), "unexpected error: {err}");
        assert!(check_build_floor((1, 0, 0), (0, 2, 156)).is_err());
        assert!(check_build_floor((0, 3, 0), (0, 2, 156)).is_err());
        assert!(check_build_floor((1, 0, 0), (0, 1, 200)).is_err());
        assert!(check_build_floor((1, 0, 0), (0, 1, 255)).is_err());
        // Cross-series builds at or above 0.2.157 are accepted when representable.
        assert!(check_build_floor((1, 0, 0), (0, 2, 157)).is_ok());
        assert!(check_build_floor((1, 0, 0), (0, 2, 255)).is_ok());
        assert!(check_build_floor((1, 0, 0), (0, 3, 0)).is_ok());
        assert!(check_build_floor((0, 3, 0), (0, 2, 157)).is_ok());
        assert!(check_build_floor((2, 0, 0), (1, 0, 0)).is_ok());
        // Wire-format representability errors still propagate with their own messages.
        assert!(
            check_build_floor((1, 0, 0), (1, 0, 1))
                .unwrap_err()
                .contains("must not exceed")
        );
        assert!(
            check_build_floor((1, 0, 0), (0, 2, 256))
                .unwrap_err()
                .contains("patch < 256")
        );
        assert!(
            check_build_floor((1, 0, 0), (0, 64, 0))
                .unwrap_err()
                .contains("minor < 64")
        );
        assert!(
            check_build_floor((2, 0, 0), (0, 2, 157))
                .unwrap_err()
                .contains("at most one below")
        );
    }

    /// A future format byte (3+) with the high bit set is read as format 1:
    /// a floor above any real patch, so today's binaries reject it as
    /// "requires newer" rather than accept it.
    #[test]
    fn unknown_future_format_reads_as_requires_newer() {
        let local = encode_wire((0, 2, 158), (0, 2, 122));
        let b = [0xFF, 1, 0, 0, 0, 0xC2, 0x9E, 3];
        assert!(is_compatible(&local, &b).is_err());
        assert!(remote_requires_newer_than_us(&local, &b));
    }

    /// `encode_version_from` preserves the floor across both format-1 and
    /// format-2 bases, switches wire format automatically when crossing series,
    /// and panics on out-of-range overrides instead of emitting invalid bytes.
    #[test]
    fn encode_version_preserves_cross_series_floor() {
        let base_v2 = encode_wire((1, 0, 0), (0, 2, 158));
        let same_as_floor = encode_version_from(base_v2, (0, 2, 160));
        assert_eq!(same_as_floor[7], FORMAT_VERSION);
        assert_eq!(parse_version_bytes(&same_as_floor).version, (0, 2, 160));
        assert_eq!(
            parse_version_bytes(&same_as_floor).min_compatible,
            Some((0, 2, 158))
        );
        let at_floor = encode_version_from(base_v2, (0, 2, 158));
        assert_eq!(at_floor[7], FORMAT_VERSION);
        assert_eq!(
            parse_version_bytes(&at_floor).min_compatible,
            Some((0, 2, 158))
        );
        let higher_v2 = encode_version_from(base_v2, (1, 0, 5));
        assert_eq!(higher_v2[7], FORMAT_CROSS_SERIES);
        assert_eq!(parse_version_bytes(&higher_v2).version, (1, 0, 5));
        assert_eq!(
            parse_version_bytes(&higher_v2).min_compatible,
            Some((0, 2, 158))
        );
        // Below floor or two majors above floor must panic.
        assert!(std::panic::catch_unwind(|| encode_version_from(base_v2, (0, 2, 157))).is_err());
        assert!(std::panic::catch_unwind(|| encode_version_from(base_v2, (2, 0, 0))).is_err());

        // Format-1 base must also validate via `check_floor` and switch to
        // format 2 when the requested version is in a newer series.
        let base_v1 = encode_wire((0, 2, 170), (0, 2, 122));
        let same_series = encode_version_from(base_v1, (0, 2, 150));
        assert_eq!(same_series[7], FORMAT_VERSION);
        assert_eq!(parse_version_bytes(&same_series).version, (0, 2, 150));
        assert_eq!(
            parse_version_bytes(&same_series).min_compatible,
            Some((0, 2, 122))
        );
        let promoted = encode_version_from(base_v1, (1, 0, 0));
        assert_eq!(promoted[7], FORMAT_CROSS_SERIES);
        assert_eq!(parse_version_bytes(&promoted).version, (1, 0, 0));
        assert_eq!(
            parse_version_bytes(&promoted).min_compatible,
            Some((0, 2, 122))
        );
        assert!(std::panic::catch_unwind(|| encode_version_from(base_v1, (0, 2, 121))).is_err());
        assert!(std::panic::catch_unwind(|| encode_version_from(base_v1, (2, 0, 0))).is_err());

        // A format-1 base whose floor patch >= 256 cannot cross series.
        let high_patch_floor = encode_wire((0, 2, 300), (0, 2, 256));
        assert!(
            std::panic::catch_unwind(|| encode_version_from(high_patch_floor, (1, 0, 0))).is_err()
        );
    }

    /// Legacy format 1 and bridge format 2 interoperate in every direction
    /// the plan relies on, evaluated with the PRODUCTION functions.
    #[test]
    fn bridge_peer_matrix() {
        let pre_bridge = encode_wire((0, 2, 156), (0, 2, 122)); // format 1
        let bridge = encode_wire((0, 2, 158), (0, 2, 122)); // format 1
        let one_oh = encode_wire((1, 0, 0), (0, 2, 158)); // format 2, floor = bridge
        let one_oh_lenient = encode_wire((1, 0, 0), (0, 2, 122)); // format 2

        // Bridge <-> 1.0.0 connect both ways, nobody needs an urgent update.
        assert!(is_compatible(&bridge, &one_oh).is_ok());
        assert!(is_compatible(&one_oh, &bridge).is_ok());
        assert!(!remote_requires_newer_than_us(&bridge, &one_oh));
        assert!(!remote_requires_newer_than_us(&one_oh, &bridge));
        // 1.0.0 refuses a pre-bridge node (its version < floor), cleanly.
        assert!(is_compatible(&one_oh, &pre_bridge).is_err());
        assert!(!remote_requires_newer_than_us(&one_oh, &pre_bridge));
        // A real pre-bridge binary rejects even a 1.0.0 with a lenient floor:
        // format 2 always reads as a floor it cannot meet.
        assert!(!frozen_legacy::is_compatible(&pre_bridge, &one_oh_lenient));
        assert!(frozen_legacy::requires_newer(&pre_bridge, &one_oh_lenient));
        // Pre-bridge and bridge still connect as before.
        assert!(is_compatible(&pre_bridge, &bridge).is_ok());
        assert!(is_compatible(&bridge, &pre_bridge).is_ok());
    }

    /// What the FROZEN pre-bridge parser does with format-2 bytes: a clean
    /// reject plus "remote requires newer", never a compatible misparse.
    #[test]
    fn pre_bridge_binaries_reject_format_2_cleanly() {
        let legacy_local = encode_wire((0, 2, 156), (0, 2, 122));
        for remote in [
            encode_wire((1, 0, 0), (0, 2, 158)),
            encode_wire((1, 0, 0), (0, 2, 1)),
            encode_wire((1, 0, 0), (0, 63, 255)),
            encode_wire((0, 3, 1), (0, 2, 9)),
            encode_wire((2, 0, 0), (1, 0, 0)),
        ] {
            assert_eq!(remote[7], 2);
            assert!(
                !frozen_legacy::is_compatible(&legacy_local, &remote),
                "{remote:?} must be rejected by pre-bridge binaries"
            );
            assert!(
                frozen_legacy::requires_newer(&legacy_local, &remote),
                "{remote:?} must trigger the update path in pre-bridge binaries"
            );
            // And the floor they read is not a plausible patch number.
            let m = frozen_legacy::parse(&remote).min.unwrap().2;
            assert!(
                m >= 0x8000,
                "legacy min_patch {m} could be mistaken for a real floor"
            );
        }
    }

    /// Bytes from the frozen legacy encoder still parse identically.
    #[test]
    fn production_parser_accepts_format_1_unchanged() {
        for (v, f) in [
            ((0u8, 2u8, 156u16), 122u16),
            ((0, 2, 65535), 0),
            ((1, 0, 3), 1),
        ] {
            let bytes = [
                0xFF,
                v.0,
                v.1,
                (v.2 >> 8) as u8,
                v.2 as u8,
                (f >> 8) as u8,
                f as u8,
                1,
            ];
            let info = parse_version_bytes(&bytes);
            assert_eq!(info.version, v);
            assert_eq!(info.min_compatible, Some((v.0, v.1, f)));
        }
    }

    /// A format-2 marker without the cross flag is read as format 1 (strict:
    /// the floor stays in the sender's series), never as a cross-series floor.
    #[test]
    fn malformed_format_2_falls_back_to_format_1() {
        let b = [0xFF, 1, 0, 0, 5, 0, 3, 2];
        assert_eq!(parse_version_bytes(&b).min_compatible, Some((1, 0, 3)));
    }

    /// Population model over the production predicates (the handshake calls
    /// exactly these on each side): pre-bridge, bridge and 1.0.0 nodes with
    /// the bridge floor. Asserts who connects to whom and that no bridge node
    /// is ever told to urgently update by a 1.0.0 node.
    #[test]
    fn mixed_population_connectivity() {
        let nodes: [(&str, [u8; 8]); 5] = [
            ("pre-bridge-0.2.150", encode_wire((0, 2, 150), (0, 2, 122))),
            ("pre-bridge-0.2.156", encode_wire((0, 2, 156), (0, 2, 122))),
            ("bridge-0.2.158", encode_wire((0, 2, 158), (0, 2, 122))),
            ("bridge-0.2.160", encode_wire((0, 2, 160), (0, 2, 122))),
            ("one-oh", encode_wire((1, 0, 0), (0, 2, 158))),
        ];
        // Pre-bridge nodes decide with the FROZEN legacy functions, everyone
        // else with production. A handshake succeeds only if both sides accept.
        let accepts = |name: &str, local: &[u8; 8], remote: &[u8; 8]| {
            if name.starts_with("pre") {
                frozen_legacy::is_compatible(local, remote)
            } else {
                is_compatible(local, remote).is_ok()
            }
        };
        let connects =
            |an: &str, a: &[u8; 8], bn: &str, b: &[u8; 8]| accepts(an, a, b) && accepts(bn, b, a);
        for (an, a) in &nodes {
            for (bn, b) in &nodes {
                let a_pre = an.starts_with("pre");
                let b_pre = bn.starts_with("pre");
                let a_one = an.starts_with("one");
                let b_one = bn.starts_with("one");
                let expect = !((a_pre && b_one) || (b_pre && a_one));
                assert_eq!(connects(an, a, bn, b), expect, "{an} <-> {bn}");
                // Neither a bridge nor a 1.0.0 node is asked to update by the other.
                if !a_pre && !b_pre {
                    assert!(
                        !remote_requires_newer_than_us(a, b),
                        "{an} urgent-updates for {bn}"
                    );
                }
                // Pre-bridge nodes are refused by 1.0.0, and 1.0.0 does not ask to update.
                if b_one && a_pre {
                    assert!(!remote_requires_newer_than_us(b, a));
                }
            }
        }
    }
}

/// Verifies that handshake completion is atomic - state transitions directly
/// from GatewayHandshake to Established with no intermediate None state.
#[test]
fn test_atomic_handshake_completion_no_packet_loss() {
    use super::ConnectionStateManager;
    use crate::simulation::VirtualTime;
    use crate::transport::packet_data::{PacketData, UnknownEncryption};
    use std::net::SocketAddr;
    use tokio::net::UdpSocket;
    use tokio::sync::mpsc;

    let time = VirtualTime::new();
    let mut manager: ConnectionStateManager<UdpSocket, VirtualTime> =
        ConnectionStateManager::new(time);
    let addr: SocketAddr = "127.0.0.1:8000".parse().unwrap();

    // Create a channel for the handshake
    let (tx, _rx) = mpsc::channel::<PacketData<UnknownEncryption>>(16);

    // Start gateway handshake
    let started = manager.start_gateway_handshake(addr, tx, None);
    assert!(started.is_some(), "Should start gateway handshake");
    assert!(
        manager.has_gateway_handshake(&addr),
        "Should be in GatewayHandshake state"
    );

    // Create channel for established connection
    let (established_tx, _established_rx) =
        mpsc::channel::<crate::transport::peer_connection::InboundPacket>(16);

    // Complete the handshake atomically
    let completed = manager.complete_gateway_handshake(addr, started.unwrap(), established_tx);
    assert!(completed, "Should complete gateway handshake");

    // Verify state is Established (not None) - proves no gap
    assert!(
        manager.is_established(&addr),
        "State must be Established immediately after completion - proves no race gap"
    );
    assert!(
        manager.get_state(&addr).is_some(),
        "get_state() must return Some immediately after transition"
    );
}

/// Proves RecentlyClosed state prevents misrouting packets to asymmetric decryption.
///
/// Without RecentlyClosed, packets arriving after connection close would fall through
/// to the asymmetric decryption handler (expensive and wrong).
#[test]
fn test_recently_closed_prevents_asymmetric_decryption() {
    use super::{ConnectionState, ConnectionStateManager, RECENTLY_CLOSED_DURATION};
    use crate::simulation::VirtualTime;
    use crate::transport::packet_data::{PacketData, UnknownEncryption};
    use std::net::SocketAddr;
    use std::time::Duration;
    use tokio::net::UdpSocket;
    use tokio::sync::mpsc;

    let time = VirtualTime::new();
    let mut manager: ConnectionStateManager<UdpSocket, VirtualTime> =
        ConnectionStateManager::new(time.clone());
    let addr: SocketAddr = "127.0.0.1:8001".parse().unwrap();

    // Create an established connection
    let (tx, _rx) = mpsc::channel::<PacketData<UnknownEncryption>>(16);
    let seq = manager.start_gateway_handshake(addr, tx, None).unwrap();
    let (established_tx, _established_rx) =
        mpsc::channel::<crate::transport::peer_connection::InboundPacket>(16);
    manager.complete_gateway_handshake(addr, seq, established_tx);
    assert!(manager.is_established(&addr));

    // Close the connection
    manager.mark_closed(&addr);

    // Verify state is RecentlyClosed (not removed)
    let state = manager.get_state(&addr);
    assert!(
        state.is_some(),
        "State should exist as RecentlyClosed, not be removed"
    );
    assert!(
        matches!(state, Some(ConnectionState::RecentlyClosed { .. })),
        "State must be RecentlyClosed - prevents packets from falling through"
    );

    // Verify it's not treated as unknown (which would trigger asymmetric decryption)
    assert!(!manager.is_established(&addr), "Should not be Established");
    assert!(
        manager.get_state(&addr).is_some(),
        "Should NOT return None - that would trigger asymmetric handler"
    );

    // Advance time past expiration and cleanup
    time.advance(RECENTLY_CLOSED_DURATION + Duration::from_millis(1));
    manager.cleanup_expired();

    // Now the state should be gone
    assert!(
        manager.get_state(&addr).is_none(),
        "State should be cleaned up after expiration"
    );
}

/// Regression test for #4406 — a too-short asymmetric intro payload must
/// not panic when parsed.
///
/// Asymmetric encryption to our public key does not authenticate the
/// sender (the key is public), so any peer can encrypt an arbitrarily
/// short payload to us. The outbound NAT-traversal `decrypt_asym` path
/// used to slice `decrypted.data()[..8]` / `[8..24]` with no length
/// check, so a decrypted payload shorter than `PROTOC_VERSION.len() + 16`
/// bytes triggered an index-out-of-bounds panic — a remote,
/// unauthenticated denial of service.
///
/// Two layers are exercised:
///  1. The pure `split_asym_intro_payload` bounds check, swept across
///     every length from empty up to one byte below the minimum, plus
///     the exact boundary and an over-long payload.
///  2. The full attacker path: a real keypair, a short payload encrypted
///     to the public key, then asymmetric decryption + parse — proving
///     the end-to-end flow returns `None` instead of panicking.
#[test]
fn test_short_asym_intro_packet_does_not_panic() {
    use super::{ASYM_INTRO_MIN_LEN, MAX_PACKET_SIZE, PROTOC_VERSION, split_asym_intro_payload};
    use crate::transport::crypto::TransportKeypair;
    use crate::transport::packet_data::{PacketData, UnknownEncryption};

    // Layer 1: every too-short length must return None, never panic.
    for len in 0..ASYM_INTRO_MIN_LEN {
        let payload = vec![0u8; len];
        assert!(
            split_asym_intro_payload(&payload).is_none(),
            "payload of len {len} (< {ASYM_INTRO_MIN_LEN}) must be rejected, not sliced"
        );
    }

    // Boundary: exactly the minimum length parses successfully and splits
    // into the version prefix and the 16-byte symmetric key.
    let exact: Vec<u8> = (0..ASYM_INTRO_MIN_LEN as u8).collect();
    let (protoc, key) =
        split_asym_intro_payload(&exact).expect("minimum-length payload must parse");
    assert_eq!(&protoc[..], &exact[..PROTOC_VERSION.len()]);
    assert_eq!(&key[..], &exact[PROTOC_VERSION.len()..ASYM_INTRO_MIN_LEN]);

    // Over-long payloads parse too (extra trailing bytes are ignored).
    let long = vec![7u8; ASYM_INTRO_MIN_LEN + 32];
    assert!(
        split_asym_intro_payload(&long).is_some(),
        "over-long payload must still parse"
    );

    // Layer 2: full attacker path. Encrypt a short payload to our public
    // key, decrypt it, and parse — this is exactly what an unauthenticated
    // remote peer can send to the outbound handshake path.
    let keypair = TransportKeypair::new();
    for short_len in [0usize, 1, 7, PROTOC_VERSION.len(), ASYM_INTRO_MIN_LEN - 1] {
        let short_payload = vec![0xABu8; short_len];
        let encrypted = keypair.public().encrypt(&short_payload);
        let packet = PacketData::<UnknownEncryption, MAX_PACKET_SIZE>::from_buf(&encrypted);
        let decrypted = packet
            .try_decrypt_asym(keypair.secret())
            .expect("we encrypted to our own key, so decryption must succeed");
        assert_eq!(
            decrypted.data().len(),
            short_len,
            "decrypted payload should round-trip to the original short length"
        );
        // The bug: this call previously panicked for short_len < 24.
        assert!(
            split_asym_intro_payload(decrypted.data()).is_none(),
            "short asym intro payload (len {short_len}) must be rejected without panicking"
        );
    }
}

/// Regression invariant for #3959 — the UDP listener forwarding path must
/// never block, regardless of receiver state.
///
/// Under the deleted `fast_channel` (built on `crossbeam::channel`), a
/// wedged crossbeam slot could send `try_send` into an indefinite
/// `sched_yield` spin (`Backoff::snooze`). The reproduction in production
/// required cross-thread interleaving inside crossbeam internals and is
/// not synthetically reproducible from a unit test, so this test does
/// NOT reproduce the original wedge — instead it pins the structural
/// contract that the fix establishes: the per-peer inbound `Sender`
/// returns immediately on capacity exhaustion (`Full`), without
/// blocking the listener task. The two methods exercised
/// (`try_send_established` and `try_send_gateway_handshake`) are
/// invoked from `UdpPacketsListener::listen` for every inbound packet,
/// so any future regression that reintroduces a blocking `try_send`
/// here would refreeze the node the same way.
///
/// Run as `#[tokio::test]` so the channel construction lives inside a
/// runtime context — `mpsc::channel` itself does not require one, but
/// keeping the test in a runtime keeps it forward-compatible if anyone
/// extends `ConnectionStateManager` to use async primitives later.
#[tokio::test]
async fn test_try_send_established_never_blocks_when_full() {
    use super::ConnectionStateManager;
    use super::mock_transport::MockSocket;
    use crate::simulation::VirtualTime;
    use crate::transport::packet_data::{PacketData, UnknownEncryption};
    use std::net::SocketAddr;
    use std::time::{Duration, Instant};
    use tokio::sync::mpsc;

    const CAPACITY: usize = 4;
    const ATTEMPTS: usize = 1_000;
    // Generous budget — 1k non-blocking try_sends should complete in
    // microseconds. Compare to the production wedge that spun 4 hours.
    const BUDGET: Duration = Duration::from_secs(1);

    let time = VirtualTime::new();
    let mut manager: ConnectionStateManager<MockSocket, VirtualTime> =
        ConnectionStateManager::new(time);
    let addr: SocketAddr = "127.0.0.1:8002".parse().unwrap();

    // Establish a connection with a tiny channel and no consumer ever reading from it.
    let (handshake_tx, _handshake_rx) = mpsc::channel::<PacketData<UnknownEncryption>>(CAPACITY);
    let started = manager.start_gateway_handshake(addr, handshake_tx, None);
    assert!(started.is_some(), "Should start gateway handshake");
    let (tx, _rx) = mpsc::channel::<crate::transport::peer_connection::InboundPacket>(CAPACITY);
    let completed = manager.complete_gateway_handshake(addr, started.unwrap(), tx);
    assert!(completed, "Should complete gateway handshake");

    // Build a dummy packet to forward repeatedly.
    let make_packet = || PacketData::<UnknownEncryption>::from_buf([0u8; 32]);

    let started_at = Instant::now();
    let mut sent_count = 0;
    let mut full_count = 0;
    for _ in 0..ATTEMPTS {
        match manager.try_send_established(&addr, make_packet()) {
            Ok(true) => sent_count += 1,
            Ok(false) => full_count += 1,
            Err(()) => panic!("connection unexpectedly disconnected"),
        }
    }
    let elapsed = started_at.elapsed();

    assert!(
        elapsed < BUDGET,
        "{ATTEMPTS} try_send_established calls took {elapsed:?} (budget {BUDGET:?}) — \
         the listener forwarding path must not block, regardless of receiver state"
    );
    assert!(
        sent_count <= CAPACITY,
        "Bounded channel (capacity {CAPACITY}) accepted {sent_count} messages with no consumer"
    );
    assert!(
        full_count >= ATTEMPTS - CAPACITY,
        "Expected at least {} Full results, got {full_count}",
        ATTEMPTS - CAPACITY
    );
}

/// Companion to `test_try_send_established_never_blocks_when_full` —
/// the gateway-handshake forwarding path is also invoked synchronously
/// from the listener loop (`connection_handler.rs:1352`) and was
/// equally vulnerable to the crossbeam wedge before #3959. This test
/// pins the same non-blocking invariant for that path.
#[tokio::test]
async fn test_try_send_gateway_handshake_never_blocks_when_full() {
    use super::ConnectionStateManager;
    use super::mock_transport::MockSocket;
    use crate::simulation::VirtualTime;
    use crate::transport::packet_data::{PacketData, UnknownEncryption};
    use std::net::SocketAddr;
    use std::time::{Duration, Instant};
    use tokio::sync::mpsc;

    const CAPACITY: usize = 4;
    const ATTEMPTS: usize = 1_000;
    const BUDGET: Duration = Duration::from_secs(1);

    let time = VirtualTime::new();
    let mut manager: ConnectionStateManager<MockSocket, VirtualTime> =
        ConnectionStateManager::new(time);
    let addr: SocketAddr = "127.0.0.1:8003".parse().unwrap();

    let (tx, _rx) = mpsc::channel::<PacketData<UnknownEncryption>>(CAPACITY);
    let started = manager.start_gateway_handshake(addr, tx, None);
    assert!(started.is_some(), "Should start gateway handshake");

    let make_packet = || PacketData::<UnknownEncryption>::from_buf([0u8; 32]);

    let started_at = Instant::now();
    let mut full_count = 0;
    for _ in 0..ATTEMPTS {
        match manager.try_send_gateway_handshake(&addr, make_packet()) {
            Ok(true) => {}
            Ok(false) => full_count += 1,
            Err(()) => panic!("handshake state unexpectedly missing"),
        }
    }
    let elapsed = started_at.elapsed();

    assert!(
        elapsed < BUDGET,
        "{ATTEMPTS} try_send_gateway_handshake calls took {elapsed:?} (budget {BUDGET:?})"
    );
    assert!(
        full_count >= ATTEMPTS - CAPACITY,
        "Expected at least {} Full results, got {full_count}",
        ATTEMPTS - CAPACITY
    );
}

/// Regression for #3961 — completes the trio of listener-forwarding
/// non-blocking tests with the NAT-traversal path. Like `try_send_established`
/// and `try_send_gateway_handshake`, `try_send_nat_traversal` is invoked
/// synchronously from `UdpPacketsListener::listen` for every inbound
/// packet that maps to an in-flight NAT-traversal handshake. The prior
/// implementation (`send_nat_traversal` with `.send().await`) could
/// stall the listener for every other peer if a single per-handshake
/// consumer was slow. This test pins the new non-blocking contract.
#[tokio::test]
async fn test_try_send_nat_traversal_never_blocks_when_full() {
    use super::ConnectionStateManager;
    use super::mock_transport::MockSocket;
    use crate::simulation::VirtualTime;
    use crate::transport::packet_data::{PacketData, UnknownEncryption};
    use std::net::SocketAddr;
    use std::time::{Duration, Instant};
    use tokio::sync::{mpsc, oneshot};

    const CAPACITY: usize = 4;
    const ATTEMPTS: usize = 1_000;
    const BUDGET: Duration = Duration::from_secs(1);

    let time = VirtualTime::new();
    let mut manager: ConnectionStateManager<MockSocket, VirtualTime> =
        ConnectionStateManager::new(time);
    let addr: SocketAddr = "127.0.0.1:8004".parse().unwrap();

    let (tx, _rx) = mpsc::channel::<PacketData<UnknownEncryption>>(CAPACITY);
    let (result_tx, _result_rx) = oneshot::channel();
    let started = manager.start_nat_traversal(addr, tx, result_tx);
    assert!(started, "Should start NAT traversal");

    let make_packet = || PacketData::<UnknownEncryption>::from_buf([0u8; 32]);

    let started_at = Instant::now();
    let mut full_count = 0;
    for _ in 0..ATTEMPTS {
        match manager.try_send_nat_traversal(&addr, make_packet()) {
            Ok(super::TrySendNatTraversalOutcome::Sent) => {}
            Ok(super::TrySendNatTraversalOutcome::Full) => full_count += 1,
            Ok(super::TrySendNatTraversalOutcome::Closed) => {
                panic!("receiver still alive; should not be Closed");
            }
            Err(()) => panic!("NAT traversal state unexpectedly missing"),
        }
    }
    let elapsed = started_at.elapsed();

    assert!(
        elapsed < BUDGET,
        "{ATTEMPTS} try_send_nat_traversal calls took {elapsed:?} (budget {BUDGET:?})"
    );
    assert!(
        full_count >= ATTEMPTS - CAPACITY,
        "Expected at least {} Full results, got {full_count}",
        ATTEMPTS - CAPACITY
    );
}

#[test]
fn test_gateway_connection_rate_limiter() {
    use super::GatewayConnectionRateLimiter;
    use crate::simulation::VirtualTime;
    use crate::transport::ramp::{
        GW_RAMP_PHASE1_DURATION, GW_RAMP_PHASE1_RATE, GW_RAMP_PHASE2_DURATION, GW_RAMP_PHASE2_RATE,
    };
    use std::time::Duration;

    let time = VirtualTime::new();
    // `time_source` is itself VirtualTime here, so no separate override is needed.
    let mut limiter = GatewayConnectionRateLimiter::new(time.clone(), None);

    // Phase 1: should allow GW_RAMP_PHASE1_RATE connections per second
    for _ in 0..GW_RAMP_PHASE1_RATE {
        assert!(limiter.try_accept(), "Should accept within phase 1 rate");
    }
    // Next one should be rejected
    assert!(
        !limiter.try_accept(),
        "Should reject when phase 1 rate exceeded"
    );

    // Advance past 1 second — window should reset inside try_accept
    time.advance(Duration::from_millis(1001));
    assert!(
        limiter.try_accept(),
        "Should accept after window reset in phase 1"
    );

    // An intro checked against a window is admitted or refused in that
    // window: a slot taken with a window read before the boundary does not
    // start a new one.
    let full = limiter.window();
    for _ in 1..GW_RAMP_PHASE1_RATE {
        assert!(limiter.accept_in(full));
    }
    time.advance(Duration::from_millis(1001));
    assert!(
        !limiter.accept_in(full),
        "the window the intro was checked against is full"
    );
    assert!(limiter.try_accept(), "a fresh read starts the next window");

    // Advance into phase 2 (past phase 1 boundary + past current window).
    // Use the SAME limiter to verify try_accept handles long time gaps
    // and correctly resets its sliding window across phase transitions.
    time.advance(GW_RAMP_PHASE1_DURATION);
    assert_eq!(
        limiter.current_rate_limit(),
        Some(GW_RAMP_PHASE2_RATE),
        "Should be in phase 2 after advancing past phase 1 duration"
    );

    for _ in 0..GW_RAMP_PHASE2_RATE {
        assert!(limiter.try_accept(), "Should accept within phase 2 rate");
    }
    assert!(
        !limiter.try_accept(),
        "Should reject when phase 2 rate exceeded"
    );

    // Advance into unlimited phase (past phase 2 boundary).
    // Again, same limiter instance — validates window reset over long gaps.
    time.advance(GW_RAMP_PHASE2_DURATION);
    assert_eq!(
        limiter.current_rate_limit(),
        None,
        "Should be unlimited after phase 2 duration"
    );

    // Should accept unlimited connections
    for _ in 0..1000 {
        assert!(limiter.try_accept(), "Should accept unlimited in phase 3");
    }
}

/// Regression test for the gateway admission clock used by
/// `test_thundering_herd_connect_storm` and every other SimNetwork test.
///
/// In a SimNetwork the connection handler is built with a `RealTime` source
/// (`config_listener`) plus a simulation `VirtualTime` override. The admission
/// ramp must advance on `max(real_elapsed, virtual_elapsed)` so it is correct in
/// both execution modes:
/// - **Virtual-time-driven** (the thundering-herd test advances `VirtualTime`
///   while real time barely moves): the ramp must follow the virtual clock or it
///   never progresses and admission stalls nondeterministically.
/// - **Real-time-driven** (the virtual clock is never advanced): the ramp must
///   follow the real clock or the 1-second window never resets and the gateway
///   blocks every peer after the first burst, so the network never forms.
///
/// The two halves below drive exactly one clock each (using two independently
/// controllable `VirtualTime` instances, one standing in for the real source).
/// A revert to either single clock fails one half: pure-virtual fails the
/// real-driven half, pure-real fails the virtual-driven half.
#[test]
fn test_gateway_rate_limiter_admission_clock_is_max_of_real_and_virtual() {
    use super::GatewayConnectionRateLimiter;
    use crate::simulation::VirtualTime;
    use crate::transport::ramp::{GW_RAMP_PHASE1_RATE, GW_RAMP_PHASE2_RATE};
    use std::time::Duration;

    // Drives the ramp through phase 1 -> reset -> phase 2 by advancing only the
    // named clock, asserting the OTHER clock staying frozen does not matter.
    fn drive(advance: impl Fn(&mut GatewayConnectionRateLimiter<VirtualTime>)) {
        let real = VirtualTime::new();
        let virtual_clock = VirtualTime::new();
        let mut limiter = GatewayConnectionRateLimiter::new(real, Some(virtual_clock));
        // Phase 1: exactly GW_RAMP_PHASE1_RATE admits, then throttled.
        for _ in 0..GW_RAMP_PHASE1_RATE {
            assert!(limiter.try_accept(), "phase 1 admits within rate");
        }
        assert!(
            !limiter.try_accept(),
            "phase 1 rate exhausted (no clock advanced)"
        );
        advance(&mut limiter);
    }

    // Helpers to advance one clock of the limiter under test.
    fn adv_virtual(l: &mut GatewayConnectionRateLimiter<VirtualTime>, d: Duration) {
        l.virtual_clock.as_ref().unwrap().advance(d);
    }
    fn adv_real(l: &mut GatewayConnectionRateLimiter<VirtualTime>, d: Duration) {
        l.time_source.advance(d);
    }

    // Virtual-time-driven: advancing ONLY the virtual clock ramps the limiter.
    drive(|l| {
        adv_virtual(l, Duration::from_millis(1001));
        assert!(l.try_accept(), "virtual-clock advance resets the window");
        adv_virtual(l, Duration::from_secs(31));
        assert_eq!(
            l.current_rate_limit(),
            Some(GW_RAMP_PHASE2_RATE),
            "virtual-clock advance ramps into phase 2"
        );
    });

    // Real-time-driven (the case that regressed under a virtual-only clock):
    // advancing ONLY the real clock, with the virtual clock frozen, ramps it too.
    drive(|l| {
        adv_real(l, Duration::from_millis(1001));
        assert!(l.try_accept(), "real-clock advance resets the window");
        adv_real(l, Duration::from_secs(31));
        assert_eq!(
            l.current_rate_limit(),
            Some(GW_RAMP_PHASE2_RATE),
            "real-clock advance ramps into phase 2"
        );
    });

    // Pin max() vs a hypothetical sum: advancing BOTH clocks by 20s leaves
    // effective elapsed at max(20s, 20s) = 20s, still phase 1. A sum would reach
    // 40s and report phase 2, a min would report phase 1 only because one term is
    // frozen — this both-clocks case distinguishes max from sum.
    drive(|l| {
        adv_real(l, Duration::from_secs(20));
        adv_virtual(l, Duration::from_secs(20));
        assert_eq!(
            l.current_rate_limit(),
            Some(GW_RAMP_PHASE1_RATE),
            "effective elapsed is max(20s, 20s) = 20s (phase 1), not the 40s sum"
        );
    });
}

/// The listener stamps each packet it hands to an established connection
/// with its own clock at the moment it queues it, and the stamps increase
/// with that clock (`InboundPacket::queued_nanos`, read by the inbound
/// concurrency estimate as the packet's arrival time).
#[test]
fn established_packets_are_stamped_when_queued() {
    use super::ConnectionStateManager;
    use crate::simulation::{TimeSource, VirtualTime};
    use crate::transport::packet_data::{PacketData, UnknownEncryption};
    use std::net::SocketAddr;
    use std::time::Duration;
    use tokio::net::UdpSocket;
    use tokio::sync::mpsc;

    let time = VirtualTime::new();
    let mut manager: ConnectionStateManager<UdpSocket, VirtualTime> =
        ConnectionStateManager::new(time.clone());
    let addr: SocketAddr = "127.0.0.1:8003".parse().unwrap();
    let (handshake_tx, _handshake_rx) = mpsc::channel::<PacketData<UnknownEncryption>>(4);
    let seq = manager
        .start_gateway_handshake(addr, handshake_tx, None)
        .unwrap();
    let (tx, mut rx) = mpsc::channel(4);
    assert!(manager.complete_gateway_handshake(addr, seq, tx));

    time.advance(Duration::from_millis(3));
    let first_at = time.now_nanos();
    assert_eq!(
        manager.try_send_established(&addr, PacketData::from_buf([1u8; 32])),
        Ok(true)
    );
    time.advance(Duration::from_millis(7));
    let second_at = time.now_nanos();
    assert_eq!(
        manager.try_send_established(&addr, PacketData::from_buf([2u8; 32])),
        Ok(true)
    );

    let first = rx.try_recv().expect("first packet");
    let second = rx.try_recv().expect("second packet");
    assert_eq!(first.queued_nanos, first_at);
    assert_eq!(second.queued_nanos, second_at);
    assert!(first.queued_nanos > 0 && second.queued_nanos > first.queued_nanos);
}

/// Packets a handshake buffered are forwarded in order, each stamped with the
/// clock at the moment they are forwarded. Intros are left out: a session
/// never receives one.
#[test]
fn handshake_buffered_packets_are_stamped_when_forwarded() {
    use crate::simulation::{TimeSource, VirtualTime};
    use crate::transport::crypto::{PACKET_TYPE_INTRO, PACKET_TYPE_SYMMETRIC};
    use crate::transport::packet_data::{PacketData, UnknownEncryption};
    use std::net::SocketAddr;
    use std::time::Duration;
    use tokio::sync::mpsc;

    // A packet of the given type, told apart by its second byte.
    let packet = |packet_type: u8, id: u8| {
        let mut buf = [id; 32];
        buf[0] = packet_type;
        PacketData::from_buf(buf)
    };

    let time = VirtualTime::new();
    let addr: SocketAddr = "127.0.0.1:8004".parse().unwrap();
    let (buffer_tx, mut buffer_rx) = mpsc::channel::<PacketData<UnknownEncryption>>(4);
    for (packet_type, id) in [
        (PACKET_TYPE_SYMMETRIC, 1u8),
        (PACKET_TYPE_INTRO, 9),
        (PACKET_TYPE_SYMMETRIC, 2),
    ] {
        buffer_tx.try_send(packet(packet_type, id)).expect("buffer");
    }
    let (tx, mut rx) = mpsc::channel(4);
    time.advance(Duration::from_millis(5));
    let forwarded_at = time.now_nanos();
    assert_eq!(
        super::forward_handshake_buffered(
            Some(packet(PACKET_TYPE_SYMMETRIC, 0)),
            &mut buffer_rx,
            &tx,
            &time,
            addr
        ),
        3
    );
    for id in [0u8, 1, 2] {
        let packet = rx.try_recv().expect("forwarded packet");
        assert_eq!(packet.packet.data()[1], id, "forwarded in order");
        assert_eq!(packet.queued_nanos, forwarded_at);
    }
    assert!(forwarded_at > 0);

    // A full connection channel stops the drain: only what fit is counted,
    // and the packet that did not fit is dropped, not left in the buffer.
    for id in [3u8, 4, 5] {
        buffer_tx
            .try_send(packet(PACKET_TYPE_SYMMETRIC, id))
            .expect("buffer");
    }
    let (small_tx, mut small_rx) = mpsc::channel(1);
    assert_eq!(
        super::forward_handshake_buffered(None, &mut buffer_rx, &small_tx, &time, addr),
        1
    );
    assert_eq!(small_rx.try_recv().expect("forwarded").packet.data()[1], 3);
    assert!(small_rx.try_recv().is_err());
    assert_eq!(
        buffer_rx.try_recv().expect("left in the buffer").data()[1],
        5,
        "the packet that did not fit is dropped"
    );
}
