//! Single definition of which handshake floors the wire format can carry,
//! shared by `build.rs` (rejects bad builds) and `version_cmp::encode_wire`
//! (the encoder), so the two cannot drift. See `version_cmp.rs` for the layout.

/// First release that decodes wire format 2 (cross-series handshake floor, #6189).
///
/// Releases before this one cannot decode format 2: they interpret the packed
/// floor bytes as a large patch in the sender's series and reject the handshake.
/// A cross-series build (for example 1.0.0 with a 0.2.N floor) must declare a
/// floor at or above this release so the declared floor matches the peers that
/// can actually connect.
#[allow(dead_code)] // Used by build.rs and version_cmp::tests; not called in library runtime.
pub const FORMAT_2_BRIDGE_MIN_FLOOR: (u8, u8, u16) = (0, 2, 157);

/// `Ok(())` if `floor` is a valid min-compatible version for `version`.
///
/// A floor in the same major.minor series is always encodable (wire format 1).
/// A floor in a different series uses wire format 2, which needs the floor
/// major at most one below ours, minor < 64 and patch < 256.
pub const fn check_floor(version: (u8, u8, u16), floor: (u8, u8, u16)) -> Result<(), &'static str> {
    let (major, minor, patch) = version;
    let (f_major, f_minor, f_patch) = floor;
    if f_major > major
        || (f_major == major && f_minor > minor)
        || (f_major == major && f_minor == minor && f_patch > patch)
    {
        return Err("min_compatible must not exceed the version");
    }
    if f_major == major && f_minor == minor {
        return Ok(());
    }
    if major - f_major > 1 || f_minor > 63 || f_patch > 255 {
        return Err(
            "cross-series min_compatible must have a major at most one below the version, \
             minor < 64 and patch < 256",
        );
    }
    Ok(())
}

/// Build-time check for `CARGO_PKG_VERSION` and `min-compatible-version`.
///
/// Checks wire representability via [`check_floor`] and rejects any cross-series
/// build whose floor is below [`FORMAT_2_BRIDGE_MIN_FLOOR`], because pre-bridge
/// binaries (0.2.156 and earlier) cannot decode wire format 2 and reject the
/// build regardless of its declared floor.
#[allow(dead_code)] // Used by build.rs and version_cmp::tests; not called in library runtime.
pub const fn check_build_floor(
    version: (u8, u8, u16),
    floor: (u8, u8, u16),
) -> Result<(), &'static str> {
    if let Err(why) = check_floor(version, floor) {
        return Err(why);
    }
    let (major, minor, _) = version;
    let (f_major, f_minor, f_patch) = floor;
    let (bm, bn, bp) = FORMAT_2_BRIDGE_MIN_FLOOR;
    let below_bridge = f_major < bm
        || (f_major == bm && f_minor < bn)
        || (f_major == bm && f_minor == bn && f_patch < bp);
    if (f_major != major || f_minor != minor) && below_bridge {
        return Err(
            "cross-series min_compatible must be at least 0.2.157 (first release that decodes \
             wire format 2)",
        );
    }
    Ok(())
}
