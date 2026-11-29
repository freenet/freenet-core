//! Transparent version-gated zstd wire compression for `NetMessage` and QUIC
//! caller-named streams.
//!
//! Two wire surfaces are covered:
//! 1. **`NetMessage` (UDP and QUIC):** `NetMessage::V1(...)` serializes with
//!    bincode variant discriminant `[0, 0, 0, 0]`. When the remote peer's
//!    negotiated version meets [`WIRE_ZSTD_MIN_VERSION`], the payload is at
//!    least [`WIRE_ZSTD_MIN_BYTES`] (strictly above `MAX_METADATA_BYTES` so
//!    embedded stream metadata and its companion `Short` message never diverge
//!    in `InboundDispatch` dedup hashes), and compression saves at least 5%
//!    and [`WIRE_ZSTD_MIN_SAVINGS_BYTES`], the sender writes
//!    [`WIRE_ZSTD_NET_MESSAGE_PREFIX`] (`[1, 0, 0, 0]`) followed by a single
//!    zstd frame of the serialized `NetMessage::V1` bytes. Receivers accept both
//!    raw `[0, 0, 0, 0]` and compressed `[1, 0, 0, 0]` frames with a strict
//!    decompressed byte ceiling and bounded zstd window (`WindowLogMax <= 20`).
//! 2. **QUIC caller-named streams (`FrameKind::StreamZstd`):** The sender
//!    writes an 8-byte big-endian `uncompressed_len` followed by a single zstd
//!    frame strictly smaller than `uncompressed_len`. The receiver rejects any
//!    frame with `header.total_len() >= uncompressed_len`, charges the inbound
//!    stream budget for `uncompressed_len` plus the bounded reorder cap, and
//!    incrementally decompresses chunks via [`ZstdStreamDecompressor`] straight
//!    into `StreamHandle`.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use zstd::stream::raw::Operation;
use zstd::zstd_safe::{self, CParameter, DParameter};

use crate::transport::peer_connection::streaming::{
    MAX_STREAM_TOTAL_BYTES, check_declared_stream_length,
};
use crate::transport::quic::framing::MAX_METADATA_BYTES;
use crate::util::blocking::offload_blocking;

/// Minimum remote protocol version required before sending zstd-compressed
/// `NetMessage` envelopes or QUIC `FrameKind::StreamZstd` frames.
///
/// Below this floor (or when the remote version is unknown), senders MUST emit
/// uncompressed frames so pre-floor peers never see an unknown prefix or QUIC
/// frame kind. Per `docs/RELEASING.md`, freeze once [`WIRE_ZSTD_SHIPPED_IN`]
/// is set.
pub(crate) const WIRE_ZSTD_MIN_VERSION: (u8, u8, u16) = (0, 2, 169);

/// Release that first shipped wire zstd decoding (`None` until cut).
///
/// Checked by `wire_zstd_floor_tracks_the_shipping_release`. Write the literal
/// tuple when shipping.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) const WIRE_ZSTD_SHIPPED_IN: Option<(u8, u8, u16)> = None;

/// 4-byte wire prefix identifying a zstd-compressed `NetMessage::V1` frame.
///
/// `NetMessage` has only one variant (`V1`, bincode little-endian u32 tag
/// `[0, 0, 0, 0]`), so `[1, 0, 0, 0]` can never collide with an uncompressed
/// `NetMessage::V1`. Note: adding a `NetMessage::V2` variant at bincode index
/// 1 would collide with this prefix; any future `NetMessage` variant must be
/// coordinated with this codec.
pub(crate) const WIRE_ZSTD_NET_MESSAGE_PREFIX: [u8; 4] = 1u32.to_le_bytes();

/// Minimum raw payload size in bytes before attempting zstd compression.
///
/// Strictly above [`MAX_METADATA_BYTES`] (1120) so any announcing `NetMessage`
/// small enough to be embedded in stream metadata is never compressed on the
/// companion `Short` path, keeping `InboundDispatch` / UDP dedup hashes
/// identical.
pub(crate) const WIRE_ZSTD_MIN_BYTES: usize = 1200;

const _: () = assert!(
    WIRE_ZSTD_MIN_BYTES > MAX_METADATA_BYTES as usize,
    "WIRE_ZSTD_MIN_BYTES must stay above MAX_METADATA_BYTES so embedded stream metadata \
     and companion Short messages always hash identically"
);

/// Minimum net byte savings (after framing overhead) required to send the
/// compressed representation instead of raw bytes.
pub(crate) const WIRE_ZSTD_MIN_SAVINGS_BYTES: usize = 64;

/// Maximum compressed/raw ratio numerator (over 100) required to send the
/// compressed representation (95 => at least 5% smaller on the wire).
pub(crate) const WIRE_ZSTD_MAX_RATIO_PCT: usize = 95;

/// Zstd compression level. Level 1 gives ~400-600 MB/s encode and ~1+ GB/s
/// decode while capturing most of the compression ratio on JSON/CBOR/WASM.
pub(crate) const WIRE_ZSTD_LEVEL: i32 = 1;

/// Maximum zstd windowLog permitted on both encode and decode (`1 << 20` =
/// 1 MiB). Prevents a crafted 6-byte zstd frame header from forcing a 128 MiB
/// (`windowLog = 27`) heap allocation inside `ZSTD_DCtx`.
pub(crate) const WIRE_ZSTD_WINDOW_LOG_MAX: u32 = 20;

/// Raw/decompressed byte threshold at or above which compression or
/// decompression is offloaded via [`offload_blocking`].
pub(crate) const WIRE_ZSTD_OFFLOAD_THRESHOLD: usize = 64 * 1024;

/// Reusable scratch buffer size for incremental QUIC stream decompression.
const STREAM_DECOMPRESS_SCRATCH_BYTES: usize = 64 * 1024;

/// Byte length of the big-endian uncompressed-length prefix on `StreamZstd`.
pub(crate) const STREAM_ZSTD_LEN_PREFIX_BYTES: usize = 8;

/// Maximum out-of-order compressed bytes buffered inside one
/// [`ZstdStreamDecompressor`] while waiting for a missing leading chunk.
/// Charged against `InboundStreamBudget` alongside `uncompressed_len`.
/// 2 MiB accommodates high-BDP single-packet loss without tearing down the
/// stream while remaining bounded inside the connection's inbound budget.
pub(crate) const MAX_ZSTD_PENDING_BYTES: usize = 2 * 1024 * 1024;

static WIRE_ZSTD_RAW_BYTES: AtomicU64 = AtomicU64::new(0);
static WIRE_ZSTD_COMPRESSED_BYTES: AtomicU64 = AtomicU64::new(0);
static WIRE_ZSTD_FRAMES_COMPRESSED: AtomicU64 = AtomicU64::new(0);
static WIRE_ZSTD_FRAMES_SKIPPED: AtomicU64 = AtomicU64::new(0);

/// Snapshot of wire zstd compression counters.
#[cfg_attr(not(test), allow(dead_code))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct WireZstdStats {
    pub raw_bytes: u64,
    pub compressed_bytes: u64,
    pub frames_compressed: u64,
    pub frames_skipped: u64,
}

#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn wire_zstd_stats() -> WireZstdStats {
    WireZstdStats {
        raw_bytes: WIRE_ZSTD_RAW_BYTES.load(Ordering::Relaxed),
        compressed_bytes: WIRE_ZSTD_COMPRESSED_BYTES.load(Ordering::Relaxed),
        frames_compressed: WIRE_ZSTD_FRAMES_COMPRESSED.load(Ordering::Relaxed),
        frames_skipped: WIRE_ZSTD_FRAMES_SKIPPED.load(Ordering::Relaxed),
    }
}

/// Pure version gate: `true` iff `remote` is known and at least
/// [`WIRE_ZSTD_MIN_VERSION`]. Fail-closed on `None`.
#[inline]
pub(crate) fn version_supports_wire_zstd(remote: Option<(u8, u8, u16)>) -> bool {
    remote.is_some_and(|v| v >= WIRE_ZSTD_MIN_VERSION)
}

/// Errors produced while decoding a zstd-compressed wire frame.
#[derive(Debug, thiserror::Error)]
pub(crate) enum WireDecompressError {
    #[error("zstd frame is empty or truncated")]
    Truncated,
    #[error("zstd decompressed payload exceeds limit ({limit} bytes)")]
    ExceedsLimit { limit: u64 },
    #[error("zstd decompressed length mismatch: expected {expected}, got {actual}")]
    LengthMismatch { expected: u64, actual: u64 },
    #[error("unexpected trailing bytes after completed zstd frame")]
    TrailingBytes,
    #[error("nested wire zstd NetMessage prefix is forbidden")]
    NestedCompression,
    #[error("out-of-order or overlapping input offset {offset} (expected >= {next_offset})")]
    InvalidOffset { offset: u64, next_offset: u64 },
    #[error("zstd reorder buffer exceeded limit ({limit} bytes)")]
    ReorderBufferFull { limit: usize },
    #[error("zstd decode error: {0}")]
    Decode(#[from] std::io::Error),
}

/// Compute the tightest safe `windowLogMax` for an output ceiling: at least
/// `10` (1 KiB, libzstd minimum) and at most [`WIRE_ZSTD_WINDOW_LOG_MAX`]
/// (1 MiB).
#[inline]
fn window_log_for_output(max_out_bytes: u64) -> u32 {
    let clamped = max_out_bytes.clamp(1024, 1u64 << WIRE_ZSTD_WINDOW_LOG_MAX);
    clamped
        .next_power_of_two()
        .trailing_zeros()
        .clamp(10, WIRE_ZSTD_WINDOW_LOG_MAX)
}

fn new_bounded_decoder(
    max_out_bytes: u64,
) -> Result<zstd::stream::raw::Decoder<'static>, WireDecompressError> {
    let mut decoder = zstd::stream::raw::Decoder::new().map_err(WireDecompressError::Decode)?;
    decoder
        .set_parameter(DParameter::WindowLogMax(window_log_for_output(
            max_out_bytes,
        )))
        .map_err(WireDecompressError::Decode)?;
    Ok(decoder)
}

fn compress_single_frame(raw: &[u8]) -> std::io::Result<Vec<u8>> {
    let mut compressor = zstd::bulk::Compressor::new(WIRE_ZSTD_LEVEL)?;
    compressor.set_parameter(CParameter::WindowLog(window_log_for_output(
        raw.len() as u64
    )))?;
    compressor.include_contentsize(true)?;
    compressor.include_checksum(true)?;
    compressor.compress(raw)
}

/// Inspect the zstd frame header for its declared `frameContentSize`, if
/// present. Returns `None` if the header is incomplete, invalid, or omits the
/// content size.
fn frame_declared_content_size(compressed: &[u8]) -> Option<u64> {
    match zstd_safe::get_frame_content_size(compressed) {
        Ok(Some(size)) => Some(size),
        _ => None,
    }
}

/// Check if `wire_len` (including framing overhead) achieves both the 5% ratio
/// and minimum absolute savings against `raw_len`.
#[inline]
fn compression_is_worthwhile(raw_len: usize, wire_len: usize) -> bool {
    if wire_len.saturating_add(WIRE_ZSTD_MIN_SAVINGS_BYTES) > raw_len {
        return false;
    }
    (wire_len as u128) * 100 <= (raw_len as u128) * (WIRE_ZSTD_MAX_RATIO_PCT as u128)
}

/// Compress a serialized `NetMessage::V1` synchronously if worthwhile.
///
/// Returns either `[1, 0, 0, 0] || zstd(raw)` or the original `raw` untouched.
pub(crate) fn maybe_compress_net_message(raw: Vec<u8>) -> Vec<u8> {
    if raw.len() < WIRE_ZSTD_MIN_BYTES {
        WIRE_ZSTD_FRAMES_SKIPPED.fetch_add(1, Ordering::Relaxed);
        return raw;
    }
    if raw.starts_with(&WIRE_ZSTD_NET_MESSAGE_PREFIX) {
        WIRE_ZSTD_FRAMES_SKIPPED.fetch_add(1, Ordering::Relaxed);
        return raw;
    }
    match compress_single_frame(&raw) {
        Ok(compressed) => {
            let wire_len = WIRE_ZSTD_NET_MESSAGE_PREFIX.len() + compressed.len();
            if compression_is_worthwhile(raw.len(), wire_len)
                && (wire_len as u64) <= MAX_STREAM_TOTAL_BYTES
            {
                WIRE_ZSTD_RAW_BYTES.fetch_add(raw.len() as u64, Ordering::Relaxed);
                WIRE_ZSTD_COMPRESSED_BYTES.fetch_add(wire_len as u64, Ordering::Relaxed);
                WIRE_ZSTD_FRAMES_COMPRESSED.fetch_add(1, Ordering::Relaxed);
                let mut out = Vec::with_capacity(wire_len);
                out.extend_from_slice(&WIRE_ZSTD_NET_MESSAGE_PREFIX);
                out.extend_from_slice(&compressed);
                out
            } else {
                WIRE_ZSTD_FRAMES_SKIPPED.fetch_add(1, Ordering::Relaxed);
                raw
            }
        }
        Err(_) => {
            WIRE_ZSTD_FRAMES_SKIPPED.fetch_add(1, Ordering::Relaxed);
            raw
        }
    }
}

/// Async version of [`maybe_compress_net_message`] that offloads large
/// payloads (`>= 64 KiB`) via [`offload_blocking`] (inline on `current_thread`
/// simulation runtimes, blocking pool in production).
pub(crate) async fn maybe_compress_net_message_async(
    raw: Vec<u8>,
) -> Result<Vec<u8>, std::io::Error> {
    if raw.len() < WIRE_ZSTD_OFFLOAD_THRESHOLD {
        return Ok(maybe_compress_net_message(raw));
    }
    offload_blocking(move || maybe_compress_net_message(raw))
        .await
        .map_err(|err| std::io::Error::other(format!("wire zstd compress task failed: {err}")))
}

/// Returns `true` if `data` carries the zstd-compressed `NetMessage` prefix.
#[inline]
pub(crate) fn is_compressed_net_message(data: &[u8]) -> bool {
    data.starts_with(&WIRE_ZSTD_NET_MESSAGE_PREFIX)
}

/// Append `slice` to `out` without ever letting `out.capacity()` overshoot
/// `max_bytes` via `Vec`'s geometric growth.
fn push_bounded(
    out: &mut Vec<u8>,
    slice: &[u8],
    max_bytes: usize,
) -> Result<(), WireDecompressError> {
    let new_len = out
        .len()
        .checked_add(slice.len())
        .ok_or(WireDecompressError::ExceedsLimit {
            limit: max_bytes as u64,
        })?;
    if new_len > max_bytes {
        return Err(WireDecompressError::ExceedsLimit {
            limit: max_bytes as u64,
        });
    }
    if new_len > out.capacity() {
        let doubled = out.capacity().saturating_mul(2).max(new_len);
        let target_cap = doubled.min(max_bytes);
        out.try_reserve_exact(target_cap - out.len())
            .map_err(|e| WireDecompressError::Decode(std::io::Error::other(e.to_string())))?;
    }
    out.extend_from_slice(slice);
    Ok(())
}

/// Bounded zstd decompression for a single frame. Enforces `WindowLogMax` and
/// rejects output > `max_bytes` without allocating an output `Vec` past
/// `max_bytes`.
pub(crate) fn decompress_bounded(
    compressed: &[u8],
    max_bytes: usize,
) -> Result<Vec<u8>, WireDecompressError> {
    if compressed.is_empty() {
        return Err(WireDecompressError::Truncated);
    }
    let declared = frame_declared_content_size(compressed);
    if let Some(size) = declared
        && size > max_bytes as u64
    {
        return Err(WireDecompressError::ExceedsLimit {
            limit: max_bytes as u64,
        });
    }
    let window_cap = declared.unwrap_or(max_bytes as u64).min(max_bytes as u64);
    let mut decoder = new_bounded_decoder(window_cap)?;
    let mut out = Vec::new();
    let mut scratch = [0u8; 16 * 1024];
    let mut input = compressed;
    let mut frame_finished = false;

    while !input.is_empty() {
        if frame_finished {
            return Err(WireDecompressError::TrailingBytes);
        }
        let status = decoder
            .run_on_buffers(input, &mut scratch)
            .map_err(WireDecompressError::Decode)?;
        input = &input[status.bytes_read..];
        if status.bytes_written > 0 {
            push_bounded(&mut out, &scratch[..status.bytes_written], max_bytes)?;
        }
        if status.remaining == 0 {
            frame_finished = true;
        } else if status.bytes_read == 0 && status.bytes_written == 0 {
            return Err(WireDecompressError::Truncated);
        }
    }

    let mut flush_iters = 0usize;
    while !frame_finished {
        flush_iters += 1;
        if flush_iters > 1024 {
            return Err(WireDecompressError::Truncated);
        }
        let status = decoder
            .run_on_buffers(&[], &mut scratch)
            .map_err(WireDecompressError::Decode)?;
        if status.bytes_written > 0 {
            push_bounded(&mut out, &scratch[..status.bytes_written], max_bytes)?;
        }
        if status.remaining == 0 {
            frame_finished = true;
        } else if status.bytes_written == 0 {
            return Err(WireDecompressError::Truncated);
        }
    }

    Ok(out)
}

/// Decompress a wire `NetMessage` frame synchronously if it carries
/// [`WIRE_ZSTD_NET_MESSAGE_PREFIX`], otherwise borrow `wire` untouched.
/// Rejects a decompressed payload that itself starts with
/// [`WIRE_ZSTD_NET_MESSAGE_PREFIX`] (nested compression).
pub(crate) fn maybe_decompress_net_message(
    wire: &[u8],
    max_bytes: usize,
) -> Result<Cow<'_, [u8]>, WireDecompressError> {
    if !is_compressed_net_message(wire) {
        return Ok(Cow::Borrowed(wire));
    }
    let body = &wire[WIRE_ZSTD_NET_MESSAGE_PREFIX.len()..];
    let decompressed = decompress_bounded(body, max_bytes)?;
    if is_compressed_net_message(&decompressed) {
        return Err(WireDecompressError::NestedCompression);
    }
    Ok(Cow::Owned(decompressed))
}

/// Async version of [`maybe_decompress_net_message`] that inspects the frame's
/// declared content size and offloads via [`offload_blocking`] whenever the
/// declared size is unknown or `>= WIRE_ZSTD_OFFLOAD_THRESHOLD`.
pub(crate) async fn maybe_decompress_net_message_async(
    wire: Vec<u8>,
    max_bytes: usize,
) -> Result<Vec<u8>, WireDecompressError> {
    if !is_compressed_net_message(&wire) {
        return Ok(wire);
    }
    let body = &wire[WIRE_ZSTD_NET_MESSAGE_PREFIX.len()..];
    let declared = frame_declared_content_size(body);
    if let Some(size) = declared
        && size > max_bytes as u64
    {
        return Err(WireDecompressError::ExceedsLimit {
            limit: max_bytes as u64,
        });
    }
    let run_inline = declared.is_some_and(|size| size < WIRE_ZSTD_OFFLOAD_THRESHOLD as u64);
    if run_inline {
        let decompressed = decompress_bounded(body, max_bytes)?;
        if is_compressed_net_message(&decompressed) {
            return Err(WireDecompressError::NestedCompression);
        }
        return Ok(decompressed);
    }
    offload_blocking(move || {
        let body = &wire[WIRE_ZSTD_NET_MESSAGE_PREFIX.len()..];
        let decompressed = decompress_bounded(body, max_bytes)?;
        if is_compressed_net_message(&decompressed) {
            return Err(WireDecompressError::NestedCompression);
        }
        Ok(decompressed)
    })
    .await
    .map_err(|err| WireDecompressError::Decode(std::io::Error::other(err.to_string())))?
}

/// Compress a caller-named QUIC stream payload synchronously into the
/// `StreamZstd` body format (`[uncompressed_len_be: 8][zstd_frame...]`).
///
/// Returns `None` if the payload is below [`WIRE_ZSTD_MIN_BYTES`] or zstd does
/// not shrink the wire payload (including the 8-byte length prefix) by at
/// least 5% and [`WIRE_ZSTD_MIN_SAVINGS_BYTES`].
pub(crate) fn try_compress_stream_payload(raw: &[u8]) -> Option<Bytes> {
    if raw.len() < WIRE_ZSTD_MIN_BYTES {
        WIRE_ZSTD_FRAMES_SKIPPED.fetch_add(1, Ordering::Relaxed);
        return None;
    }
    let uncompressed_len = raw.len() as u64;
    if check_declared_stream_length(uncompressed_len).is_err() {
        WIRE_ZSTD_FRAMES_SKIPPED.fetch_add(1, Ordering::Relaxed);
        return None;
    }
    match compress_single_frame(raw) {
        Ok(compressed) => {
            let wire_len = STREAM_ZSTD_LEN_PREFIX_BYTES + compressed.len();
            if compression_is_worthwhile(raw.len(), wire_len)
                && (wire_len as u64) <= MAX_STREAM_TOTAL_BYTES
            {
                WIRE_ZSTD_RAW_BYTES.fetch_add(uncompressed_len, Ordering::Relaxed);
                WIRE_ZSTD_COMPRESSED_BYTES.fetch_add(wire_len as u64, Ordering::Relaxed);
                WIRE_ZSTD_FRAMES_COMPRESSED.fetch_add(1, Ordering::Relaxed);
                let mut out = Vec::with_capacity(wire_len);
                out.extend_from_slice(&uncompressed_len.to_be_bytes());
                out.extend_from_slice(&compressed);
                Some(Bytes::from(out))
            } else {
                WIRE_ZSTD_FRAMES_SKIPPED.fetch_add(1, Ordering::Relaxed);
                None
            }
        }
        Err(_) => {
            WIRE_ZSTD_FRAMES_SKIPPED.fetch_add(1, Ordering::Relaxed);
            None
        }
    }
}

/// Async version of [`try_compress_stream_payload`] that offloads `>= 64 KiB`
/// payloads via [`offload_blocking`].
pub(crate) async fn try_compress_stream_payload_async(raw: Bytes) -> Option<Bytes> {
    if raw.len() < WIRE_ZSTD_OFFLOAD_THRESHOLD {
        return try_compress_stream_payload(&raw);
    }
    match offload_blocking(move || try_compress_stream_payload(&raw)).await {
        Ok(res) => res,
        Err(err) => {
            tracing::warn!(
                error = %err,
                "wire zstd stream compression task panicked; falling back to uncompressed"
            );
            None
        }
    }
}

/// Incremental, reorder-tolerant, length-bounded decompressor for QUIC
/// `FrameKind::StreamZstd` frames.
///
/// Accepts potentially out-of-order compressed slices `(rel_offset, piece)`
/// relative to the start of the zstd payload (after the 8-byte
/// `uncompressed_len` prefix). Out-of-order slices are copied into owned
/// buffers (never pinning shared quinn datagram allocations) and strictly
/// capped at `max_pending_bytes`.
pub(crate) struct ZstdStreamDecompressor {
    decoder: zstd::stream::raw::Decoder<'static>,
    pending: BTreeMap<u64, Vec<u8>>,
    pending_bytes: usize,
    max_pending_bytes: usize,
    next_in_offset: u64,
    expected_in_len: u64,
    expected_out_len: u64,
    total_out: u64,
    frame_finished: bool,
    scratch: Vec<u8>,
}

/// Failure from feeding or finishing [`ZstdStreamDecompressor`].
#[derive(Debug)]
pub(crate) enum ZstdStreamError<E> {
    Wire(WireDecompressError),
    Emit(E),
}

impl ZstdStreamDecompressor {
    #[cfg(test)]
    pub(crate) fn new(
        expected_in_len: u64,
        expected_out_len: u64,
    ) -> Result<Self, WireDecompressError> {
        Self::with_pending_cap(
            expected_in_len,
            expected_out_len,
            usize::try_from(expected_in_len)
                .unwrap_or(usize::MAX)
                .min(MAX_ZSTD_PENDING_BYTES),
        )
    }

    pub(crate) fn with_pending_cap(
        expected_in_len: u64,
        expected_out_len: u64,
        max_pending_bytes: usize,
    ) -> Result<Self, WireDecompressError> {
        let decoder = new_bounded_decoder(expected_out_len)?;
        Ok(Self {
            decoder,
            pending: BTreeMap::new(),
            pending_bytes: 0,
            max_pending_bytes,
            next_in_offset: 0,
            expected_in_len,
            expected_out_len,
            total_out: 0,
            frame_finished: false,
            scratch: vec![0u8; STREAM_DECOMPRESS_SCRATCH_BYTES],
        })
    }

    /// Push a compressed slice starting at `rel_offset` (0-based into the zstd
    /// payload) and emit any newly decompressed output slices `(out_offset,
    /// slice)` in order.
    pub(crate) fn push_piece<E>(
        &mut self,
        rel_offset: u64,
        piece: &[u8],
        mut emit: impl FnMut(u64, &[u8]) -> Result<(), E>,
    ) -> Result<(), ZstdStreamError<E>> {
        if piece.is_empty() {
            return Ok(());
        }
        let end = rel_offset
            .checked_add(piece.len() as u64)
            .ok_or(ZstdStreamError::Wire(WireDecompressError::TrailingBytes))?;
        if end > self.expected_in_len {
            return Err(ZstdStreamError::Wire(WireDecompressError::TrailingBytes));
        }
        if rel_offset < self.next_in_offset {
            return Err(ZstdStreamError::Wire(WireDecompressError::InvalidOffset {
                offset: rel_offset,
                next_offset: self.next_in_offset,
            }));
        }
        if rel_offset > self.next_in_offset {
            // Reject overlaps with existing pending neighbors even when called
            // standalone without `RangeMirror`.
            if let Some((&prev_off, prev_buf)) = self.pending.range(..=rel_offset).next_back()
                && prev_off.saturating_add(prev_buf.len() as u64) > rel_offset
            {
                return Err(ZstdStreamError::Wire(WireDecompressError::InvalidOffset {
                    offset: rel_offset,
                    next_offset: self.next_in_offset,
                }));
            }
            if let Some((&next_off, _)) = self.pending.range(rel_offset..).next()
                && end > next_off
            {
                return Err(ZstdStreamError::Wire(WireDecompressError::InvalidOffset {
                    offset: rel_offset,
                    next_offset: self.next_in_offset,
                }));
            }
            let new_pending = self.pending_bytes.saturating_add(piece.len());
            if new_pending > self.max_pending_bytes {
                return Err(ZstdStreamError::Wire(
                    WireDecompressError::ReorderBufferFull {
                        limit: self.max_pending_bytes,
                    },
                ));
            }
            self.pending.insert(rel_offset, piece.to_vec());
            self.pending_bytes = new_pending;
            return Ok(());
        }

        // Reject overlap between this contiguous piece and the first pending entry.
        if let Some((&first_pending, _)) = self.pending.first_key_value()
            && end > first_pending
        {
            return Err(ZstdStreamError::Wire(WireDecompressError::InvalidOffset {
                offset: rel_offset,
                next_offset: self.next_in_offset,
            }));
        }

        self.decompress_contiguous(piece, &mut emit)?;
        self.next_in_offset = end;

        while let Some((&off, _)) = self.pending.first_key_value() {
            if off < self.next_in_offset {
                return Err(ZstdStreamError::Wire(WireDecompressError::InvalidOffset {
                    offset: off,
                    next_offset: self.next_in_offset,
                }));
            }
            if off > self.next_in_offset {
                break;
            }
            // Infallible: `first_key_value()` just returned `Some`.
            let (_, next_piece) = self
                .pending
                .pop_first()
                .expect("pending is non-empty after first_key_value");
            let next_len = next_piece.len();
            self.pending_bytes = self.pending_bytes.saturating_sub(next_len);
            self.decompress_contiguous(&next_piece, &mut emit)?;
            self.next_in_offset += next_len as u64;
        }
        Ok(())
    }

    fn decompress_contiguous<E>(
        &mut self,
        mut input: &[u8],
        emit: &mut impl FnMut(u64, &[u8]) -> Result<(), E>,
    ) -> Result<(), ZstdStreamError<E>> {
        while !input.is_empty() {
            if self.frame_finished {
                return Err(ZstdStreamError::Wire(WireDecompressError::TrailingBytes));
            }
            let status = self
                .decoder
                .run_on_buffers(input, &mut self.scratch)
                .map_err(|e| ZstdStreamError::Wire(WireDecompressError::Decode(e)))?;
            input = &input[status.bytes_read..];
            if status.bytes_written > 0 {
                let out_offset = self.total_out;
                let new_total = self
                    .total_out
                    .checked_add(status.bytes_written as u64)
                    .ok_or(ZstdStreamError::Wire(WireDecompressError::ExceedsLimit {
                        limit: self.expected_out_len,
                    }))?;
                if new_total > self.expected_out_len {
                    return Err(ZstdStreamError::Wire(WireDecompressError::ExceedsLimit {
                        limit: self.expected_out_len,
                    }));
                }
                emit(out_offset, &self.scratch[..status.bytes_written])
                    .map_err(ZstdStreamError::Emit)?;
                self.total_out = new_total;
            }
            if status.remaining == 0 {
                self.frame_finished = true;
            } else if status.bytes_read == 0 && status.bytes_written == 0 {
                return Err(ZstdStreamError::Wire(WireDecompressError::Truncated));
            }
        }
        Ok(())
    }

    /// Finalize after all compressed bytes have been pushed, flushing any
    /// remaining buffered decoder output and checking exact input/output sizes.
    pub(crate) fn finish<E>(
        &mut self,
        mut emit: impl FnMut(u64, &[u8]) -> Result<(), E>,
    ) -> Result<(), ZstdStreamError<E>> {
        if !self.pending.is_empty() || self.next_in_offset != self.expected_in_len {
            return Err(ZstdStreamError::Wire(WireDecompressError::Truncated));
        }
        let mut flush_iters = 0usize;
        while !self.frame_finished {
            flush_iters += 1;
            if flush_iters > 1024 {
                return Err(ZstdStreamError::Wire(WireDecompressError::Truncated));
            }
            let status = self
                .decoder
                .run_on_buffers(&[], &mut self.scratch)
                .map_err(|e| ZstdStreamError::Wire(WireDecompressError::Decode(e)))?;
            if status.bytes_written > 0 {
                let out_offset = self.total_out;
                let new_total = self
                    .total_out
                    .checked_add(status.bytes_written as u64)
                    .ok_or(ZstdStreamError::Wire(WireDecompressError::ExceedsLimit {
                        limit: self.expected_out_len,
                    }))?;
                if new_total > self.expected_out_len {
                    return Err(ZstdStreamError::Wire(WireDecompressError::ExceedsLimit {
                        limit: self.expected_out_len,
                    }));
                }
                emit(out_offset, &self.scratch[..status.bytes_written])
                    .map_err(ZstdStreamError::Emit)?;
                self.total_out = new_total;
            }
            if status.remaining == 0 {
                self.frame_finished = true;
            } else if status.bytes_written == 0 {
                return Err(ZstdStreamError::Wire(WireDecompressError::Truncated));
            }
        }
        if self.total_out != self.expected_out_len {
            return Err(ZstdStreamError::Wire(WireDecompressError::LengthMismatch {
                expected: self.expected_out_len,
                actual: self.total_out,
            }));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::message::{NeighborHostingMessage, NetMessage, NetMessageV1};
    use freenet_stdlib::prelude::ContractInstanceId;

    fn own_crate_version() -> (u8, u8, u16) {
        let v = env!("CARGO_PKG_VERSION");
        let mut it = v.split('.');
        let major = it.next().unwrap().parse().expect("major");
        let minor = it.next().unwrap().parse().expect("minor");
        let patch = it
            .next()
            .unwrap()
            .split(['-', '+'])
            .next()
            .unwrap()
            .parse()
            .expect("patch");
        (major, minor, patch)
    }

    #[test]
    fn wire_zstd_version_gate_fails_closed() {
        assert!(!version_supports_wire_zstd(None));
        assert!(!version_supports_wire_zstd(Some((0, 2, 168))));
        assert!(version_supports_wire_zstd(Some(WIRE_ZSTD_MIN_VERSION)));
        assert!(version_supports_wire_zstd(Some((0, 3, 0))));
    }

    #[test]
    fn wire_zstd_floor_tracks_the_shipping_release() {
        let current = own_crate_version();
        match WIRE_ZSTD_SHIPPED_IN {
            None => assert!(
                WIRE_ZSTD_MIN_VERSION > current,
                "WIRE_ZSTD_MIN_VERSION is {WIRE_ZSTD_MIN_VERSION:?} but crate is at {current:?} \
                 and WIRE_ZSTD_SHIPPED_IN is None. Set WIRE_ZSTD_SHIPPED_IN = Some({WIRE_ZSTD_MIN_VERSION:?}) \
                 if shipping in this release, or raise the floor."
            ),
            Some(shipped) => {
                assert_eq!(
                    shipped, WIRE_ZSTD_MIN_VERSION,
                    "WIRE_ZSTD_SHIPPED_IN ({shipped:?}) must EQUAL WIRE_ZSTD_MIN_VERSION ({WIRE_ZSTD_MIN_VERSION:?})"
                );
                let next = (current.0, current.1, current.2 + 1);
                assert!(
                    shipped <= next,
                    "WIRE_ZSTD_SHIPPED_IN {shipped:?} is beyond the next release {next:?}"
                );
            }
        }
    }

    #[test]
    fn wire_zstd_floor_stays_above_every_release_without_the_variants() {
        const LAST_RELEASE_WITHOUT_VARIANTS: (u8, u8, u16) = (0, 2, 168);
        assert!(
            WIRE_ZSTD_MIN_VERSION > LAST_RELEASE_WITHOUT_VARIANTS,
            "WIRE_ZSTD_MIN_VERSION ({WIRE_ZSTD_MIN_VERSION:?}) must stay strictly above {LAST_RELEASE_WITHOUT_VARIANTS:?}"
        );
    }

    #[test]
    fn real_net_message_v1_prefix_and_round_trip() {
        // Real NetMessage::V1 containing many contracts (> WIRE_ZSTD_MIN_BYTES).
        let contracts: Vec<ContractInstanceId> = (0u8..120)
            .map(|i| ContractInstanceId::new([i % 4; 32]))
            .collect();
        let msg = NetMessage::V1(NetMessageV1::NeighborHosting {
            message: NeighborHostingMessage::HostingStateResponse {
                contracts: contracts.clone(),
            },
        });
        let raw = bincode::serialize(&msg).expect("serialize");
        assert!(
            raw.starts_with(&[0, 0, 0, 0]),
            "NetMessage::V1 must start with bincode discriminant [0,0,0,0]"
        );
        assert!(raw.len() >= WIRE_ZSTD_MIN_BYTES);

        let before = wire_zstd_stats();
        let wire = maybe_compress_net_message(raw.clone());
        let after = wire_zstd_stats();
        assert!(is_compressed_net_message(&wire));
        assert!(wire.len() < raw.len() / 5);
        assert!(after.frames_compressed > before.frames_compressed);
        assert!(after.raw_bytes >= before.raw_bytes + raw.len() as u64);
        assert!(after.compressed_bytes >= before.compressed_bytes + wire.len() as u64);

        let decoded_bytes =
            maybe_decompress_net_message(&wire, MAX_STREAM_TOTAL_BYTES as usize).unwrap();
        assert_eq!(decoded_bytes.as_ref(), raw.as_slice());
        let round_tripped: NetMessage = bincode::deserialize(&decoded_bytes).expect("decode");
        assert_eq!(format!("{round_tripped}"), format!("{msg}"));
    }

    #[test]
    fn net_message_skips_metadata_sized_and_incompressible_payloads() {
        // Any payload <= MAX_METADATA_BYTES (1120) must stay uncompressed so
        // embedded stream metadata and companion Short hashes never diverge.
        let before = wire_zstd_stats();
        let mut meta_sized = vec![0u8; 4];
        meta_sized.resize(MAX_METADATA_BYTES as usize, b'A');
        let meta_wire = maybe_compress_net_message(meta_sized.clone());
        assert!(!is_compressed_net_message(&meta_wire));
        assert_eq!(meta_wire, meta_sized);
        assert!(wire_zstd_stats().frames_skipped > before.frames_skipped);

        // Incompressible pseudo-random payload (>= WIRE_ZSTD_MIN_BYTES) stays uncompressed.
        let mut rng_state = 0x1234_5678_9abc_def0u64;
        let mut random_bytes = vec![0u8; 4096];
        for b in &mut random_bytes[4..] {
            rng_state = rng_state.wrapping_mul(6364136223846793005).wrapping_add(1);
            *b = (rng_state >> 33) as u8;
        }
        let rand_wire = maybe_compress_net_message(random_bytes.clone());
        assert!(!is_compressed_net_message(&rand_wire));
        assert_eq!(rand_wire, random_bytes);
    }

    #[test]
    fn rejects_nested_compression_prefix() {
        let inner_raw = vec![0u8; 4096];
        let inner_wire = maybe_compress_net_message(inner_raw);
        assert!(is_compressed_net_message(&inner_wire));

        // Manually wrap a second layer of [1,0,0,0] || zstd(...).
        let outer_compressed = compress_single_frame(&inner_wire).unwrap();
        let mut double_wire = Vec::with_capacity(4 + outer_compressed.len());
        double_wire.extend_from_slice(&WIRE_ZSTD_NET_MESSAGE_PREFIX);
        double_wire.extend_from_slice(&outer_compressed);

        let err = maybe_decompress_net_message(&double_wire, MAX_STREAM_TOTAL_BYTES as usize)
            .unwrap_err();
        assert!(matches!(err, WireDecompressError::NestedCompression));
    }

    #[test]
    fn rejects_128mib_window_log_header_dos() {
        // Crafted 9-byte valid zstd frame header with window descriptor 0x88
        // (windowLog = 27 => 128 MiB allocation in uncapped libzstd) and a
        // 1-byte raw block ('x').
        let dos_frame: [u8; 9] = [0x28, 0xb5, 0x2f, 0xfd, 0x00, 0x88, 0x09, 0x00, 0x00];
        let mut full_frame = dos_frame.to_vec();
        full_frame.push(b'x');

        // Rejected by decompress_bounded even with a large output ceiling.
        let err = decompress_bounded(&full_frame, MAX_STREAM_TOTAL_BYTES as usize).unwrap_err();
        assert!(matches!(err, WireDecompressError::Decode(_)), "{err:?}");

        // Rejected by ZstdStreamDecompressor for a 1-byte stream.
        let mut dec = ZstdStreamDecompressor::new(full_frame.len() as u64, 1).unwrap();
        let res = dec.push_piece(0, &full_frame, |_, _| Ok::<(), ()>(()));
        assert!(
            matches!(
                res,
                Err(ZstdStreamError::Wire(WireDecompressError::Decode(_)))
            ),
            "{res:?}"
        );
    }

    #[test]
    fn decompress_bounded_rejects_zip_bomb_and_corrupt_and_trailing() {
        let bomb_raw = vec![0u8; 4 * 1024 * 1024];
        let bomb_zstd = compress_single_frame(&bomb_raw).unwrap();
        assert!(bomb_zstd.len() < 4096);

        let err = decompress_bounded(&bomb_zstd, 64 * 1024).unwrap_err();
        assert!(matches!(
            err,
            WireDecompressError::ExceedsLimit { limit: 65536 }
        ));

        // Frame without declared content size (using a small windowLog <= 16
        // so it passes WindowLogMax and exercises the output ceiling guard)
        // must be rejected with ExceedsLimit without allocating past max_bytes.
        let mut compressor = zstd::bulk::Compressor::new(WIRE_ZSTD_LEVEL).unwrap();
        compressor.set_parameter(CParameter::WindowLog(12)).unwrap();
        compressor.include_contentsize(false).unwrap();
        let streaming_bomb = compressor.compress(&bomb_raw).unwrap();
        let err2 = decompress_bounded(&streaming_bomb, 64 * 1024).unwrap_err();
        assert!(matches!(
            err2,
            WireDecompressError::ExceedsLimit { limit: 65536 }
        ));

        let truncated = &bomb_zstd[..bomb_zstd.len() / 2];
        assert!(decompress_bounded(truncated, 8 * 1024 * 1024).is_err());

        let mut with_trailing = bomb_zstd.clone();
        with_trailing.extend_from_slice(b"junk");
        let err = decompress_bounded(&with_trailing, 8 * 1024 * 1024).unwrap_err();
        assert!(matches!(err, WireDecompressError::TrailingBytes));

        assert!(decompress_bounded(b"not a zstd frame", 1024).is_err());
    }

    #[test]
    fn stream_decompressor_handles_byte_by_byte_and_out_of_order_chunks() {
        let raw: Vec<u8> = (0..200_000).map(|i| ((i / 17) ^ (i % 7)) as u8).collect();
        let wire = try_compress_stream_payload(&raw).expect("payload should compress");
        let declared_len = u64::from_be_bytes(wire[..8].try_into().unwrap());
        assert_eq!(declared_len as usize, raw.len());
        let compressed = wire.slice(8..);
        assert!(compressed.len() < raw.len() / 2);

        // 1. Byte-by-byte in order.
        let mut dec = ZstdStreamDecompressor::new(compressed.len() as u64, declared_len).unwrap();
        let mut out = Vec::new();
        for (i, &b) in compressed.iter().enumerate() {
            dec.push_piece(i as u64, &[b], |off, slice| {
                assert_eq!(off as usize, out.len());
                out.extend_from_slice(slice);
                Ok::<(), ()>(())
            })
            .unwrap();
        }
        dec.finish(|off, slice| {
            assert_eq!(off as usize, out.len());
            out.extend_from_slice(slice);
            Ok::<(), ()>(())
        })
        .unwrap();
        assert_eq!(out, raw);

        // 2. Out-of-order chunks (reversed 512-byte chunks).
        let mut dec2 = ZstdStreamDecompressor::new(compressed.len() as u64, declared_len).unwrap();
        let mut out2 = Vec::new();
        let chunks: Vec<(u64, &[u8])> = compressed
            .chunks(512)
            .enumerate()
            .map(|(idx, c)| ((idx * 512) as u64, c))
            .collect();
        for (off, chunk) in chunks.into_iter().rev() {
            dec2.push_piece(off, chunk, |out_off, slice| {
                assert_eq!(out_off as usize, out2.len());
                out2.extend_from_slice(slice);
                Ok::<(), ()>(())
            })
            .unwrap();
        }
        dec2.finish(|out_off, slice| {
            assert_eq!(out_off as usize, out2.len());
            out2.extend_from_slice(slice);
            Ok::<(), ()>(())
        })
        .unwrap();
        assert_eq!(out2, raw);
    }

    #[test]
    fn stream_decompressor_enforces_pending_cap_and_overlap_and_zip_bomb() {
        let raw = vec![0x42u8; 512 * 1024];
        let compressed = compress_single_frame(&raw).unwrap();

        // Zip bomb with small windowLog (passes WindowLogMax = 12, then
        // triggers ExceedsLimit during output streaming): fails immediately.
        let mut small_win = zstd::bulk::Compressor::new(WIRE_ZSTD_LEVEL).unwrap();
        small_win.set_parameter(CParameter::WindowLog(12)).unwrap();
        small_win.include_contentsize(false).unwrap();
        let bomb_compressed = small_win.compress(&raw).unwrap();
        let mut dec = ZstdStreamDecompressor::new(bomb_compressed.len() as u64, 4096).unwrap();
        let res = dec.push_piece(0, &bomb_compressed, |_, _| Ok::<(), ()>(()));
        assert!(matches!(
            res,
            Err(ZstdStreamError::Wire(WireDecompressError::ExceedsLimit {
                limit: 4096
            }))
        ));

        // Declared larger than actual -> fails on finish with LengthMismatch.
        let mut dec2 =
            ZstdStreamDecompressor::new(compressed.len() as u64, (raw.len() + 10) as u64).unwrap();
        dec2.push_piece(0, &compressed, |_, _| Ok::<(), ()>(()))
            .unwrap();
        let res2 = dec2.finish(|_, _| Ok::<(), ()>(()));
        assert!(matches!(
            res2,
            Err(ZstdStreamError::Wire(
                WireDecompressError::LengthMismatch { .. }
            ))
        ));

        // Reorder buffer cap enforcement (withhold offset 0).
        let mut dec3 = ZstdStreamDecompressor::with_pending_cap(10_000, 20_000, 128).unwrap();
        dec3.push_piece(10, &[0u8; 100], |_, _| Ok::<(), ()>(()))
            .unwrap();
        let cap_err = dec3.push_piece(110, &[0u8; 50], |_, _| Ok::<(), ()>(()));
        assert!(matches!(
            cap_err,
            Err(ZstdStreamError::Wire(
                WireDecompressError::ReorderBufferFull { limit: 128 }
            ))
        ));

        // Overlapping pending slices rejected even standalone.
        let mut dec4 = ZstdStreamDecompressor::with_pending_cap(10_000, 20_000, 1024).unwrap();
        dec4.push_piece(10, &[0u8; 20], |_, _| Ok::<(), ()>(()))
            .unwrap();
        let overlap_err = dec4.push_piece(25, &[0u8; 10], |_, _| Ok::<(), ()>(()));
        assert!(matches!(
            overlap_err,
            Err(ZstdStreamError::Wire(
                WireDecompressError::InvalidOffset { .. }
            ))
        ));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn async_helpers_round_trip_deterministically_on_current_thread() {
        let mut raw = vec![0u8; 4];
        raw.extend_from_slice(&b"deterministic-simulation-payload\n".repeat(3000));
        assert!(raw.len() >= WIRE_ZSTD_OFFLOAD_THRESHOLD);

        let wire = maybe_compress_net_message_async(raw.clone()).await.unwrap();
        assert!(is_compressed_net_message(&wire));

        let decoded = maybe_decompress_net_message_async(wire, MAX_STREAM_TOTAL_BYTES as usize)
            .await
            .unwrap();
        assert_eq!(decoded, raw);

        let stream_wire = try_compress_stream_payload_async(Bytes::from(raw.clone()))
            .await
            .expect("large compressible stream should compress");
        assert!(stream_wire.len() < raw.len() / 5);
    }
}
