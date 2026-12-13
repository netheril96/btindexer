//! BEP 3 / BEP 10 / BEP 9 / BEP 52 peer wire handshake and `ut_metadata` framing.

use std::io::Write as _;
use std::num::{NonZeroU8, NonZeroUsize};
use std::ops::{BitOr, BitOrAssign};

use crate::bencode::{BValue, BencodeError, KRPC_BENCODE_LIMITS, decode_exact, decode_prefix};
use crate::id::{DhtHash, NodeId};

/// Fixed length in bytes of a `BitTorrent` peer wire handshake.
pub const HANDSHAKE_LEN: usize = 68;

/// Standard BEP 9 `ut_metadata` piece size in bytes (16 KiB).
pub const METADATA_PIECE_SIZE: usize = 16_384;

/// `BitTorrent` message ID for BEP 10 extended messages.
pub const BT_EXTENDED_MSG_ID: u8 = 20;

const PROTOCOL_HEADER: &[u8; 20] = b"\x13BitTorrent protocol";

/// Errors produced when decoding or framing peer wire handshakes and BEP 9/10 payloads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum WireError {
    /// Underlying bencode decoding failed.
    #[error("bencode decode error: {0}")]
    Bencode(#[from] BencodeError),
    /// Handshake did not start with `\x13BitTorrent protocol`.
    #[error("invalid BitTorrent handshake protocol header")]
    InvalidHandshakeHeader,
    /// BEP 10 frame length overflowed `u32`.
    #[error("BEP 10 frame payload exceeds maximum 32-bit length")]
    FrameTooLarge,
    /// Decoded BEP 9/10 bencode header was not a dictionary.
    #[error("wire payload must be a bencode dictionary")]
    PayloadNotDict,
    /// Peer did not advertise `ut_metadata` (missing `m`, missing `m.ut_metadata`, or ID `0`).
    #[error("peer does not support ut_metadata")]
    UnsupportedUtMetadata,
    /// `m.ut_metadata` was non-integer, negative, or exceeded `255`.
    #[error("invalid ut_metadata extension ID")]
    InvalidUtMetadataId,
    /// Extended handshake omitted `metadata_size`.
    #[error("missing metadata_size in extended handshake")]
    MissingMetadataSize,
    /// Extended handshake `metadata_size` was non-integer or `<= 0`.
    #[error("invalid metadata_size in extended handshake")]
    InvalidMetadataSize,
    /// Extended handshake `metadata_size` exceeded the configured ceiling.
    #[error("metadata_size {size} exceeds maximum allowed {max}")]
    MetadataTooLarge {
        /// Advertised metadata size.
        size: u64,
        /// Configured ceiling.
        max: usize,
    },
    /// `ut_metadata` message was missing `msg_type` or had an unknown type (not `0`, `1`, or `2`).
    #[error("invalid or missing ut_metadata msg_type")]
    InvalidMessageType,
    /// `ut_metadata` message was missing `piece` or had a negative/overflowing piece index.
    #[error("invalid or missing ut_metadata piece index")]
    InvalidPiece,
    /// `piece` index was outside `0..num_pieces` for `metadata_size`.
    #[error("ut_metadata piece {piece} is out of range")]
    PieceOutOfRange {
        /// Out-of-range piece index.
        piece: u32,
    },
    /// `Request` (`0`) or `Reject` (`2`) carried unexpected trailing payload bytes.
    #[error("unexpected trailing bytes ({len}) on ut_metadata request/reject")]
    UnexpectedTrailingBytes {
        /// Number of trailing bytes present.
        len: usize,
    },
    /// `Data` (`1`) message omitted `total_size`.
    #[error("missing total_size in ut_metadata data message")]
    MissingTotalSize,
    /// `Data` (`1`) `total_size` was non-integer or `<= 0`.
    #[error("invalid total_size in ut_metadata data message")]
    InvalidTotalSize,
    /// `Data` (`1`) `total_size` did not match the handshake `metadata_size`.
    #[error("ut_metadata total_size mismatch: expected {expected}, got {actual}")]
    TotalSizeMismatch {
        /// Expected `metadata_size` from extended handshake.
        expected: usize,
        /// `total_size` reported in the data message.
        actual: usize,
    },
    /// `Data` (`1`) trailing payload byte length did not match [`expected_piece_len`].
    #[error("ut_metadata piece length mismatch: expected {expected} bytes, got {actual}")]
    PieceLengthMismatch {
        /// Expected piece length in bytes.
        expected: usize,
        /// Actual trailing byte length.
        actual: usize,
    },
}

/// 8-byte `BitTorrent` peer handshake reserved extension bitfield.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct ReservedBits([u8; 8]);

impl ReservedBits {
    /// All-zero reserved bits.
    pub const EMPTY: Self = Self([0; 8]);
    /// BEP 5 DHT support bit (`byte 7, 0x01`).
    pub const DHT: Self = Self([0, 0, 0, 0, 0, 0, 0, 0x01]);
    /// BEP 10 LTEP extension protocol bit (`byte 5, 0x10`).
    pub const LTEP: Self = Self([0, 0, 0, 0, 0, 0x10, 0, 0]);
    /// BEP 52 `BitTorrent` v2 support bit (`byte 7, 0x10` — bit 4).
    pub const V2: Self = Self([0, 0, 0, 0, 0, 0, 0, 0x10]);

    /// Constructs [`ReservedBits`] from a raw 8-byte array.
    #[must_use]
    pub const fn new(bytes: [u8; 8]) -> Self {
        Self(bytes)
    }

    /// Returns a shared reference to the raw 8-byte bitfield.
    #[must_use]
    pub const fn as_bytes(&self) -> &[u8; 8] {
        &self.0
    }

    /// Consumes the bitfield and returns the raw 8-byte array.
    #[must_use]
    pub const fn into_bytes(self) -> [u8; 8] {
        self.0
    }

    /// Combines two [`ReservedBits`] values with bitwise OR in `const` context.
    #[must_use]
    pub const fn or(self, other: Self) -> Self {
        Self([
            self.0[0] | other.0[0],
            self.0[1] | other.0[1],
            self.0[2] | other.0[2],
            self.0[3] | other.0[3],
            self.0[4] | other.0[4],
            self.0[5] | other.0[5],
            self.0[6] | other.0[6],
            self.0[7] | other.0[7],
        ])
    }

    /// Returns `true` if the BEP 5 DHT bit (`byte 7 & 0x01`) is set.
    #[must_use]
    pub const fn supports_dht(&self) -> bool {
        (self.0[7] & 0x01) != 0
    }

    /// Returns `true` if the BEP 10 LTEP bit (`byte 5 & 0x10`) is set.
    #[must_use]
    pub const fn supports_ltep(&self) -> bool {
        (self.0[5] & 0x10) != 0
    }

    /// Returns `true` if the BEP 52 v2 bit (`byte 7 & 0x10`) is set.
    #[must_use]
    pub const fn supports_v2(&self) -> bool {
        (self.0[7] & 0x10) != 0
    }
}

impl BitOr for ReservedBits {
    type Output = Self;

    fn bitor(self, rhs: Self) -> Self::Output {
        self.or(rhs)
    }
}

impl BitOrAssign for ReservedBits {
    fn bitor_assign(&mut self, rhs: Self) {
        *self = self.or(rhs);
    }
}

impl From<[u8; 8]> for ReservedBits {
    fn from(bytes: [u8; 8]) -> Self {
        Self(bytes)
    }
}

impl From<ReservedBits> for [u8; 8] {
    fn from(bits: ReservedBits) -> Self {
        bits.0
    }
}

/// Decoded 68-byte `BitTorrent` peer wire handshake.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Handshake {
    /// Negotiated extension reserved bits.
    pub reserved: ReservedBits,
    /// 20-byte handshake info-hash (v1 or truncated v2).
    pub info_hash: DhtHash,
    /// 20-byte remote peer ID.
    pub peer_id: NodeId,
}

/// Encodes a 68-byte `BitTorrent` peer wire handshake.
#[must_use]
pub fn encode_handshake(
    reserved: ReservedBits,
    info_hash: DhtHash,
    peer_id: NodeId,
) -> [u8; HANDSHAKE_LEN] {
    let mut out = [0u8; HANDSHAKE_LEN];
    out[..20].copy_from_slice(PROTOCOL_HEADER);
    out[20..28].copy_from_slice(reserved.as_bytes());
    out[28..48].copy_from_slice(info_hash.as_bytes());
    out[48..68].copy_from_slice(peer_id.as_bytes());
    out
}

/// Decodes and validates a 68-byte `BitTorrent` peer wire handshake.
///
/// # Errors
///
/// Returns [`WireError::InvalidHandshakeHeader`] if the first 20 bytes do not match
/// `\x13BitTorrent protocol`.
pub fn decode_handshake(buf: &[u8; HANDSHAKE_LEN]) -> Result<Handshake, WireError> {
    if &buf[..20] != PROTOCOL_HEADER {
        return Err(WireError::InvalidHandshakeHeader);
    }
    let reserved: [u8; 8] = buf[20..28]
        .try_into()
        .map_err(|_| WireError::InvalidHandshakeHeader)?;
    let info_hash: [u8; 20] = buf[28..48]
        .try_into()
        .map_err(|_| WireError::InvalidHandshakeHeader)?;
    let peer_id: [u8; 20] = buf[48..68]
        .try_into()
        .map_err(|_| WireError::InvalidHandshakeHeader)?;
    Ok(Handshake {
        reserved: ReservedBits::new(reserved),
        info_hash: DhtHash::new(info_hash),
        peer_id: NodeId::new(peer_id),
    })
}

/// Wraps an inner BEP 10 payload in `<4B BE length><id=20><ext_id><inner_payload>`.
///
/// # Errors
///
/// Returns [`WireError::FrameTooLarge`] if `inner_payload.len() + 2` overflows `u32`.
pub fn encode_bep10_frame(ext_id: u8, inner_payload: &[u8]) -> Result<Vec<u8>, WireError> {
    let frame_len = inner_payload
        .len()
        .checked_add(2)
        .and_then(|n| u32::try_from(n).ok())
        .ok_or(WireError::FrameTooLarge)?;
    let mut out = Vec::with_capacity(4 + usize::try_from(frame_len).unwrap_or(0));
    out.extend_from_slice(&frame_len.to_be_bytes());
    out.push(BT_EXTENDED_MSG_ID);
    out.push(ext_id);
    out.extend_from_slice(inner_payload);
    Ok(out)
}

/// Decoded BEP 10 extended handshake fields relevant to BEP 9 metadata fetching.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExtHandshake {
    /// Remote peer's `ut_metadata` extended message ID (`1..=255`).
    pub ut_metadata_id: NonZeroU8,
    /// Remote peer's advertised `info` dictionary byte length (`> 0`).
    pub metadata_size: NonZeroUsize,
}

/// Encodes our outbound BEP 10 extended handshake inner payload (`{"m": {"ut_metadata": id}}`).
#[must_use]
pub fn encode_ext_handshake_payload(local_ut_metadata_id: NonZeroU8) -> Vec<u8> {
    let mut out = Vec::with_capacity(32);
    let _ = write!(out, "d1:md11:ut_metadatai{}eee", local_ut_metadata_id.get());
    out
}

/// Decodes a remote peer's BEP 10 extended handshake inner payload (without the 2-byte frame prefix).
///
/// # Errors
///
/// Returns [`WireError`] when the payload is malformed, `m.ut_metadata` is missing/zero/`>255`,
/// or `metadata_size` is missing, `<= 0`, or exceeds `max_metadata_size`.
pub fn decode_ext_handshake_payload(
    inner_payload: &[u8],
    max_metadata_size: NonZeroUsize,
) -> Result<ExtHandshake, WireError> {
    let root = decode_exact(inner_payload, KRPC_BENCODE_LIMITS)?;
    if root.as_dict().is_none() {
        return Err(WireError::PayloadNotDict);
    }

    let m_dict = root
        .dict_get(b"m")
        .filter(|v| v.as_dict().is_some())
        .ok_or(WireError::UnsupportedUtMetadata)?;

    let raw_id = m_dict
        .dict_get(b"ut_metadata")
        .ok_or(WireError::UnsupportedUtMetadata)?
        .as_int()
        .ok_or(WireError::InvalidUtMetadataId)?;

    if raw_id == 0 {
        return Err(WireError::UnsupportedUtMetadata);
    }
    let id_u8 = u8::try_from(raw_id).map_err(|_| WireError::InvalidUtMetadataId)?;
    let ut_metadata_id = NonZeroU8::new(id_u8).ok_or(WireError::UnsupportedUtMetadata)?;

    let raw_size = root
        .dict_get(b"metadata_size")
        .ok_or(WireError::MissingMetadataSize)?
        .as_int()
        .ok_or(WireError::InvalidMetadataSize)?;

    if raw_size <= 0 {
        return Err(WireError::InvalidMetadataSize);
    }
    let size_u64 = u64::try_from(raw_size).map_err(|_| WireError::InvalidMetadataSize)?;
    let size_usize = usize::try_from(size_u64)
        .ok()
        .and_then(NonZeroUsize::new)
        .filter(|sz| sz.get() <= max_metadata_size.get())
        .ok_or(WireError::MetadataTooLarge {
            size: size_u64,
            max: max_metadata_size.get(),
        })?;

    Ok(ExtHandshake {
        ut_metadata_id,
        metadata_size: size_usize,
    })
}

/// Decoded BEP 9 `ut_metadata` inner payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UtMetadataMessage<'a> {
    /// Request (`msg_type == 0`) for a metadata piece.
    Request {
        /// Zero-based piece index.
        piece: u32,
    },
    /// Data (`msg_type == 1`) carrying raw piece bytes.
    Data {
        /// Zero-based piece index.
        piece: u32,
        /// Total metadata size advertised by the sender.
        total_size: NonZeroUsize,
        /// Raw piece bytes whose length equals [`expected_piece_len`].
        data: &'a [u8],
    },
    /// Reject (`msg_type == 2`) declining a piece request.
    Reject {
        /// Zero-based piece index.
        piece: u32,
    },
}

/// Computes the exact expected byte length of `piece` for a `metadata_size`-byte `info` dict.
///
/// # Errors
///
/// Returns [`WireError::PieceOutOfRange`] if `piece * 16_384 >= metadata_size`.
pub fn expected_piece_len(metadata_size: NonZeroUsize, piece: u32) -> Result<usize, WireError> {
    let offset = usize::try_from(piece)
        .ok()
        .and_then(|p| p.checked_mul(METADATA_PIECE_SIZE))
        .filter(|&off| off < metadata_size.get())
        .ok_or(WireError::PieceOutOfRange { piece })?;
    Ok((metadata_size.get() - offset).min(METADATA_PIECE_SIZE))
}

/// Encodes a BEP 9 `ut_metadata` `request` (`msg_type = 0`) inner payload.
#[must_use]
pub fn encode_ut_metadata_request_payload(piece: u32) -> Vec<u8> {
    let mut out = Vec::with_capacity(32);
    let _ = write!(out, "d8:msg_typei0e5:piecei{piece}ee");
    out
}

/// Encodes a BEP 9 `ut_metadata` `data` (`msg_type = 1`) inner payload.
#[must_use]
pub fn encode_ut_metadata_data_payload(
    piece: u32,
    total_size: NonZeroUsize,
    data: &[u8],
) -> Vec<u8> {
    let mut out = Vec::with_capacity(48 + data.len());
    let _ = write!(
        out,
        "d8:msg_typei1e5:piecei{piece}e10:total_sizei{}ee",
        total_size.get()
    );
    out.extend_from_slice(data);
    out
}

/// Encodes a BEP 9 `ut_metadata` `reject` (`msg_type = 2`) inner payload.
#[must_use]
pub fn encode_ut_metadata_reject_payload(piece: u32) -> Vec<u8> {
    let mut out = Vec::with_capacity(32);
    let _ = write!(out, "d8:msg_typei2e5:piecei{piece}ee");
    out
}

/// Decodes and validates a BEP 9 `ut_metadata` inner payload against the expected `metadata_size`.
///
/// # Errors
///
/// Returns [`WireError`] if the bencode header is invalid, `msg_type` is unknown, `piece` is
/// negative or out of range, `Request`/`Reject` carry trailing bytes, or `Data` has a missing,
/// invalid, or mismatching `total_size` or piece length.
pub fn decode_ut_metadata_payload(
    inner_payload: &[u8],
    metadata_size: NonZeroUsize,
) -> Result<UtMetadataMessage<'_>, WireError> {
    let (header, trailing) = decode_prefix(inner_payload, KRPC_BENCODE_LIMITS)?;
    if header.as_dict().is_none() {
        return Err(WireError::PayloadNotDict);
    }

    let msg_type = header
        .dict_get(b"msg_type")
        .and_then(BValue::as_int)
        .ok_or(WireError::InvalidMessageType)?;

    let raw_piece = header
        .dict_get(b"piece")
        .and_then(BValue::as_int)
        .ok_or(WireError::InvalidPiece)?;
    let piece = u32::try_from(raw_piece).map_err(|_| WireError::InvalidPiece)?;

    let expected_len = expected_piece_len(metadata_size, piece)?;

    match msg_type {
        0 => {
            if !trailing.is_empty() {
                return Err(WireError::UnexpectedTrailingBytes {
                    len: trailing.len(),
                });
            }
            Ok(UtMetadataMessage::Request { piece })
        }
        1 => {
            let raw_total = header
                .dict_get(b"total_size")
                .ok_or(WireError::MissingTotalSize)?
                .as_int()
                .ok_or(WireError::InvalidTotalSize)?;
            if raw_total <= 0 {
                return Err(WireError::InvalidTotalSize);
            }
            let total_usize =
                usize::try_from(raw_total).map_err(|_| WireError::InvalidTotalSize)?;
            if total_usize != metadata_size.get() {
                return Err(WireError::TotalSizeMismatch {
                    expected: metadata_size.get(),
                    actual: total_usize,
                });
            }
            if trailing.len() != expected_len {
                return Err(WireError::PieceLengthMismatch {
                    expected: expected_len,
                    actual: trailing.len(),
                });
            }
            Ok(UtMetadataMessage::Data {
                piece,
                total_size: metadata_size,
                data: trailing,
            })
        }
        2 => {
            if !trailing.is_empty() {
                return Err(WireError::UnexpectedTrailingBytes {
                    len: trailing.len(),
                });
            }
            Ok(UtMetadataMessage::Reject { piece })
        }
        _ => Err(WireError::InvalidMessageType),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn nz(n: usize) -> NonZeroUsize {
        NonZeroUsize::new(n).expect("non-zero")
    }

    #[test]
    fn reserved_bit_offsets_and_handshake_round_trip() {
        // Exact BEP 5 / BEP 10 / BEP 52 byte offsets
        assert_eq!(ReservedBits::DHT.as_bytes(), &[0, 0, 0, 0, 0, 0, 0, 0x01]);
        assert_eq!(ReservedBits::LTEP.as_bytes(), &[0, 0, 0, 0, 0, 0x10, 0, 0]);
        assert_eq!(ReservedBits::V2.as_bytes(), &[0, 0, 0, 0, 0, 0, 0, 0x10]);

        let combined = ReservedBits::DHT | ReservedBits::LTEP | ReservedBits::V2;
        assert_eq!(combined.as_bytes(), &[0, 0, 0, 0, 0, 0x10, 0, 0x11]);
        assert!(combined.supports_dht());
        assert!(combined.supports_ltep());
        assert!(combined.supports_v2());
        assert!(!ReservedBits::EMPTY.supports_dht());
        assert!(!ReservedBits::EMPTY.supports_ltep());
        assert!(!ReservedBits::EMPTY.supports_v2());

        let hash = DhtHash::new([0x11; 20]);
        let peer_id = NodeId::new([0x22; 20]);
        let mut wire = encode_handshake(combined, hash, peer_id);
        let decoded = decode_handshake(&wire).expect("valid handshake");
        assert_eq!(decoded.reserved, combined);
        assert_eq!(decoded.info_hash, hash);
        assert_eq!(decoded.peer_id, peer_id);

        // Header mismatch fails closed
        wire[0] = 18;
        assert_eq!(
            decode_handshake(&wire),
            Err(WireError::InvalidHandshakeHeader)
        );
        wire[0] = 19;
        wire[1] = b'b';
        assert_eq!(
            decode_handshake(&wire),
            Err(WireError::InvalidHandshakeHeader)
        );
    }

    #[test]
    fn bep10_frame_and_ext_handshake_boundaries() {
        let local_id = NonZeroU8::new(3).expect("non-zero");
        let payload = encode_ext_handshake_payload(local_id);
        assert_eq!(payload, b"d1:md11:ut_metadatai3eee");

        let frame = encode_bep10_frame(0, &payload).expect("frame ok");
        let expected_len = u32::try_from(payload.len() + 2).expect("fits u32");
        assert_eq!(&frame[..4], &expected_len.to_be_bytes());
        assert_eq!(frame[4], BT_EXTENDED_MSG_ID);
        assert_eq!(frame[5], 0);
        assert_eq!(&frame[6..], payload.as_slice());

        // Remote ext_handshake validation: ut_metadata IDs 1 & 255 accepted; 0 unsupported; -1 & 256 invalid.
        let max_meta = nz(1024 * 1024);
        for valid_id in [1u8, 255u8] {
            let wire = format!("d1:md11:ut_metadatai{valid_id}ee13:metadata_sizei16384ee");
            let hs = decode_ext_handshake_payload(wire.as_bytes(), max_meta).expect("valid hs");
            assert_eq!(hs.ut_metadata_id.get(), valid_id);
            assert_eq!(hs.metadata_size, nz(16_384));
        }

        assert_eq!(
            decode_ext_handshake_payload(b"d13:metadata_sizei100ee", max_meta),
            Err(WireError::UnsupportedUtMetadata)
        );
        assert_eq!(
            decode_ext_handshake_payload(b"d1:mdee", max_meta),
            Err(WireError::UnsupportedUtMetadata)
        );
        assert_eq!(
            decode_ext_handshake_payload(
                b"d1:md11:ut_metadatai0ee13:metadata_sizei100ee",
                max_meta
            ),
            Err(WireError::UnsupportedUtMetadata)
        );
        assert_eq!(
            decode_ext_handshake_payload(
                b"d1:md11:ut_metadatai256ee13:metadata_sizei100ee",
                max_meta
            ),
            Err(WireError::InvalidUtMetadataId)
        );
        assert_eq!(
            decode_ext_handshake_payload(
                b"d1:md11:ut_metadatai-1ee13:metadata_sizei100ee",
                max_meta
            ),
            Err(WireError::InvalidUtMetadataId)
        );

        assert_eq!(
            decode_ext_handshake_payload(b"d1:md11:ut_metadatai1eee", max_meta),
            Err(WireError::MissingMetadataSize)
        );
        assert_eq!(
            decode_ext_handshake_payload(b"d1:md11:ut_metadatai1ee13:metadata_sizei0ee", max_meta),
            Err(WireError::InvalidMetadataSize)
        );
        assert_eq!(
            decode_ext_handshake_payload(b"d1:md11:ut_metadatai1ee13:metadata_sizei-5ee", max_meta),
            Err(WireError::InvalidMetadataSize)
        );
        assert_eq!(
            decode_ext_handshake_payload(b"li1ee", max_meta),
            Err(WireError::PayloadNotDict)
        );
        assert_eq!(
            decode_ext_handshake_payload(
                b"d1:md11:ut_metadata3:abce13:metadata_sizei100ee",
                max_meta
            ),
            Err(WireError::InvalidUtMetadataId)
        );
        assert_eq!(
            decode_ext_handshake_payload(
                b"d1:md11:ut_metadatai1ee13:metadata_size3:abce",
                max_meta
            ),
            Err(WireError::InvalidMetadataSize)
        );
        assert_eq!(
            decode_ext_handshake_payload(
                b"d1:md11:ut_metadatai1ee13:metadata_sizei1048577ee",
                max_meta
            ),
            Err(WireError::MetadataTooLarge {
                size: 1_048_577,
                max: 1_048_576,
            })
        );
    }

    #[test]
    fn expected_piece_len_handles_exact_multiples_and_bounds() {
        assert_eq!(expected_piece_len(nz(1), 0), Ok(1));
        assert_eq!(
            expected_piece_len(nz(1), 1),
            Err(WireError::PieceOutOfRange { piece: 1 })
        );

        // Exact multiples of 16384 return 16384 for the final piece, never 0.
        assert_eq!(expected_piece_len(nz(16_384), 0), Ok(16_384));
        assert_eq!(
            expected_piece_len(nz(16_384), 1),
            Err(WireError::PieceOutOfRange { piece: 1 })
        );

        assert_eq!(expected_piece_len(nz(32_768), 0), Ok(16_384));
        assert_eq!(expected_piece_len(nz(32_768), 1), Ok(16_384));
        assert_eq!(
            expected_piece_len(nz(32_768), 2),
            Err(WireError::PieceOutOfRange { piece: 2 })
        );

        assert_eq!(expected_piece_len(nz(16_385), 0), Ok(16_384));
        assert_eq!(expected_piece_len(nz(16_385), 1), Ok(1));
        assert_eq!(
            expected_piece_len(nz(16_385), 2),
            Err(WireError::PieceOutOfRange { piece: 2 })
        );
        assert_eq!(
            expected_piece_len(nz(16_385), u32::MAX),
            Err(WireError::PieceOutOfRange { piece: u32::MAX })
        );
    }

    #[test]
    fn ut_metadata_messages_validation_and_truncation() {
        let meta_size = nz(16_384 + 500);

        // Request & Reject round-trips
        let request_wire = encode_ut_metadata_request_payload(1);
        assert_eq!(
            decode_ut_metadata_payload(&request_wire, meta_size),
            Ok(UtMetadataMessage::Request { piece: 1 })
        );
        let reject_wire = encode_ut_metadata_reject_payload(0);
        assert_eq!(
            decode_ut_metadata_payload(&reject_wire, meta_size),
            Ok(UtMetadataMessage::Reject { piece: 0 })
        );

        // Request & Reject reject any non-empty trailing bytes
        let mut request_with_trail = request_wire;
        request_with_trail.push(0x00);
        assert_eq!(
            decode_ut_metadata_payload(&request_with_trail, meta_size),
            Err(WireError::UnexpectedTrailingBytes { len: 1 })
        );
        let mut reject_with_trail = reject_wire;
        reject_with_trail.extend_from_slice(b"junk");
        assert_eq!(
            decode_ut_metadata_payload(&reject_with_trail, meta_size),
            Err(WireError::UnexpectedTrailingBytes { len: 4 })
        );

        // Data round-trip + byte-by-byte truncation loop
        let piece_bytes = vec![0xab; 500];
        let data_wire = encode_ut_metadata_data_payload(1, meta_size, &piece_bytes);
        assert_eq!(
            decode_ut_metadata_payload(&data_wire, meta_size),
            Ok(UtMetadataMessage::Data {
                piece: 1,
                total_size: meta_size,
                data: piece_bytes.as_slice(),
            })
        );
        for cut in 0..data_wire.len() {
            assert!(decode_ut_metadata_payload(&data_wire[..cut], meta_size).is_err());
        }

        // Data errors: missing / negative / mismatching total_size & wrong piece length
        let missing_total = b"d8:msg_typei1e5:piecei1ee".to_vec();
        assert_eq!(
            decode_ut_metadata_payload(&[missing_total, piece_bytes.clone()].concat(), meta_size),
            Err(WireError::MissingTotalSize)
        );
        let neg_total = b"d8:msg_typei1e5:piecei1e10:total_sizei-1ee".to_vec();
        assert_eq!(
            decode_ut_metadata_payload(&[neg_total, piece_bytes.clone()].concat(), meta_size),
            Err(WireError::InvalidTotalSize)
        );
        let wrong_total = encode_ut_metadata_data_payload(1, nz(16_384 + 501), &piece_bytes);
        assert_eq!(
            decode_ut_metadata_payload(&wrong_total, meta_size),
            Err(WireError::TotalSizeMismatch {
                expected: meta_size.get(),
                actual: 16_384 + 501,
            })
        );
        let too_long_data = encode_ut_metadata_data_payload(1, meta_size, &vec![0xab; 501]);
        assert_eq!(
            decode_ut_metadata_payload(&too_long_data, meta_size),
            Err(WireError::PieceLengthMismatch {
                expected: 500,
                actual: 501,
            })
        );

        // Invalid msg_type, negative piece, out-of-range piece
        assert_eq!(
            decode_ut_metadata_payload(b"d8:msg_typei3e5:piecei0ee", meta_size),
            Err(WireError::InvalidMessageType)
        );
        assert_eq!(
            decode_ut_metadata_payload(b"d8:msg_typei0e5:piecei-1ee", meta_size),
            Err(WireError::InvalidPiece)
        );
        assert_eq!(
            decode_ut_metadata_payload(&encode_ut_metadata_request_payload(2), meta_size),
            Err(WireError::PieceOutOfRange { piece: 2 })
        );
    }
}
