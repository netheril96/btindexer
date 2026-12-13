//! Core 160-bit DHT and `BitTorrent` identifier newtypes.

use std::fmt;
use std::str::FromStr;

/// Error returned when parsing a fixed-length hexadecimal identifier fails.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum HexParseError {
    /// Input byte length did not match the expected hexadecimal character count.
    #[error("invalid hex length: expected {expected} characters, got {actual}")]
    InvalidLength {
        /// Expected number of ASCII hex characters.
        expected: usize,
        /// Actual byte length of the input string.
        actual: usize,
    },
    /// Input contained a non-hexadecimal byte at `index`.
    #[error("invalid hex byte 0x{byte:02x} at index {index}")]
    InvalidHexChar {
        /// Zero-based byte offset of the invalid character.
        index: usize,
        /// The invalid byte encountered.
        byte: u8,
    },
}

/// Error returned when converting a byte slice into a fixed-size identifier fails.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("invalid byte slice length: expected {expected} bytes, got {actual}")]
pub struct SliceLengthError {
    /// Expected byte slice length.
    pub expected: usize,
    /// Actual byte slice length provided.
    pub actual: usize,
}

const fn decode_hex_nibble(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

pub(crate) fn parse_hex_array<const N: usize>(input: &str) -> Result<[u8; N], HexParseError> {
    let bytes = input.as_bytes();
    let expected = N * 2;
    if bytes.len() != expected {
        return Err(HexParseError::InvalidLength {
            expected,
            actual: bytes.len(),
        });
    }

    let mut out = [0u8; N];
    for (i, dst) in out.iter_mut().enumerate() {
        let hi_idx = i * 2;
        let lo_idx = hi_idx + 1;
        let hi = decode_hex_nibble(bytes[hi_idx]).ok_or(HexParseError::InvalidHexChar {
            index: hi_idx,
            byte: bytes[hi_idx],
        })?;
        let lo = decode_hex_nibble(bytes[lo_idx]).ok_or(HexParseError::InvalidHexChar {
            index: lo_idx,
            byte: bytes[lo_idx],
        })?;
        *dst = (hi << 4) | lo;
    }
    Ok(out)
}

pub(crate) fn format_hex_lower(bytes: &[u8], f: &mut fmt::Formatter<'_>) -> fmt::Result {
    for &byte in bytes {
        write!(f, "{byte:02x}")?;
    }
    Ok(())
}

macro_rules! impl_hex_id_newtype {
    ($name:ident, $len:literal) => {
        impl $name {
            /// All-zero identifier constant.
            pub const ZERO: Self = Self([0u8; $len]);

            /// Constructs an identifier from a raw byte array.
            #[must_use]
            pub const fn new(bytes: [u8; $len]) -> Self {
                Self(bytes)
            }

            /// Returns a shared reference to the underlying bytes.
            #[must_use]
            pub const fn as_bytes(&self) -> &[u8; $len] {
                &self.0
            }

            /// Consumes the identifier and returns the underlying byte array.
            #[must_use]
            pub const fn into_bytes(self) -> [u8; $len] {
                self.0
            }
        }

        impl From<[u8; $len]> for $name {
            fn from(bytes: [u8; $len]) -> Self {
                Self(bytes)
            }
        }

        impl From<$name> for [u8; $len] {
            fn from(value: $name) -> Self {
                value.0
            }
        }

        impl AsRef<[u8]> for $name {
            fn as_ref(&self) -> &[u8] {
                &self.0
            }
        }

        impl TryFrom<&[u8]> for $name {
            type Error = $crate::id::SliceLengthError;

            fn try_from(slice: &[u8]) -> Result<Self, Self::Error> {
                let bytes: [u8; $len] =
                    slice.try_into().map_err(|_| $crate::id::SliceLengthError {
                        expected: $len,
                        actual: slice.len(),
                    })?;
                Ok(Self(bytes))
            }
        }

        impl FromStr for $name {
            type Err = HexParseError;

            fn from_str(s: &str) -> Result<Self, Self::Err> {
                parse_hex_array::<$len>(s).map(Self)
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                format_hex_lower(&self.0, f)
            }
        }
    };
}

pub(crate) use impl_hex_id_newtype;

/// 160-bit Kademlia DHT node identifier.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct NodeId([u8; 20]);

/// 160-bit DHT lookup key (either a v1 info-hash or the truncated 20-byte prefix of a v2 info-hash).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DhtHash([u8; 20]);

/// 160-bit big-endian XOR metric distance between two [`NodeId`]s.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct XorDistance([u8; 20]);

impl_hex_id_newtype!(NodeId, 20);
impl_hex_id_newtype!(DhtHash, 20);
impl_hex_id_newtype!(XorDistance, 20);

impl NodeId {
    /// Computes the Kademlia XOR distance between `self` and `other`.
    #[must_use]
    pub fn xor_distance(&self, other: &Self) -> XorDistance {
        let mut out = [0u8; 20];
        for (dst, (&a, &b)) in out.iter_mut().zip(self.0.iter().zip(other.0.iter())) {
            *dst = a ^ b;
        }
        XorDistance(out)
    }
}

impl XorDistance {
    /// Returns the 0-based Kademlia routing bucket index (`0..=159`), or `None` when distance is zero.
    ///
    /// Bit `0` corresponds to the least-significant bit (distance `1`), and bit `159` corresponds
    /// to the most-significant bit (`0x8000...`).
    #[must_use]
    pub fn bucket_index(&self) -> Option<u8> {
        for (byte_idx, &byte) in self.0.iter().enumerate() {
            if byte != 0 {
                // `byte_idx < 20` and `byte.leading_zeros() < 8`, so `leading_zeros <= 159`.
                #[allow(clippy::cast_possible_truncation)]
                let leading_zeros = (byte_idx as u8) * 8 + byte.leading_zeros() as u8;
                return Some(159 - leading_zeros);
            }
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hex_parse_and_display_round_trip() {
        let upper = "0123456789ABCDEF0123456789ABCDEF01234567";
        let mixed = "0123456789AbCdEf0123456789aBcDeF01234567";
        let lower = "0123456789abcdef0123456789abcdef01234567";

        let id_upper: NodeId = upper.parse().expect("valid uppercase hex");
        let id_mixed: NodeId = mixed.parse().expect("valid mixed-case hex");
        let id_lower: NodeId = lower.parse().expect("valid lowercase hex");

        assert_eq!(id_upper, id_mixed);
        assert_eq!(id_mixed, id_lower);
        assert_eq!(id_upper.to_string(), lower);

        let dht: DhtHash = upper.parse().expect("valid DhtHash hex");
        assert_eq!(dht.to_string(), lower);
        assert_eq!(dht.as_bytes(), id_lower.as_bytes());
    }

    #[test]
    fn hex_parse_rejects_bad_lengths_and_chars() {
        assert_eq!(
            "".parse::<NodeId>(),
            Err(HexParseError::InvalidLength {
                expected: 40,
                actual: 0,
            })
        );
        assert_eq!(
            "0".repeat(39).parse::<NodeId>(),
            Err(HexParseError::InvalidLength {
                expected: 40,
                actual: 39,
            })
        );
        assert_eq!(
            "0".repeat(41).parse::<NodeId>(),
            Err(HexParseError::InvalidLength {
                expected: 40,
                actual: 41,
            })
        );

        let mut bad = "0".repeat(40);
        bad.replace_range(7..8, "g");
        assert_eq!(
            bad.parse::<DhtHash>(),
            Err(HexParseError::InvalidHexChar {
                index: 7,
                byte: b'g',
            })
        );

        let mut bad_space = "0".repeat(40);
        bad_space.replace_range(39..40, " ");
        assert_eq!(
            bad_space.parse::<XorDistance>(),
            Err(HexParseError::InvalidHexChar {
                index: 39,
                byte: b' ',
            })
        );

        // Non-ASCII multi-byte UTF-8 whose byte length happens to be 40 must still be rejected.
        let non_ascii = "é".repeat(20);
        assert_eq!(non_ascii.len(), 40);
        assert!(matches!(
            non_ascii.parse::<NodeId>(),
            Err(HexParseError::InvalidHexChar { index: 0, .. })
        ));
    }

    #[test]
    fn xor_distance_and_bucket_index_boundaries() {
        let a = NodeId::new([0xaa; 20]);
        let zero_dist = a.xor_distance(&a);
        assert_eq!(zero_dist, XorDistance::ZERO);
        assert_eq!(zero_dist.bucket_index(), None);

        // Bit 0 (distance = 1)
        let mut peer_bit0 = [0xaa; 20];
        peer_bit0[19] ^= 0x01;
        let dist_bit0 = a.xor_distance(&NodeId::new(peer_bit0));
        assert_eq!(dist_bit0.bucket_index(), Some(0));

        // Bit 1 (distance = 2)
        let mut peer_bit1 = [0xaa; 20];
        peer_bit1[19] ^= 0x02;
        assert_eq!(
            a.xor_distance(&NodeId::new(peer_bit1)).bucket_index(),
            Some(1)
        );

        // Bit 7 (MSB of last byte)
        let mut peer_bit7 = [0xaa; 20];
        peer_bit7[19] ^= 0x80;
        assert_eq!(
            a.xor_distance(&NodeId::new(peer_bit7)).bucket_index(),
            Some(7)
        );

        // Bit 8 (LSB of byte 18)
        let mut peer_bit8 = [0xaa; 20];
        peer_bit8[18] ^= 0x01;
        assert_eq!(
            a.xor_distance(&NodeId::new(peer_bit8)).bucket_index(),
            Some(8)
        );

        // Bit 159 (MSB of byte 0)
        let mut peer_bit159 = [0xaa; 20];
        peer_bit159[0] ^= 0x80;
        let dist_bit159 = a.xor_distance(&NodeId::new(peer_bit159));
        assert_eq!(dist_bit159.bucket_index(), Some(159));

        // Full distance (all 0xff) also maps to bucket 159.
        let dist_max = XorDistance::new([0xff; 20]);
        assert_eq!(dist_max.bucket_index(), Some(159));

        // Every single bit position 0..=159 maps to its exact bucket index.
        for bit in 0u8..160 {
            let mut bytes = [0u8; 20];
            let byte_idx = 19 - usize::from(bit / 8);
            let bit_in_byte = bit % 8;
            bytes[byte_idx] = 1u8 << bit_in_byte;
            assert_eq!(XorDistance::new(bytes).bucket_index(), Some(bit));
        }

        // Ordering matches big-endian numeric distance.
        assert!(dist_bit0 < dist_bit159);
        assert!(dist_bit159 < dist_max);
    }

    #[test]
    fn try_from_slice_boundaries_for_20_byte_ids() {
        let valid = [0x42u8; 20];
        assert_eq!(NodeId::try_from(valid.as_slice()), Ok(NodeId::new(valid)));
        assert_eq!(DhtHash::try_from(valid.as_slice()), Ok(DhtHash::new(valid)));
        assert_eq!(
            XorDistance::try_from(valid.as_slice()),
            Ok(XorDistance::new(valid))
        );

        for len in [0usize, 19, 21] {
            let bytes = vec![0x11u8; len];
            let expected = SliceLengthError {
                expected: 20,
                actual: len,
            };
            assert_eq!(NodeId::try_from(bytes.as_slice()), Err(expected));
            assert_eq!(DhtHash::try_from(bytes.as_slice()), Err(expected));
            assert_eq!(XorDistance::try_from(bytes.as_slice()), Err(expected));
        }
    }
}
