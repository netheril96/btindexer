//! `BitTorrent` v1, v2 (BEP 52), and hybrid info-hash types and magnet URI encoding.

use std::fmt;
use std::fmt::Write as _;
use std::iter::FusedIterator;
use std::str::FromStr;

use crate::id::{DhtHash, HexParseError, format_hex_lower, impl_hex_id_newtype, parse_hex_array};

/// 160-bit `BitTorrent` v1 info-hash (SHA-1 of the bencoded `info` dictionary).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct InfoHashV1([u8; 20]);

/// 256-bit `BitTorrent` v2 (BEP 52) info-hash (SHA-256 of the bencoded `info` dictionary).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct InfoHashV2([u8; 32]);

impl_hex_id_newtype!(InfoHashV1, 20);
impl_hex_id_newtype!(InfoHashV2, 32);

impl InfoHashV1 {
    /// Converts this v1 info-hash directly into its 160-bit DHT lookup key.
    #[must_use]
    pub const fn to_dht_hash(&self) -> DhtHash {
        DhtHash::new(self.0)
    }
}

impl InfoHashV2 {
    /// Returns the truncated 160-bit DHT lookup key (`self[..20]`) per BEP 52.
    #[must_use]
    pub const fn truncated_dht_hash(&self) -> DhtHash {
        let mut out = [0u8; 20];
        let mut i = 0;
        while i < 20 {
            out[i] = self.0[i];
            i += 1;
        }
        DhtHash::new(out)
    }
}

/// Canonical `BitTorrent` torrent identity across v1, v2 (BEP 52), and hybrid formats.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum InfoHash {
    /// Legacy `BitTorrent` v1 torrent (SHA-1).
    V1(InfoHashV1),
    /// Pure `BitTorrent` v2 torrent (SHA-256, BEP 52).
    V2(InfoHashV2),
    /// Hybrid v1+v2 torrent carrying both SHA-1 and SHA-256 hashes.
    Hybrid {
        /// The 20-byte v1 SHA-1 info-hash.
        v1: InfoHashV1,
        /// The 32-byte v2 SHA-256 info-hash.
        v2: InfoHashV2,
    },
}

impl From<InfoHashV1> for InfoHash {
    fn from(v1: InfoHashV1) -> Self {
        Self::V1(v1)
    }
}

impl From<InfoHashV2> for InfoHash {
    fn from(v2: InfoHashV2) -> Self {
        Self::V2(v2)
    }
}

/// Zero-allocation stack iterator over the 1 or 2 [`DhtHash`] keys of an [`InfoHash`].
#[derive(Debug, Clone)]
pub struct DhtHashIter {
    items: [Option<DhtHash>; 2],
    index: usize,
}

impl Iterator for DhtHashIter {
    type Item = DhtHash;

    fn next(&mut self) -> Option<Self::Item> {
        while self.index < self.items.len() {
            let item = self.items[self.index].take();
            self.index += 1;
            if item.is_some() {
                return item;
            }
        }
        None
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let remaining = self.items[self.index..]
            .iter()
            .filter(|item| item.is_some())
            .count();
        (remaining, Some(remaining))
    }
}

impl ExactSizeIterator for DhtHashIter {}

impl FusedIterator for DhtHashIter {}

impl InfoHash {
    /// Returns the v1 info-hash if present (`V1` or `Hybrid`).
    #[must_use]
    pub const fn v1(&self) -> Option<InfoHashV1> {
        match self {
            Self::V1(v1) | Self::Hybrid { v1, .. } => Some(*v1),
            Self::V2(_) => None,
        }
    }

    /// Returns the v2 info-hash if present (`V2` or `Hybrid`).
    #[must_use]
    pub const fn v2(&self) -> Option<InfoHashV2> {
        match self {
            Self::V2(v2) | Self::Hybrid { v2, .. } => Some(*v2),
            Self::V1(_) => None,
        }
    }

    /// Returns a zero-allocation iterator over the DHT lookup keys for this info-hash.
    #[must_use]
    pub const fn dht_hashes(&self) -> DhtHashIter {
        let items = match self {
            Self::V1(v1) => [Some(v1.to_dht_hash()), None],
            Self::V2(v2) => [Some(v2.truncated_dht_hash()), None],
            Self::Hybrid { v1, v2 } => [Some(v1.to_dht_hash()), Some(v2.truncated_dht_hash())],
        };
        DhtHashIter { items, index: 0 }
    }

    /// Formats a BEP 9 / BEP 52 magnet URI with optional RFC 3986 percent-encoded `dn` parameter.
    ///
    /// Empty display names are omitted so the returned URI never contains a trailing empty `&dn=`.
    #[must_use]
    pub fn to_magnet_uri(&self, display_name: Option<&str>) -> String {
        let mut uri = String::with_capacity(128);
        uri.push_str("magnet:?");
        match self {
            Self::V1(v1) => {
                let _ = write!(uri, "xt=urn:btih:{v1}");
            }
            Self::V2(v2) => {
                let _ = write!(uri, "xt=urn:btmh:1220{v2}");
            }
            Self::Hybrid { v1, v2 } => {
                let _ = write!(uri, "xt=urn:btih:{v1}&xt=urn:btmh:1220{v2}");
            }
        }
        if let Some(name) = display_name
            && !name.is_empty()
        {
            uri.push_str("&dn=");
            percent_encode_rfc3986(name, &mut uri);
        }
        uri
    }
}

fn percent_encode_rfc3986(input: &str, out: &mut String) {
    const HEX_UPPER: &[u8; 16] = b"0123456789ABCDEF";
    for &byte in input.as_bytes() {
        if matches!(
            byte,
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~'
        ) {
            out.push(char::from(byte));
        } else {
            out.push('%');
            out.push(char::from(HEX_UPPER[usize::from(byte >> 4)]));
            out.push(char::from(HEX_UPPER[usize::from(byte & 0x0f)]));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const V1_HEX_UPPER: &str = "0123456789ABCDEF0123456789ABCDEF01234567";
    const V1_HEX_LOWER: &str = "0123456789abcdef0123456789abcdef01234567";
    const V2_HEX_UPPER: &str = "0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF";
    const V2_HEX_LOWER: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

    #[test]
    fn v1_and_v2_hex_parse_and_display() {
        let v1: InfoHashV1 = V1_HEX_UPPER.parse().expect("valid v1 hex");
        assert_eq!(v1.to_string(), V1_HEX_LOWER);

        let v2: InfoHashV2 = V2_HEX_UPPER.parse().expect("valid v2 hex");
        assert_eq!(v2.to_string(), V2_HEX_LOWER);

        // Strict length enforcement: 64 hex fails for V1, 40 hex fails for V2.
        assert_eq!(
            V2_HEX_LOWER.parse::<InfoHashV1>(),
            Err(HexParseError::InvalidLength {
                expected: 40,
                actual: 64,
            })
        );
        assert_eq!(
            V1_HEX_LOWER.parse::<InfoHashV2>(),
            Err(HexParseError::InvalidLength {
                expected: 64,
                actual: 40,
            })
        );
    }

    #[test]
    fn try_from_slice_boundaries_for_info_hashes() {
        use crate::SliceLengthError;

        let valid_v1 = [0x24u8; 20];
        assert_eq!(
            InfoHashV1::try_from(valid_v1.as_slice()),
            Ok(InfoHashV1::new(valid_v1))
        );
        for len in [0usize, 19, 21] {
            let bytes = vec![0x24u8; len];
            assert_eq!(
                InfoHashV1::try_from(bytes.as_slice()),
                Err(SliceLengthError {
                    expected: 20,
                    actual: len,
                })
            );
        }

        let valid_v2 = [0x37u8; 32];
        assert_eq!(
            InfoHashV2::try_from(valid_v2.as_slice()),
            Ok(InfoHashV2::new(valid_v2))
        );
        for len in [0usize, 31, 33] {
            let bytes = vec![0x37u8; len];
            assert_eq!(
                InfoHashV2::try_from(bytes.as_slice()),
                Err(SliceLengthError {
                    expected: 32,
                    actual: len,
                })
            );
        }
    }

    #[test]
    fn info_hash_v1_v2_accessors_cover_all_variants() {
        let v1 = InfoHashV1::new([0x11; 20]);
        let v2 = InfoHashV2::new([0x22; 32]);

        let only_v1 = InfoHash::from(v1);
        assert_eq!(only_v1.v1(), Some(v1));
        assert_eq!(only_v1.v2(), None);

        let only_v2 = InfoHash::from(v2);
        assert_eq!(only_v2.v1(), None);
        assert_eq!(only_v2.v2(), Some(v2));

        let hybrid = InfoHash::Hybrid { v1, v2 };
        assert_eq!(hybrid.v1(), Some(v1));
        assert_eq!(hybrid.v2(), Some(v2));
    }

    #[test]
    fn dht_hashes_yield_exact_keys_for_v1_v2_and_hybrid() {
        let mut v1_bytes = [0u8; 20];
        v1_bytes[0] = 0xaa;
        v1_bytes[19] = 0xbb;
        let v1 = InfoHashV1::new(v1_bytes);

        let mut v2_bytes = [0u8; 32];
        for (i, b) in v2_bytes.iter_mut().enumerate() {
            #[allow(clippy::cast_possible_truncation)]
            {
                *b = (i as u8) + 1;
            }
        }
        let v2 = InfoHashV2::new(v2_bytes);
        let expected_v2_trunc = DhtHash::new(v2_bytes[..20].try_into().expect("20 bytes"));
        assert_eq!(v2.truncated_dht_hash(), expected_v2_trunc);

        let ih_v1 = InfoHash::V1(v1);
        let iter_v1 = ih_v1.dht_hashes();
        assert_eq!(iter_v1.len(), 1);
        assert_eq!(iter_v1.collect::<Vec<_>>(), vec![DhtHash::new(v1_bytes)]);

        let ih_v2 = InfoHash::V2(v2);
        let iter_v2 = ih_v2.dht_hashes();
        assert_eq!(iter_v2.len(), 1);
        assert_eq!(iter_v2.collect::<Vec<_>>(), vec![expected_v2_trunc]);

        let ih_hybrid = InfoHash::Hybrid { v1, v2 };
        let mut iter_hybrid = ih_hybrid.dht_hashes();
        assert_eq!(iter_hybrid.len(), 2);
        assert_eq!(iter_hybrid.next(), Some(DhtHash::new(v1_bytes)));
        assert_eq!(iter_hybrid.len(), 1);
        assert_eq!(iter_hybrid.next(), Some(expected_v2_trunc));
        assert_eq!(iter_hybrid.len(), 0);
        assert_eq!(iter_hybrid.next(), None);
        assert_eq!(iter_hybrid.next(), None);
    }

    #[test]
    fn magnet_uri_v1_v2_hybrid_and_rfc3986_encoding() {
        let v1: InfoHashV1 = V1_HEX_LOWER.parse().expect("valid v1");
        let v2: InfoHashV2 = V2_HEX_LOWER.parse().expect("valid v2");

        assert_eq!(
            InfoHash::V1(v1).to_magnet_uri(None),
            format!("magnet:?xt=urn:btih:{V1_HEX_LOWER}")
        );
        assert_eq!(
            InfoHash::V2(v2).to_magnet_uri(None),
            format!("magnet:?xt=urn:btmh:1220{V2_HEX_LOWER}")
        );
        assert_eq!(
            InfoHash::Hybrid { v1, v2 }.to_magnet_uri(None),
            format!("magnet:?xt=urn:btih:{V1_HEX_LOWER}&xt=urn:btmh:1220{V2_HEX_LOWER}")
        );

        // Unreserved characters stay literal; spaces -> %20; reserved & CJK -> uppercase %XX.
        let unreserved = "AZaz09-._~";
        assert_eq!(
            InfoHash::V1(v1).to_magnet_uri(Some(unreserved)),
            format!("magnet:?xt=urn:btih:{V1_HEX_LOWER}&dn={unreserved}")
        );

        let special = "Movie [2024] & 100% #1 中文?a=1/b+c";
        assert_eq!(
            InfoHash::V2(v2).to_magnet_uri(Some(special)),
            format!(
                "magnet:?xt=urn:btmh:1220{V2_HEX_LOWER}&dn=Movie%20%5B2024%5D%20%26%20100%25%20%231%20%E4%B8%AD%E6%96%87%3Fa%3D1%2Fb%2Bc"
            )
        );

        // Empty display name does not emit an empty &dn= parameter.
        assert_eq!(
            InfoHash::V1(v1).to_magnet_uri(Some("")),
            format!("magnet:?xt=urn:btih:{V1_HEX_LOWER}")
        );
    }
}
