//! Hardened zero-copy bencode decoder and canonical encoder.

use std::cmp::Ordering;
use std::collections::HashSet;
use std::io::Write as _;

/// Resource and strictness limits for [`decode_exact`] and [`decode_prefix`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BencodeLimits {
    /// Maximum allowed container nesting depth (`List` / `Dict`).
    pub max_depth: usize,
    /// Maximum total number of decoded items (each [`BValue`] node counts as 1; each dict key counts as 1).
    pub max_items: usize,
    /// Whether duplicate dictionary keys are rejected at decode time.
    pub reject_duplicate_keys: bool,
}

/// Limit profile for untrusted KRPC UDP packets.
pub const KRPC_BENCODE_LIMITS: BencodeLimits = BencodeLimits {
    max_depth: 64,
    max_items: 100_000,
    reject_duplicate_keys: false,
};

/// Limit profile for BEP 9 / BEP 52 metainfo `info` dictionaries.
///
/// Depth `72` and item budget `5_000_000` leave headroom above `info -> file tree -> leaf ""`
/// so deep/large torrents can still be validated cleanly.
pub const METAINFO_BENCODE_LIMITS: BencodeLimits = BencodeLimits {
    max_depth: 72,
    max_items: 5_000_000,
    reject_duplicate_keys: true,
};

/// Errors produced when decoding or encoding bencode data.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum BencodeError {
    /// Input ended prematurely before completing a value, length prefix, or container.
    #[error("unexpected end of bencode input")]
    UnexpectedEof,
    /// Trailing bytes remained after decoding a root value in [`decode_exact`].
    #[error("trailing bytes after bencode value: {remaining} bytes remaining")]
    TrailingBytes {
        /// Number of unconsumed trailing bytes.
        remaining: usize,
    },
    /// Encountered an unexpected tag byte when starting a bencode value.
    #[error("invalid bencode value prefix byte 0x{byte:02x}")]
    InvalidPrefix {
        /// The unexpected tag byte.
        byte: u8,
    },
    /// Malformed or out-of-range bencode integer.
    #[error("invalid bencode integer")]
    InvalidInteger,
    /// Malformed or overflowing bencode byte-string length prefix.
    #[error("invalid bencode byte-string length")]
    InvalidLength,
    /// Dictionary contained a non-byte-string key.
    #[error("dictionary key must be a bencode byte string")]
    NonByteStringKey,
    /// Dictionary contained duplicate keys.
    #[error("duplicate dictionary key")]
    DuplicateKey,
    /// Container nesting exceeded [`BencodeLimits::max_depth`].
    #[error("bencode nesting depth exceeded maximum of {max_depth}")]
    DepthLimitExceeded {
        /// Configured maximum depth.
        max_depth: usize,
    },
    /// Total decoded item count exceeded [`BencodeLimits::max_items`].
    #[error("bencode item count exceeded maximum of {max_items}")]
    ItemLimitExceeded {
        /// Configured maximum item count.
        max_items: usize,
    },
}

/// Zero-copy representation of a decoded bencode value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BValue<'a> {
    /// Raw byte string (`<len>:<bytes>`).
    Bytes(&'a [u8]),
    /// Signed 64-bit integer (`i<num>e`).
    Int(i64),
    /// Ordered list (`l...e`).
    List(Vec<BValue<'a>>),
    /// Dictionary (`d...e`) preserving decoded key order.
    Dict(Vec<(&'a [u8], BValue<'a>)>),
}

impl<'a> BValue<'a> {
    /// Returns the underlying slice if `self` is [`BValue::Bytes`].
    #[must_use]
    pub const fn as_bytes(&self) -> Option<&'a [u8]> {
        match self {
            Self::Bytes(bytes) => Some(bytes),
            _ => None,
        }
    }

    /// Returns the `i64` value if `self` is [`BValue::Int`].
    #[must_use]
    pub const fn as_int(&self) -> Option<i64> {
        match self {
            Self::Int(n) => Some(*n),
            _ => None,
        }
    }

    /// Returns the slice of elements if `self` is [`BValue::List`].
    #[must_use]
    pub fn as_list(&self) -> Option<&[BValue<'a>]> {
        match self {
            Self::List(items) => Some(items),
            _ => None,
        }
    }

    /// Returns the slice of key-value pairs if `self` is [`BValue::Dict`].
    #[must_use]
    pub fn as_dict(&self) -> Option<&[(&'a [u8], BValue<'a>)]> {
        match self {
            Self::Dict(entries) => Some(entries),
            _ => None,
        }
    }

    /// Looks up `key` in a [`BValue::Dict`] (returning the last matching entry if duplicates were allowed).
    #[must_use]
    pub fn dict_get(&self, key: &[u8]) -> Option<&BValue<'a>> {
        self.as_dict()?
            .iter()
            .rfind(|(k, _)| *k == key)
            .map(|(_, v)| v)
    }
}

/// Decodes a single bencode value, requiring the entire `input` slice to be consumed.
///
/// # Errors
///
/// Returns [`BencodeError`] if `input` is empty, malformed, exceeds `limits`, or has trailing bytes.
pub fn decode_exact(input: &[u8], limits: BencodeLimits) -> Result<BValue<'_>, BencodeError> {
    let (value, tail) = decode_prefix(input, limits)?;
    if !tail.is_empty() {
        return Err(BencodeError::TrailingBytes {
            remaining: tail.len(),
        });
    }
    Ok(value)
}

/// Decodes a single bencode value from the start of `input` and returns `(value, remaining_tail)`.
///
/// # Errors
///
/// Returns [`BencodeError`] if `input` is empty, malformed, or exceeds `limits`.
pub fn decode_prefix(
    input: &[u8],
    limits: BencodeLimits,
) -> Result<(BValue<'_>, &[u8]), BencodeError> {
    let mut decoder = Decoder {
        input,
        pos: 0,
        limits,
        items: 0,
    };
    let value = decoder.decode_value(0)?;
    Ok((value, &input[decoder.pos..]))
}

/// Encodes `value` in canonical bencode form (dictionary keys sorted lexicographically by raw bytes).
///
/// On error, `out` is rolled back to its original length so no partial bytes remain.
///
/// # Errors
///
/// Returns [`BencodeError::DuplicateKey`] if any [`BValue::Dict`] contains duplicate keys.
pub fn encode(value: &BValue<'_>, out: &mut Vec<u8>) -> Result<(), BencodeError> {
    let start_len = out.len();
    if let Err(err) = encode_inner(value, out) {
        out.truncate(start_len);
        return Err(err);
    }
    Ok(())
}

fn encode_inner(value: &BValue<'_>, out: &mut Vec<u8>) -> Result<(), BencodeError> {
    match value {
        BValue::Bytes(bytes) => {
            let _ = write!(out, "{}:", bytes.len());
            out.extend_from_slice(bytes);
        }
        BValue::Int(n) => {
            let _ = write!(out, "i{n}e");
        }
        BValue::List(items) => {
            out.push(b'l');
            for item in items {
                encode_inner(item, out)?;
            }
            out.push(b'e');
        }
        BValue::Dict(entries) => {
            let mut sorted: Vec<(&[u8], &BValue<'_>)> =
                entries.iter().map(|(k, v)| (*k, v)).collect();
            sorted.sort_unstable_by_key(|(a, _)| *a);
            if sorted.windows(2).any(|w| w[0].0 == w[1].0) {
                return Err(BencodeError::DuplicateKey);
            }
            out.push(b'd');
            for (k, v) in sorted {
                let _ = write!(out, "{}:", k.len());
                out.extend_from_slice(k);
                encode_inner(v, out)?;
            }
            out.push(b'e');
        }
    }
    Ok(())
}

enum KeyTracker<'a> {
    Disabled,
    Sorted(Option<&'a [u8]>),
    Unsorted(HashSet<&'a [u8]>),
}

impl<'a> KeyTracker<'a> {
    const fn new(reject_duplicates: bool) -> Self {
        if reject_duplicates {
            Self::Sorted(None)
        } else {
            Self::Disabled
        }
    }

    fn record(
        &mut self,
        key: &'a [u8],
        existing_entries: &[(&'a [u8], BValue<'a>)],
    ) -> Result<(), BencodeError> {
        match self {
            Self::Disabled => Ok(()),
            Self::Sorted(None) => {
                *self = Self::Sorted(Some(key));
                Ok(())
            }
            Self::Sorted(Some(prev)) => match key.cmp(prev) {
                Ordering::Greater => {
                    *self = Self::Sorted(Some(key));
                    Ok(())
                }
                Ordering::Equal => Err(BencodeError::DuplicateKey),
                Ordering::Less => {
                    // Unsorted key encountered: promote prior keys (known distinct) into a HashSet
                    // once so remaining checks stay O(1) amortized / O(N) total.
                    let mut set = HashSet::with_capacity(existing_entries.len().saturating_add(4));
                    for (seen_key, _) in existing_entries {
                        set.insert(*seen_key);
                    }
                    if !set.insert(key) {
                        return Err(BencodeError::DuplicateKey);
                    }
                    *self = Self::Unsorted(set);
                    Ok(())
                }
            },
            Self::Unsorted(set) => {
                if !set.insert(key) {
                    return Err(BencodeError::DuplicateKey);
                }
                Ok(())
            }
        }
    }
}

struct Decoder<'a> {
    input: &'a [u8],
    pos: usize,
    limits: BencodeLimits,
    items: usize,
}

impl<'a> Decoder<'a> {
    fn peek_byte(&self) -> Result<u8, BencodeError> {
        self.input
            .get(self.pos)
            .copied()
            .ok_or(BencodeError::UnexpectedEof)
    }

    fn next_byte(&mut self) -> Result<u8, BencodeError> {
        let byte = self.peek_byte()?;
        self.pos += 1;
        Ok(byte)
    }

    fn count_item(&mut self) -> Result<(), BencodeError> {
        if self.items >= self.limits.max_items {
            return Err(BencodeError::ItemLimitExceeded {
                max_items: self.limits.max_items,
            });
        }
        self.items += 1;
        Ok(())
    }

    fn enter_container(&self, current_depth: usize) -> Result<usize, BencodeError> {
        let next_depth = current_depth.saturating_add(1);
        if next_depth > self.limits.max_depth {
            return Err(BencodeError::DepthLimitExceeded {
                max_depth: self.limits.max_depth,
            });
        }
        Ok(next_depth)
    }

    fn decode_value(&mut self, depth: usize) -> Result<BValue<'a>, BencodeError> {
        self.count_item()?;
        let tag = self.peek_byte()?;
        match tag {
            b'i' => {
                self.pos += 1;
                self.decode_int().map(BValue::Int)
            }
            b'l' => {
                let child_depth = self.enter_container(depth)?;
                self.pos += 1;
                self.decode_list(child_depth).map(BValue::List)
            }
            b'd' => {
                let child_depth = self.enter_container(depth)?;
                self.pos += 1;
                self.decode_dict(child_depth).map(BValue::Dict)
            }
            b'0'..=b'9' => self.decode_bytes().map(BValue::Bytes),
            byte => Err(BencodeError::InvalidPrefix { byte }),
        }
    }

    fn decode_int(&mut self) -> Result<i64, BencodeError> {
        let first = self.next_byte()?;
        let (negative, mut acc) = match first {
            b'-' => {
                let digit = self.next_byte()?;
                if !matches!(digit, b'1'..=b'9') {
                    return Err(BencodeError::InvalidInteger);
                }
                (true, -i64::from(digit - b'0'))
            }
            b'0' => {
                let end = self.next_byte()?;
                return if end == b'e' {
                    Ok(0)
                } else {
                    Err(BencodeError::InvalidInteger)
                };
            }
            b'1'..=b'9' => (false, -i64::from(first - b'0')),
            _ => return Err(BencodeError::InvalidInteger),
        };

        loop {
            match self.next_byte()? {
                b'e' => {
                    return if negative {
                        Ok(acc)
                    } else {
                        acc.checked_neg().ok_or(BencodeError::InvalidInteger)
                    };
                }
                digit @ b'0'..=b'9' => {
                    // Accumulate in negative i64 space so i64::MIN parses without overflow.
                    acc = acc
                        .checked_mul(10)
                        .and_then(|v| v.checked_sub(i64::from(digit - b'0')))
                        .ok_or(BencodeError::InvalidInteger)?;
                }
                _ => return Err(BencodeError::InvalidInteger),
            }
        }
    }

    fn decode_bytes(&mut self) -> Result<&'a [u8], BencodeError> {
        let first = self.next_byte()?;
        let len = match first {
            b'0' => {
                let sep = self.next_byte()?;
                if sep != b':' {
                    return Err(BencodeError::InvalidLength);
                }
                0usize
            }
            b'1'..=b'9' => {
                let mut len = usize::from(first - b'0');
                loop {
                    match self.next_byte()? {
                        b':' => break,
                        digit @ b'0'..=b'9' => {
                            len = len
                                .checked_mul(10)
                                .and_then(|v| v.checked_add(usize::from(digit - b'0')))
                                .ok_or(BencodeError::InvalidLength)?;
                        }
                        _ => return Err(BencodeError::InvalidLength),
                    }
                }
                len
            }
            _ => return Err(BencodeError::InvalidLength),
        };

        let remaining = self.input.len().saturating_sub(self.pos);
        if len > remaining {
            return Err(BencodeError::UnexpectedEof);
        }
        let slice = &self.input[self.pos..self.pos + len];
        self.pos += len;
        Ok(slice)
    }

    fn decode_list(&mut self, child_depth: usize) -> Result<Vec<BValue<'a>>, BencodeError> {
        let mut items = Vec::new();
        while self.peek_byte()? != b'e' {
            items.push(self.decode_value(child_depth)?);
        }
        self.pos += 1;
        Ok(items)
    }

    fn decode_dict(
        &mut self,
        child_depth: usize,
    ) -> Result<Vec<(&'a [u8], BValue<'a>)>, BencodeError> {
        let mut entries = Vec::new();
        let mut tracker = KeyTracker::new(self.limits.reject_duplicate_keys);

        while self.peek_byte()? != b'e' {
            self.count_item()?;
            if !self.peek_byte()?.is_ascii_digit() {
                return Err(BencodeError::NonByteStringKey);
            }
            let key = self.decode_bytes()?;
            tracker.record(key, &entries)?;
            let value = self.decode_value(child_depth)?;
            entries.push((key, value));
        }

        self.pos += 1;
        Ok(entries)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct SplitMix64(u64);

    impl SplitMix64 {
        fn next_u64(&mut self) -> u64 {
            self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut z = self.0;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            z ^ (z >> 31)
        }

        fn gen_range(&mut self, upper: usize) -> usize {
            #[allow(clippy::cast_possible_truncation)]
            {
                (self.next_u64() as usize) % upper
            }
        }
    }

    fn random_bvalue(rng: &mut SplitMix64, depth: usize, buf: &mut Vec<u8>) -> usize {
        // Store byte slices into caller-owned buffer or build via encoded bytes?
        // Building canonical bencode bytes directly avoids lifetime juggling while producing arbitrary trees.
        let kind = if depth >= 4 {
            rng.gen_range(2)
        } else {
            rng.gen_range(4)
        };
        match kind {
            0 => {
                // Random byte string (0..=24 bytes, arbitrary raw bytes)
                let len = rng.gen_range(25);
                let _ = write!(buf, "{len}:");
                for _ in 0..len {
                    #[allow(clippy::cast_possible_truncation)]
                    buf.push(rng.next_u64() as u8);
                }
            }
            1 => {
                // Random signed integer including extremes
                let val = match rng.gen_range(6) {
                    0 => 0,
                    1 => i64::MIN,
                    2 => i64::MAX,
                    #[allow(clippy::cast_possible_wrap)]
                    _ => rng.next_u64() as i64,
                };
                let _ = write!(buf, "i{val}e");
            }
            2 => {
                buf.push(b'l');
                let len = rng.gen_range(5);
                for _ in 0..len {
                    random_bvalue(rng, depth + 1, buf);
                }
                buf.push(b'e');
            }
            _ => {
                buf.push(b'd');
                let len = rng.gen_range(5);
                let mut keys: Vec<Vec<u8>> = (0..len)
                    .map(|_| {
                        let klen = rng.gen_range(12);
                        (0..klen)
                            .map(|_| {
                                #[allow(clippy::cast_possible_truncation)]
                                (rng.next_u64() as u8)
                            })
                            .collect()
                    })
                    .collect();
                keys.sort();
                keys.dedup();
                for key in keys {
                    let _ = write!(buf, "{}:", key.len());
                    buf.extend_from_slice(&key);
                    random_bvalue(rng, depth + 1, buf);
                }
                buf.push(b'e');
            }
        }
        kind
    }

    #[test]
    fn integers_accept_extremes_and_reject_malformed() {
        assert_eq!(
            decode_exact(b"i0e", KRPC_BENCODE_LIMITS),
            Ok(BValue::Int(0))
        );
        assert_eq!(
            decode_exact(b"i-9223372036854775808e", KRPC_BENCODE_LIMITS),
            Ok(BValue::Int(i64::MIN))
        );
        assert_eq!(
            decode_exact(b"i9223372036854775807e", KRPC_BENCODE_LIMITS),
            Ok(BValue::Int(i64::MAX))
        );

        let invalid = [
            b"ie".as_slice(),
            b"i-e",
            b"i-0e",
            b"i00e",
            b"i01e",
            b"i-01e",
            b"i+1e",
            b"i12ae",
            b"i9223372036854775808e",
            b"i-9223372036854775809e",
        ];
        for sample in invalid {
            assert_eq!(
                decode_exact(sample, KRPC_BENCODE_LIMITS),
                Err(BencodeError::InvalidInteger),
                "expected InvalidInteger for {:?}",
                String::from_utf8_lossy(sample)
            );
        }

        assert_eq!(
            decode_exact(b"i123", KRPC_BENCODE_LIMITS),
            Err(BencodeError::UnexpectedEof)
        );
        assert_eq!(
            decode_exact(b"i-", KRPC_BENCODE_LIMITS),
            Err(BencodeError::UnexpectedEof)
        );
    }

    #[test]
    fn byte_strings_validate_lengths_and_overflow() {
        assert_eq!(
            decode_exact(b"0:", KRPC_BENCODE_LIMITS),
            Ok(BValue::Bytes(b""))
        );
        assert_eq!(
            decode_exact(b"5:hello", KRPC_BENCODE_LIMITS),
            Ok(BValue::Bytes(b"hello"))
        );

        assert_eq!(
            decode_exact(b"01:a", KRPC_BENCODE_LIMITS),
            Err(BencodeError::InvalidLength)
        );
        assert_eq!(
            decode_exact(b"00:", KRPC_BENCODE_LIMITS),
            Err(BencodeError::InvalidLength)
        );
        assert_eq!(
            decode_exact(b"-1:a", KRPC_BENCODE_LIMITS),
            Err(BencodeError::InvalidPrefix { byte: b'-' })
        );
        assert_eq!(
            decode_exact(b"999999999999999999999:a", KRPC_BENCODE_LIMITS),
            Err(BencodeError::InvalidLength)
        );
        assert_eq!(
            decode_exact(b"5:hell", KRPC_BENCODE_LIMITS),
            Err(BencodeError::UnexpectedEof)
        );
        assert_eq!(
            decode_exact(b"12", KRPC_BENCODE_LIMITS),
            Err(BencodeError::UnexpectedEof)
        );
    }

    #[test]
    fn duplicate_and_unsorted_dict_keys_behave_per_profile_and_canonical_encode() {
        // Unsorted distinct keys: accepted by both profiles, sorted by canonical encode.
        let unsorted = b"d1:bi2e1:ai1ee";
        let decoded = decode_exact(unsorted, METAINFO_BENCODE_LIMITS).expect("distinct keys ok");
        assert_eq!(
            decoded,
            BValue::Dict(vec![(b"b", BValue::Int(2)), (b"a", BValue::Int(1))])
        );
        let mut encoded = Vec::new();
        encode(&decoded, &mut encoded).expect("encode distinct keys");
        assert_eq!(encoded, b"d1:ai1e1:bi2ee");

        // Empty dict key is valid.
        assert_eq!(
            decode_exact(b"d0:i1ee", METAINFO_BENCODE_LIMITS),
            Ok(BValue::Dict(vec![(b"", BValue::Int(1))]))
        );

        // Duplicate adjacent and non-adjacent keys (including promotion-time duplicates),
        // at root, nested dict, and list-wrapped nested dict.
        let dup_cases = [
            b"d1:ai1e1:ai2ee".as_slice(),
            b"d1:bi1e1:ai2e1:bi3ee",
            b"d1:ai1e1:ci2e1:ai3ee",
            b"d1:ci1e1:bi2e1:ai3e1:bi4ee",
            b"d4:infod1:xi1e1:xi2eee",
            b"l4:headd1:xi1e1:xi2eee",
        ];
        for case in dup_cases {
            assert_eq!(
                decode_exact(case, METAINFO_BENCODE_LIMITS),
                Err(BencodeError::DuplicateKey),
                "metainfo limits must reject {:?}",
                String::from_utf8_lossy(case)
            );
            // KRPC profile tolerates duplicate keys on decode.
            let krpc_val = decode_exact(case, KRPC_BENCODE_LIMITS).expect("krpc tolerates dups");
            // Canonical encode fails fast and rolls back `out` atomically.
            let mut out = b"prefix".to_vec();
            assert_eq!(encode(&krpc_val, &mut out), Err(BencodeError::DuplicateKey));
            assert_eq!(out, b"prefix");
        }

        // Dict edge errors: non-byte-string key, missing value, leading zero on key length, invalid prefix.
        assert_eq!(
            decode_exact(b"di1ei2ee", KRPC_BENCODE_LIMITS),
            Err(BencodeError::NonByteStringKey)
        );
        assert_eq!(
            decode_exact(b"d1:ae", KRPC_BENCODE_LIMITS),
            Err(BencodeError::InvalidPrefix { byte: b'e' })
        );
        assert_eq!(
            decode_exact(b"d01:ai1ee", KRPC_BENCODE_LIMITS),
            Err(BencodeError::InvalidLength)
        );
        assert_eq!(
            decode_exact(b"x", KRPC_BENCODE_LIMITS),
            Err(BencodeError::InvalidPrefix { byte: b'x' })
        );
        assert_eq!(
            decode_exact(b"e", KRPC_BENCODE_LIMITS),
            Err(BencodeError::InvalidPrefix { byte: b'e' })
        );
    }

    #[test]
    fn bvalue_accessors_cover_all_variants() {
        let bytes = BValue::Bytes(b"abc");
        assert_eq!(bytes.as_bytes(), Some(b"abc".as_slice()));
        assert_eq!(bytes.as_int(), None);
        assert_eq!(bytes.as_list(), None);
        assert_eq!(bytes.as_dict(), None);
        assert_eq!(bytes.dict_get(b"k"), None);

        let int = BValue::Int(-7);
        assert_eq!(int.as_int(), Some(-7));
        assert_eq!(int.as_bytes(), None);

        let list = BValue::List(vec![BValue::Int(1)]);
        assert_eq!(list.as_list(), Some([BValue::Int(1)].as_slice()));
        assert_eq!(list.as_dict(), None);

        let dict = BValue::Dict(vec![(b"k", BValue::Int(1)), (b"k", BValue::Int(2))]);
        assert_eq!(dict.dict_get(b"k"), Some(&BValue::Int(2)));
        assert_eq!(dict.dict_get(b"missing"), None);
    }

    #[test]
    fn decode_prefix_vs_decode_exact_and_empty_input() {
        assert_eq!(
            decode_exact(b"", KRPC_BENCODE_LIMITS),
            Err(BencodeError::UnexpectedEof)
        );
        assert_eq!(
            decode_prefix(b"", KRPC_BENCODE_LIMITS),
            Err(BencodeError::UnexpectedEof)
        );

        let (val, tail) =
            decode_prefix(b"d1:ai1ee", KRPC_BENCODE_LIMITS).expect("valid prefix with empty tail");
        assert_eq!(val.dict_get(b"a"), Some(&BValue::Int(1)));
        assert_eq!(tail, b"");

        let binary_tail = b"\x00\xff\x13BitTorrent";
        let mut combined = b"d3:msg2:ok".to_vec();
        combined.push(b'e');
        combined.extend_from_slice(binary_tail);

        let (val, tail) =
            decode_prefix(&combined, KRPC_BENCODE_LIMITS).expect("valid prefix with binary tail");
        assert_eq!(val.dict_get(b"msg"), Some(&BValue::Bytes(b"ok")));
        assert_eq!(tail, binary_tail);

        assert_eq!(
            decode_exact(&combined, KRPC_BENCODE_LIMITS),
            Err(BencodeError::TrailingBytes {
                remaining: binary_tail.len(),
            })
        );
    }

    #[test]
    fn depth_and_item_limits_enforce_exact_boundaries() {
        let mut depth_64 = vec![b'l'; 64];
        depth_64.extend_from_slice(b"i1e");
        depth_64.extend(std::iter::repeat_n(b'e', 64));
        assert!(decode_exact(&depth_64, KRPC_BENCODE_LIMITS).is_ok());

        let mut depth_65 = vec![b'l'; 65];
        depth_65.extend_from_slice(b"i1e");
        depth_65.extend(std::iter::repeat_n(b'e', 65));
        assert_eq!(
            decode_exact(&depth_65, KRPC_BENCODE_LIMITS),
            Err(BencodeError::DepthLimitExceeded { max_depth: 64 })
        );

        // Dict depth boundary as well: 64 nested dicts ok, 65 fails.
        let mut dict_64 = Vec::new();
        for _ in 0..64 {
            dict_64.extend_from_slice(b"d1:a");
        }
        dict_64.extend_from_slice(b"i1e");
        dict_64.extend(std::iter::repeat_n(b'e', 64));
        assert!(decode_exact(&dict_64, KRPC_BENCODE_LIMITS).is_ok());

        let mut dict_65 = b"d1:a".to_vec();
        dict_65.extend_from_slice(&dict_64);
        dict_65.push(b'e');
        assert_eq!(
            decode_exact(&dict_65, KRPC_BENCODE_LIMITS),
            Err(BencodeError::DepthLimitExceeded { max_depth: 64 })
        );

        // Metainfo profile depth boundary: 72 ok, 73 fails.
        let mut depth_72 = vec![b'l'; 72];
        depth_72.extend_from_slice(b"i1e");
        depth_72.extend(std::iter::repeat_n(b'e', 72));
        assert!(decode_exact(&depth_72, METAINFO_BENCODE_LIMITS).is_ok());

        let mut depth_73 = vec![b'l'; 73];
        depth_73.extend_from_slice(b"i1e");
        depth_73.extend(std::iter::repeat_n(b'e', 73));
        assert_eq!(
            decode_exact(&depth_73, METAINFO_BENCODE_LIMITS),
            Err(BencodeError::DepthLimitExceeded { max_depth: 72 })
        );

        // Item count boundary: `d1:ai1e1:bi2ee` has 1 (dict) + 2 (a:1) + 2 (b:2) = 5 items.
        let sample = b"d1:ai1e1:bi2ee";
        let exact_limits = BencodeLimits {
            max_depth: 8,
            max_items: 5,
            reject_duplicate_keys: true,
        };
        assert!(decode_exact(sample, exact_limits).is_ok());

        let tight_limits = BencodeLimits {
            max_depth: 8,
            max_items: 4,
            reject_duplicate_keys: true,
        };
        assert_eq!(
            decode_exact(sample, tight_limits),
            Err(BencodeError::ItemLimitExceeded { max_items: 4 })
        );
    }

    #[test]
    fn seeded_randomized_canonical_round_trip() {
        let mut rng = SplitMix64(0x5eed_cafe_1234_5678);
        let mut seen_kinds = [false; 4];

        for _ in 0..300 {
            let mut raw = Vec::new();
            let kind = random_bvalue(&mut rng, 0, &mut raw);
            seen_kinds[kind] = true;

            let decoded =
                decode_exact(&raw, METAINFO_BENCODE_LIMITS).expect("generated canonical bencode");
            let mut reencoded = Vec::new();
            encode(&decoded, &mut reencoded).expect("canonical re-encode");
            assert_eq!(reencoded, raw);

            // Byte-by-byte truncation of every generated payload must fail cleanly without panicking.
            for cut in 0..raw.len() {
                assert!(decode_exact(&raw[..cut], METAINFO_BENCODE_LIMITS).is_err());
            }
        }

        assert!(seen_kinds.iter().all(|&seen| seen));
    }
}
