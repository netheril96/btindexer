//! Hardened binary protobuf codec for `proto/dht_nodes.proto` (`PersistedNodeSet`).

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

use prost::Message as _;
use prost::bytes::Buf as _;
use prost::encoding::{DecodeContext, decode_key, skip_field};

use crate::id::NodeId;

#[allow(clippy::all, clippy::pedantic)]
pub(crate) mod dht_nodes_pb {
    include!(concat!(env!("OUT_DIR"), "/btindexer.dht.v1.rs"));
}

/// Binary format version emitted and accepted by this codec.
pub const CURRENT_DHT_NODES_FORMAT_VERSION: u32 = 1;

/// Maximum serialized `dht_nodes.pb` payload size (`8 MiB`).
pub const MAX_PERSISTED_NODES_FILE_BYTES: usize = 8 * 1024 * 1024;

/// Maximum number of persisted node entries accepted in a single snapshot (`131_072`).
pub const MAX_DECODED_PERSISTED_NODES: usize = 131_072;

/// Top-level protobuf field tag for `PersistedNodeSet.nodes`.
const PERSISTED_NODE_SET_NODES_TAG: u32 = 3;

/// BEP 51 DHT infohash sampling support state persisted for a contact.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PersistedBep51Support {
    Unknown,
    Supported,
    Unsupported,
}

/// Validated persisted DHT contact record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PersistedNodeEntry {
    pub id: Option<NodeId>,
    pub addr: SocketAddr,
    pub bep42_verified: bool,
    pub bep51_support: PersistedBep51Support,
    pub last_responded_unix: u64,
}

/// Validated persisted DHT routing-table snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PersistedNodeSnapshot {
    pub saved_at_unix: u64,
    pub nodes: Vec<PersistedNodeEntry>,
}

/// Error returned when encoding or decoding a `PersistedNodeSet` protobuf payload fails.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum DhtNodesProtoError {
    /// Serialized payload exceeds [`MAX_PERSISTED_NODES_FILE_BYTES`].
    #[error("persisted DHT nodes payload size {bytes} bytes exceeds maximum {max} bytes")]
    TooLarge { bytes: usize, max: usize },

    /// Node count exceeds [`MAX_DECODED_PERSISTED_NODES`].
    #[error("persisted DHT node count {count} exceeds maximum {max}")]
    TooManyNodes { count: usize, max: usize },

    /// Encoded `format_version` is not [`CURRENT_DHT_NODES_FORMAT_VERSION`].
    #[error("unsupported persisted DHT nodes format version {version}")]
    UnsupportedFormatVersion { version: u32 },

    /// A persisted node entry failed semantic validation.
    #[error("invalid persisted DHT node at index {index}: {reason}")]
    InvalidNode { index: usize, reason: String },

    /// Underlying protobuf wire decode error.
    #[error("protobuf decode error: {0}")]
    Decode(#[from] prost::DecodeError),
}

/// Encodes a [`PersistedNodeSnapshot`] as a `btindexer.dht.v1.PersistedNodeSet` binary payload.
///
/// # Errors
///
/// Returns [`DhtNodesProtoError::TooManyNodes`] if `snapshot.nodes.len() > MAX_DECODED_PERSISTED_NODES`,
/// [`DhtNodesProtoError::InvalidNode`] if any entry has `port == 0`, or
/// [`DhtNodesProtoError::TooLarge`] if the encoded payload exceeds [`MAX_PERSISTED_NODES_FILE_BYTES`].
pub fn encode_persisted_nodes(
    snapshot: &PersistedNodeSnapshot,
) -> Result<Vec<u8>, DhtNodesProtoError> {
    if snapshot.nodes.len() > MAX_DECODED_PERSISTED_NODES {
        return Err(DhtNodesProtoError::TooManyNodes {
            count: snapshot.nodes.len(),
            max: MAX_DECODED_PERSISTED_NODES,
        });
    }

    let mut pb_nodes = Vec::with_capacity(snapshot.nodes.len());
    for (index, entry) in snapshot.nodes.iter().enumerate() {
        pb_nodes.push(encode_entry(index, entry)?);
    }

    let msg = dht_nodes_pb::PersistedNodeSet {
        format_version: CURRENT_DHT_NODES_FORMAT_VERSION,
        saved_at_unix: snapshot.saved_at_unix,
        nodes: pb_nodes,
    };

    let encoded_len = msg.encoded_len();
    if encoded_len > MAX_PERSISTED_NODES_FILE_BYTES {
        return Err(DhtNodesProtoError::TooLarge {
            bytes: encoded_len,
            max: MAX_PERSISTED_NODES_FILE_BYTES,
        });
    }

    Ok(msg.encode_to_vec())
}

/// Decodes and validates a `btindexer.dht.v1.PersistedNodeSet` binary protobuf payload.
///
/// Runs an O(1)-memory top-level wire pre-scan before invoking `PersistedNodeSet::decode` so
/// repeated empty submessages (`0x1a 0x00`) cannot amplify memory allocation beyond
/// [`MAX_DECODED_PERSISTED_NODES`].
///
/// # Errors
///
/// Returns [`DhtNodesProtoError`] if `bytes` exceeds [`MAX_PERSISTED_NODES_FILE_BYTES`], contains
/// more than [`MAX_DECODED_PERSISTED_NODES`] entries, has malformed wire encoding, uses an
/// unsupported `format_version`, or contains any invalid node entry.
pub fn decode_persisted_nodes(bytes: &[u8]) -> Result<PersistedNodeSnapshot, DhtNodesProtoError> {
    if bytes.len() > MAX_PERSISTED_NODES_FILE_BYTES {
        return Err(DhtNodesProtoError::TooLarge {
            bytes: bytes.len(),
            max: MAX_PERSISTED_NODES_FILE_BYTES,
        });
    }

    prescan_node_count(bytes)?;

    let msg = dht_nodes_pb::PersistedNodeSet::decode(bytes)?;
    if msg.format_version != CURRENT_DHT_NODES_FORMAT_VERSION {
        return Err(DhtNodesProtoError::UnsupportedFormatVersion {
            version: msg.format_version,
        });
    }

    let mut nodes = Vec::with_capacity(msg.nodes.len());
    for (index, raw_node) in msg.nodes.iter().enumerate() {
        nodes.push(decode_entry(index, raw_node)?);
    }

    Ok(PersistedNodeSnapshot {
        saved_at_unix: msg.saved_at_unix,
        nodes,
    })
}

fn prescan_node_count(mut cursor: &[u8]) -> Result<(), DhtNodesProtoError> {
    let mut count: usize = 0;
    let ctx = DecodeContext::default();

    while cursor.has_remaining() {
        let (tag, wire_type) = decode_key(&mut cursor)?;
        if tag == PERSISTED_NODE_SET_NODES_TAG {
            count += 1;
            if count > MAX_DECODED_PERSISTED_NODES {
                return Err(DhtNodesProtoError::TooManyNodes {
                    count,
                    max: MAX_DECODED_PERSISTED_NODES,
                });
            }
        }
        skip_field(wire_type, tag, &mut cursor, ctx.clone())?;
    }

    Ok(())
}

fn encode_entry(
    index: usize,
    entry: &PersistedNodeEntry,
) -> Result<dht_nodes_pb::PersistedNode, DhtNodesProtoError> {
    let port = entry.addr.port();
    if port == 0 {
        return Err(DhtNodesProtoError::InvalidNode {
            index,
            reason: "port must be in 1..=65535".to_owned(),
        });
    }

    let bep51_support = match entry.bep51_support {
        PersistedBep51Support::Unknown => dht_nodes_pb::Bep51SupportProto::Bep51SupportUnknown,
        PersistedBep51Support::Supported => dht_nodes_pb::Bep51SupportProto::Bep51SupportSupported,
        PersistedBep51Support::Unsupported => {
            dht_nodes_pb::Bep51SupportProto::Bep51SupportUnsupported
        }
    };

    Ok(dht_nodes_pb::PersistedNode {
        node_id: entry
            .id
            .map_or_else(Vec::new, |id| id.as_bytes().as_slice().to_vec()),
        ip: canonical_ip_bytes(entry.addr.ip()),
        port: u32::from(port),
        bep42_verified: entry.bep42_verified,
        bep51_support: bep51_support as i32,
        last_responded_unix: entry.last_responded_unix,
    })
}

fn canonical_ip_bytes(ip: IpAddr) -> Vec<u8> {
    match ip {
        IpAddr::V4(v4) => v4.octets().to_vec(),
        IpAddr::V6(v6) => match v6.to_ipv4_mapped() {
            Some(v4) => v4.octets().to_vec(),
            None => v6.octets().to_vec(),
        },
    }
}

fn decode_entry(
    index: usize,
    raw: &dht_nodes_pb::PersistedNode,
) -> Result<PersistedNodeEntry, DhtNodesProtoError> {
    let id = if raw.node_id.is_empty() {
        None
    } else {
        let parsed = NodeId::try_from(raw.node_id.as_slice()).map_err(|err| {
            DhtNodesProtoError::InvalidNode {
                index,
                reason: format!("invalid node_id: {err}"),
            }
        })?;
        Some(parsed)
    };

    let ip = decode_canonical_ip(index, &raw.ip)?;
    let port = u16::try_from(raw.port)
        .ok()
        .filter(|&p| p != 0)
        .ok_or_else(|| DhtNodesProtoError::InvalidNode {
            index,
            reason: format!("port {} must be in 1..=65535", raw.port),
        })?;

    let bep51_support = match dht_nodes_pb::Bep51SupportProto::try_from(raw.bep51_support) {
        Ok(dht_nodes_pb::Bep51SupportProto::Bep51SupportUnknown) => PersistedBep51Support::Unknown,
        Ok(dht_nodes_pb::Bep51SupportProto::Bep51SupportSupported) => {
            PersistedBep51Support::Supported
        }
        Ok(dht_nodes_pb::Bep51SupportProto::Bep51SupportUnsupported) => {
            PersistedBep51Support::Unsupported
        }
        Err(_) => {
            return Err(DhtNodesProtoError::InvalidNode {
                index,
                reason: format!("unknown bep51_support enum value {}", raw.bep51_support),
            });
        }
    };

    Ok(PersistedNodeEntry {
        id,
        addr: SocketAddr::new(ip, port),
        bep42_verified: raw.bep42_verified,
        bep51_support,
        last_responded_unix: raw.last_responded_unix,
    })
}

fn decode_canonical_ip(index: usize, bytes: &[u8]) -> Result<IpAddr, DhtNodesProtoError> {
    match bytes.len() {
        4 => {
            let octets: [u8; 4] = bytes.try_into().expect("checked length 4");
            Ok(IpAddr::V4(Ipv4Addr::from(octets)))
        }
        16 => {
            let octets: [u8; 16] = bytes.try_into().expect("checked length 16");
            let v6 = Ipv6Addr::from(octets);
            Ok(match v6.to_ipv4_mapped() {
                Some(v4) => IpAddr::V4(v4),
                None => IpAddr::V6(v6),
            })
        }
        len => Err(DhtNodesProtoError::InvalidNode {
            index,
            reason: format!("ip must be 4 or 16 bytes, got {len} bytes"),
        }),
    }
}

#[cfg(test)]
mod tests {
    use prost::encoding::{WireType, encode_key, encode_varint};

    use super::*;

    fn sample_v4_entry(port: u16) -> PersistedNodeEntry {
        PersistedNodeEntry {
            id: Some(NodeId::new([0xab; 20])),
            addr: SocketAddr::new(IpAddr::V4(Ipv4Addr::new(198, 51, 100, 10)), port),
            bep42_verified: true,
            bep51_support: PersistedBep51Support::Supported,
            last_responded_unix: 1_700_000_123,
        }
    }

    fn valid_pb_node(ip: Vec<u8>, port: u32) -> dht_nodes_pb::PersistedNode {
        dht_nodes_pb::PersistedNode {
            node_id: vec![0x11; 20],
            ip,
            port,
            bep42_verified: false,
            bep51_support: 0,
            last_responded_unix: 1_700_000_000,
        }
    }

    #[test]
    fn round_trip_covers_v4_v6_v4_mapped_bep51_empty_and_optional_node_id() {
        let empty = PersistedNodeSnapshot {
            saved_at_unix: 1_700_000_000,
            nodes: Vec::new(),
        };
        let empty_wire = encode_persisted_nodes(&empty).expect("empty snapshot encodes");
        assert_eq!(decode_persisted_nodes(&empty_wire), Ok(empty));

        let mapped_v6 = Ipv4Addr::new(203, 0, 113, 5).to_ipv6_mapped();
        let entries = vec![
            PersistedNodeEntry {
                id: Some(NodeId::new([0x11; 20])),
                addr: "198.51.100.10:6881".parse().unwrap(),
                bep42_verified: true,
                bep51_support: PersistedBep51Support::Supported,
                last_responded_unix: 1_700_000_001,
            },
            PersistedNodeEntry {
                id: None,
                addr: "[2001:db8::1]:6882".parse().unwrap(),
                bep42_verified: false,
                bep51_support: PersistedBep51Support::Unknown,
                last_responded_unix: 1_700_000_002,
            },
            PersistedNodeEntry {
                id: Some(NodeId::new([0x22; 20])),
                addr: SocketAddr::new(IpAddr::V6(mapped_v6), 6883),
                bep42_verified: true,
                bep51_support: PersistedBep51Support::Unsupported,
                last_responded_unix: u64::MAX,
            },
        ];

        let wire = encode_persisted_nodes(&PersistedNodeSnapshot {
            saved_at_unix: 1_700_000_999,
            nodes: entries.clone(),
        })
        .expect("mixed snapshot encodes");

        // Verify IPv4-mapped IPv6 was canonicalized to 4-byte IPv4 on wire and on decode
        let raw_pb = dht_nodes_pb::PersistedNodeSet::decode(wire.as_slice()).unwrap();
        assert_eq!(raw_pb.format_version, CURRENT_DHT_NODES_FORMAT_VERSION);
        assert_eq!(raw_pb.nodes[2].ip, vec![203, 0, 113, 5]);

        let decoded = decode_persisted_nodes(&wire).expect("mixed snapshot decodes");
        assert_eq!(decoded.saved_at_unix, 1_700_000_999);
        assert_eq!(decoded.nodes[0], entries[0]);
        assert_eq!(decoded.nodes[1], entries[1]);
        assert_eq!(decoded.nodes[2].addr, "203.0.113.5:6883".parse().unwrap());
        assert_eq!(decoded.nodes[2].id, entries[2].id);
        assert_eq!(
            decoded.nodes[2].bep51_support,
            PersistedBep51Support::Unsupported
        );
        assert_eq!(decoded.nodes[2].last_responded_unix, u64::MAX);

        // Raw 16-byte ::ffff:a.b.c.d encoded directly in protobuf also canonicalizes to IPv4
        let raw_mapped = dht_nodes_pb::PersistedNodeSet {
            format_version: CURRENT_DHT_NODES_FORMAT_VERSION,
            saved_at_unix: 42,
            nodes: vec![valid_pb_node(mapped_v6.octets().to_vec(), 6884)],
        }
        .encode_to_vec();
        let decoded_mapped = decode_persisted_nodes(&raw_mapped).unwrap();
        assert_eq!(
            decoded_mapped.nodes[0].addr,
            "203.0.113.5:6884".parse().unwrap()
        );
    }

    #[test]
    fn encode_rejects_zero_port_and_node_count_over_limit() {
        let zero_port = PersistedNodeSnapshot {
            saved_at_unix: 100,
            nodes: vec![sample_v4_entry(6881), sample_v4_entry(0)],
        };
        assert!(matches!(
            encode_persisted_nodes(&zero_port),
            Err(DhtNodesProtoError::InvalidNode { index: 1, .. })
        ));

        let too_many = PersistedNodeSnapshot {
            saved_at_unix: 100,
            nodes: vec![sample_v4_entry(6881); MAX_DECODED_PERSISTED_NODES + 1],
        };
        assert_eq!(
            encode_persisted_nodes(&too_many),
            Err(DhtNodesProtoError::TooManyNodes {
                count: MAX_DECODED_PERSISTED_NODES + 1,
                max: MAX_DECODED_PERSISTED_NODES,
            })
        );
    }

    #[test]
    fn decode_enforces_exact_8mib_size_boundaries() {
        let base = encode_persisted_nodes(&PersistedNodeSnapshot {
            saved_at_unix: 1_700_000_000,
            nodes: vec![sample_v4_entry(6881)],
        })
        .unwrap();

        // Build an unknown length-delimited top-level field (tag 99) to hit exact target sizes.
        let make_sized_payload = |target_len: usize| -> Vec<u8> {
            let mut key_and_len = Vec::new();
            encode_key(99, WireType::LengthDelimited, &mut key_and_len);
            // Payload length around 8 MiB takes a 4-byte varint.
            let approx_pad = target_len - base.len() - key_and_len.len() - 4;
            encode_varint(approx_pad as u64, &mut key_and_len);
            let actual_pad = target_len - base.len() - key_and_len.len();
            let mut out = Vec::with_capacity(target_len);
            out.extend_from_slice(&base);
            encode_key(99, WireType::LengthDelimited, &mut out);
            encode_varint(actual_pad as u64, &mut out);
            out.resize(target_len, 0xaa);
            assert_eq!(out.len(), target_len);
            out
        };

        let under = make_sized_payload(MAX_PERSISTED_NODES_FILE_BYTES - 1);
        assert_eq!(
            decode_persisted_nodes(&under).unwrap().nodes,
            vec![sample_v4_entry(6881)]
        );

        let exact = make_sized_payload(MAX_PERSISTED_NODES_FILE_BYTES);
        assert_eq!(
            decode_persisted_nodes(&exact).unwrap().nodes,
            vec![sample_v4_entry(6881)]
        );

        let over = vec![0u8; MAX_PERSISTED_NODES_FILE_BYTES + 1];
        assert_eq!(
            decode_persisted_nodes(&over),
            Err(DhtNodesProtoError::TooLarge {
                bytes: MAX_PERSISTED_NODES_FILE_BYTES + 1,
                max: MAX_PERSISTED_NODES_FILE_BYTES,
            })
        );
    }

    #[test]
    fn decode_prescan_stops_repeated_empty_node_bomb_in_o1_memory() {
        let mut at_limit = Vec::with_capacity(2 + MAX_DECODED_PERSISTED_NODES * 2);
        at_limit.extend_from_slice(&[0x08, 0x01]); // format_version = 1
        for _ in 0..MAX_DECODED_PERSISTED_NODES {
            at_limit.extend_from_slice(&[0x1a, 0x00]); // empty PersistedNode (field 3)
        }
        // Exactly 131,072 entries passes the count pre-scan and fails semantic validation at index 0.
        assert!(matches!(
            decode_persisted_nodes(&at_limit),
            Err(DhtNodesProtoError::InvalidNode { index: 0, .. })
        ));

        // Adding a 131,073rd 0x1a 0x00 entry fails immediately in the pre-scan with TooManyNodes.
        at_limit.extend_from_slice(&[0x1a, 0x00]);
        assert_eq!(
            decode_persisted_nodes(&at_limit),
            Err(DhtNodesProtoError::TooManyNodes {
                count: MAX_DECODED_PERSISTED_NODES + 1,
                max: MAX_DECODED_PERSISTED_NODES,
            })
        );
    }

    #[test]
    fn decode_rejects_corrupt_wire_and_unsupported_format_versions() {
        for malformed in [
            b"\x08\x80".as_slice(),
            b"\x0f",
            b"\x1a\x10short",
            b"\x1a\x03\x12\x10a",
        ] {
            assert!(
                matches!(
                    decode_persisted_nodes(malformed),
                    Err(DhtNodesProtoError::Decode(_))
                ),
                "expected Decode error for {malformed:02x?}"
            );
        }

        // format_version == 0 (empty payload or explicit 0) and format_version == 2
        assert_eq!(
            decode_persisted_nodes(b""),
            Err(DhtNodesProtoError::UnsupportedFormatVersion { version: 0 })
        );
        for version in [0u32, 2] {
            let wire = dht_nodes_pb::PersistedNodeSet {
                format_version: version,
                saved_at_unix: 100,
                nodes: Vec::new(),
            }
            .encode_to_vec();
            assert_eq!(
                decode_persisted_nodes(&wire),
                Err(DhtNodesProtoError::UnsupportedFormatVersion { version })
            );
        }
    }

    #[test]
    fn decode_rejects_invalid_node_fields_and_preserves_forward_compatible_unknown_fields() {
        let wrap = |node: dht_nodes_pb::PersistedNode| -> Vec<u8> {
            dht_nodes_pb::PersistedNodeSet {
                format_version: CURRENT_DHT_NODES_FORMAT_VERSION,
                saved_at_unix: 1_700_000_000,
                nodes: vec![node],
            }
            .encode_to_vec()
        };

        // Bad ip lengths: 0, 3, 5, 15, 17
        for bad_len in [0usize, 3, 5, 15, 17] {
            let wire = wrap(valid_pb_node(vec![1; bad_len], 6881));
            assert!(
                matches!(
                    decode_persisted_nodes(&wire),
                    Err(DhtNodesProtoError::InvalidNode { index: 0, .. })
                ),
                "expected InvalidNode for ip len {bad_len}"
            );
        }

        // Bad ports: 0, 65536
        for bad_port in [0u32, 65_536] {
            let wire = wrap(valid_pb_node(vec![198, 51, 100, 1], bad_port));
            assert!(
                matches!(
                    decode_persisted_nodes(&wire),
                    Err(DhtNodesProtoError::InvalidNode { index: 0, .. })
                ),
                "expected InvalidNode for port {bad_port}"
            );
        }

        // Bad node_id lengths: 19, 21
        for bad_id_len in [19usize, 21] {
            let mut node = valid_pb_node(vec![198, 51, 100, 1], 6881);
            node.node_id = vec![0xaa; bad_id_len];
            let wire = wrap(node);
            assert!(
                matches!(
                    decode_persisted_nodes(&wire),
                    Err(DhtNodesProtoError::InvalidNode { index: 0, .. })
                ),
                "expected InvalidNode for node_id len {bad_id_len}"
            );
        }

        // Unknown bep51_support enum values: 3, -1
        for bad_enum in [3i32, -1] {
            let mut node = valid_pb_node(vec![198, 51, 100, 1], 6881);
            node.bep51_support = bad_enum;
            let wire = wrap(node);
            assert!(
                matches!(
                    decode_persisted_nodes(&wire),
                    Err(DhtNodesProtoError::InvalidNode { index: 0, .. })
                ),
                "expected InvalidNode for bep51_support={bad_enum}"
            );
        }

        // Forward-compatible unknown top-level fields (varint, 64-bit, length-delimited, 32-bit)
        let entry = sample_v4_entry(6881);
        let mut forward_compat = encode_persisted_nodes(&PersistedNodeSnapshot {
            saved_at_unix: 1_700_000_555,
            nodes: vec![entry.clone()],
        })
        .unwrap();
        encode_key(50, WireType::Varint, &mut forward_compat);
        encode_varint(999, &mut forward_compat);
        encode_key(51, WireType::SixtyFourBit, &mut forward_compat);
        forward_compat.extend_from_slice(&[1, 2, 3, 4, 5, 6, 7, 8]);
        encode_key(52, WireType::LengthDelimited, &mut forward_compat);
        encode_varint(3, &mut forward_compat);
        forward_compat.extend_from_slice(b"abc");
        encode_key(53, WireType::ThirtyTwoBit, &mut forward_compat);
        forward_compat.extend_from_slice(&[9, 10, 11, 12]);

        let decoded = decode_persisted_nodes(&forward_compat)
            .expect("unknown top-level fields in format_version 1 must be ignored");
        assert_eq!(decoded.saved_at_unix, 1_700_000_555);
        assert_eq!(decoded.nodes, vec![entry]);
    }
}
