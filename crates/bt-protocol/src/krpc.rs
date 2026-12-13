//! Dual-stack IPv4/IPv6 KRPC DHT message codec (BEP 5, BEP 32, BEP 51).

use std::fmt;
use std::hash::{Hash, Hasher};
use std::io::Write as _;
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6};
use std::num::NonZeroU16;

use crate::bencode::{BValue, BencodeError, KRPC_BENCODE_LIMITS, decode_exact};
use crate::id::{DhtHash, NodeId};

/// Errors produced when validating or decoding KRPC DHT messages.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum KrpcCodecError {
    /// Underlying bencode decoding failed.
    #[error("bencode decode error: {0}")]
    Bencode(#[from] BencodeError),
    /// Root KRPC payload was not a bencode dictionary.
    #[error("KRPC root value must be a dictionary")]
    RootNotDict,
    /// Transaction ID length was outside `1..=64` bytes.
    #[error("invalid KRPC transaction ID length: {len} (expected 1..=64)")]
    InvalidTxIdLength {
        /// Actual byte length provided.
        len: usize,
    },
    /// Compact node constructor received port 0, an unspecified IP, or an IPv4-mapped IPv6 address.
    #[error("invalid compact node address")]
    InvalidNodeAddress,
    /// Required KRPC dictionary field was missing.
    #[error("missing required KRPC field `{0}`")]
    MissingField(&'static str),
    /// KRPC field had an unexpected type or out-of-range value.
    #[error("invalid KRPC field `{0}`")]
    InvalidField(&'static str),
    /// Compact byte-slice field (`nodes`, `nodes6`, `samples`) had a non-multiple byte length.
    #[error("invalid compact `{field}` length {len} (must be a multiple of {stride})")]
    InvalidCompactLength {
        /// Field name.
        field: &'static str,
        /// Actual byte length.
        len: usize,
        /// Required element stride in bytes.
        stride: usize,
    },
    /// Unknown or invalid KRPC `y` message type byte string.
    #[error("unknown KRPC message type `y`")]
    UnknownMessageType,
}

/// Inline stack-allocated KRPC transaction identifier (`1..=64` bytes).
#[derive(Clone, Copy)]
pub struct TxId {
    buf: [u8; 64],
    len: u8,
}

impl TxId {
    /// Creates a [`TxId`] from `1..=64` bytes.
    ///
    /// # Errors
    ///
    /// Returns [`KrpcCodecError::InvalidTxIdLength`] if `bytes` is empty or longer than 64 bytes.
    pub fn new(bytes: &[u8]) -> Result<Self, KrpcCodecError> {
        if bytes.is_empty() || bytes.len() > 64 {
            return Err(KrpcCodecError::InvalidTxIdLength { len: bytes.len() });
        }
        let mut buf = [0u8; 64];
        buf[..bytes.len()].copy_from_slice(bytes);
        #[allow(clippy::cast_possible_truncation)]
        Ok(Self {
            buf,
            len: bytes.len() as u8,
        })
    }

    /// Returns the active transaction ID bytes.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.buf[..usize::from(self.len)]
    }
}

impl PartialEq for TxId {
    fn eq(&self, other: &Self) -> bool {
        self.as_bytes() == other.as_bytes()
    }
}

impl Eq for TxId {}

impl Hash for TxId {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.as_bytes().hash(state);
    }
}

impl fmt::Debug for TxId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("TxId").field(&self.as_bytes()).finish()
    }
}

impl AsRef<[u8]> for TxId {
    fn as_ref(&self) -> &[u8] {
        self.as_bytes()
    }
}

impl TryFrom<&[u8]> for TxId {
    type Error = KrpcCodecError;

    fn try_from(value: &[u8]) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

/// BEP 32 address-family preference in DHT queries (`"n4"`, `"n6"`, or both).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Want {
    /// Request IPv4 compact nodes (`["n4"]`).
    N4,
    /// Request IPv6 compact nodes (`["n6"]`).
    N6,
    /// Request both IPv4 and IPv6 compact nodes (`["n4", "n6"]`).
    Both,
}

/// Validated 26-byte compact IPv4 DHT node contact (`port != 0`, non-unspecified IP).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct CompactNodeV4 {
    id: NodeId,
    addr: SocketAddrV4,
}

impl CompactNodeV4 {
    /// Constructs a validated IPv4 compact node contact.
    ///
    /// # Errors
    ///
    /// Returns [`KrpcCodecError::InvalidNodeAddress`] if `addr.port() == 0` or `addr.ip()` is unspecified.
    pub fn new(id: NodeId, addr: SocketAddrV4) -> Result<Self, KrpcCodecError> {
        if addr.port() == 0 || addr.ip().is_unspecified() {
            return Err(KrpcCodecError::InvalidNodeAddress);
        }
        Ok(Self { id, addr })
    }

    /// Returns the node's 160-bit DHT identifier.
    #[must_use]
    pub const fn id(&self) -> NodeId {
        self.id
    }

    /// Returns the node's IPv4 socket endpoint.
    #[must_use]
    pub const fn addr(&self) -> SocketAddrV4 {
        self.addr
    }
}

/// Validated 38-byte compact IPv6 DHT node contact (`port != 0`, non-unspecified, non-IPv4-mapped).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct CompactNodeV6 {
    id: NodeId,
    addr: SocketAddrV6,
}

impl CompactNodeV6 {
    /// Constructs a validated IPv6 compact node contact.
    ///
    /// # Errors
    ///
    /// Returns [`KrpcCodecError::InvalidNodeAddress`] if `addr.port() == 0`, `addr.ip()` is
    /// unspecified, or `addr.ip()` is IPv4-mapped (`::ffff:a.b.c.d`).
    pub fn new(id: NodeId, addr: SocketAddrV6) -> Result<Self, KrpcCodecError> {
        if addr.port() == 0 || addr.ip().is_unspecified() || addr.ip().to_ipv4_mapped().is_some() {
            return Err(KrpcCodecError::InvalidNodeAddress);
        }
        Ok(Self { id, addr })
    }

    /// Returns the node's 160-bit DHT identifier.
    #[must_use]
    pub const fn id(&self) -> NodeId {
        self.id
    }

    /// Returns the node's IPv6 socket endpoint.
    #[must_use]
    pub const fn addr(&self) -> SocketAddrV6 {
        self.addr
    }
}

/// Peer TCP/uTP port advertised in an `announce_peer` query (BEP 5).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AnnouncePort {
    /// Explicit non-zero port number (`implied_port` absent or `0`).
    Explicit(NonZeroU16),
    /// Infer port from UDP packet source (`implied_port != 0`).
    Implied,
}

/// Known outbound KRPC query variants (`y = "q"`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KrpcQueryOut {
    /// `ping` liveness check.
    Ping {
        /// Querying node's ID.
        id: NodeId,
    },
    /// `find_node` Kademlia lookup.
    FindNode {
        /// Querying node's ID.
        id: NodeId,
        /// Target node ID.
        target: NodeId,
        /// Optional BEP 32 address-family preference.
        want: Option<Want>,
    },
    /// `get_peers` info-hash lookup.
    GetPeers {
        /// Querying node's ID.
        id: NodeId,
        /// 20-byte DHT lookup key.
        info_hash: DhtHash,
        /// Optional BEP 32 address-family preference.
        want: Option<Want>,
    },
    /// `announce_peer` peer advertisement.
    AnnouncePeer {
        /// Querying node's ID.
        id: NodeId,
        /// 20-byte DHT lookup key.
        info_hash: DhtHash,
        /// Explicit or implied peer port.
        port: AnnouncePort,
        /// Token previously returned by `get_peers`.
        token: Vec<u8>,
    },
    /// BEP 51 `sample_infohashes` query.
    SampleInfohashes {
        /// Querying node's ID.
        id: NodeId,
        /// Target keyspace position.
        target: NodeId,
        /// Optional BEP 32 address-family preference.
        want: Option<Want>,
    },
}

/// Inbound KRPC query (`y = "q"`), preserving unknown query methods without panicking.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KrpcQueryIn {
    /// A recognized KRPC query method.
    Known(KrpcQueryOut),
    /// An unrecognized KRPC query method.
    Unknown {
        /// Raw method name from `"q"`.
        method: Vec<u8>,
        /// Optional querying node ID from `"a.id"` if present and 20 bytes.
        id: Option<NodeId>,
    },
}

/// KRPC response payload (`y = "r"`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KrpcResponse {
    /// Responding node's ID.
    pub id: NodeId,
    /// Optional `announce_peer` write token.
    pub token: Option<Vec<u8>>,
    /// Decoded valid IPv4 compact node contacts.
    pub nodes: Vec<CompactNodeV4>,
    /// Decoded valid IPv6 compact node contacts.
    pub nodes6: Vec<CompactNodeV6>,
    /// Decoded peer endpoints (`SocketAddr::V4` or `SocketAddr::V6`).
    pub values: Vec<SocketAddr>,
    /// BEP 51 sampled info-hashes (`None` = key absent, `Some([])` = present with 0 hashes).
    pub samples: Option<Vec<DhtHash>>,
    /// BEP 51 recommended re-query interval in seconds.
    pub interval: Option<u32>,
    /// BEP 51 estimated total info-hashes stored by the responder.
    ///
    /// Outbound values exceeding `i64::MAX` saturate to `i64::MAX` on the wire because bencode
    /// integers are signed 64-bit values.
    pub num: Option<u64>,
}

/// Standard BEP 5 KRPC error codes plus forward-compatible `Other(i64)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum KrpcErrorCode {
    /// `201`: Generic error.
    Generic,
    /// `202`: Server error.
    Server,
    /// `203`: Protocol error (malformed packet, invalid arguments, bad token).
    Protocol,
    /// `204`: Method unknown.
    MethodUnknown,
    /// Unrecognized integer error code.
    Other(i64),
}

impl KrpcErrorCode {
    /// Converts a raw KRPC error code integer into [`KrpcErrorCode`].
    #[must_use]
    pub const fn from_i64(code: i64) -> Self {
        match code {
            201 => Self::Generic,
            202 => Self::Server,
            203 => Self::Protocol,
            204 => Self::MethodUnknown,
            other => Self::Other(other),
        }
    }

    /// Converts this [`KrpcErrorCode`] into its wire integer value.
    #[must_use]
    pub const fn to_i64(self) -> i64 {
        match self {
            Self::Generic => 201,
            Self::Server => 202,
            Self::Protocol => 203,
            Self::MethodUnknown => 204,
            Self::Other(code) => code,
        }
    }
}

/// KRPC error body (`y = "e"`, `e = [code, message]`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KrpcError {
    /// Error code.
    pub code: KrpcErrorCode,
    /// Human-readable error message (lossily UTF-8 decoded on inbound packets).
    pub message: String,
}

/// Outbound KRPC message envelope (`encode_krpc` is total/infallible).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KrpcMessageOut {
    /// Transaction ID (`"t"`).
    pub tx_id: TxId,
    /// Optional BEP 42 external endpoint (`"ip"`).
    pub external_ip: Option<SocketAddr>,
    /// Message body (`"q"`, `"r"`, or `"e"`).
    pub body: KrpcBodyOut,
}

/// Outbound KRPC message body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KrpcBodyOut {
    /// Query (`y = "q"`).
    Query(KrpcQueryOut),
    /// Response (`y = "r"`).
    Response(KrpcResponse),
    /// Error (`y = "e"`).
    Error(KrpcError),
}

/// Inbound KRPC message envelope.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KrpcMessageIn {
    /// Transaction ID (`"t"`).
    pub tx_id: TxId,
    /// Advisory BEP 42 external endpoint (`"ip"`), failing open to `None` if malformed.
    pub external_ip: Option<SocketAddr>,
    /// Message body (`"q"`, `"r"`, or `"e"`).
    pub body: KrpcBodyIn,
}

/// Inbound KRPC message body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KrpcBodyIn {
    /// Query (`y = "q"`).
    Query(KrpcQueryIn),
    /// Response (`y = "r"`).
    Response(KrpcResponse),
    /// Error (`y = "e"`).
    Error(KrpcError),
}

/// Encodes an outbound KRPC message into canonical bencode bytes.
///
/// This encoder writes keys directly in strict lexicographical byte order and is infallible.
#[must_use]
pub fn encode_krpc(msg: &KrpcMessageOut) -> Vec<u8> {
    let mut out = Vec::with_capacity(128);
    out.push(b'd');

    match &msg.body {
        KrpcBodyOut::Query(query) => {
            write_query_a_entry(query, &mut out);
            write_optional_external_ip(msg.external_ip, &mut out);
            write_bytes_entry(b"q", query_method_name(query), &mut out);
            write_bytes_entry(b"t", msg.tx_id.as_bytes(), &mut out);
            write_bytes_entry(b"y", b"q", &mut out);
        }
        KrpcBodyOut::Response(resp) => {
            write_optional_external_ip(msg.external_ip, &mut out);
            write_response_r_entry(resp, &mut out);
            write_bytes_entry(b"t", msg.tx_id.as_bytes(), &mut out);
            write_bytes_entry(b"y", b"r", &mut out);
        }
        KrpcBodyOut::Error(err) => {
            write_bbytes(b"e", &mut out);
            let _ = write!(out, "li{}e", err.code.to_i64());
            write_bbytes(err.message.as_bytes(), &mut out);
            out.push(b'e');
            write_optional_external_ip(msg.external_ip, &mut out);
            write_bytes_entry(b"t", msg.tx_id.as_bytes(), &mut out);
            write_bytes_entry(b"y", b"e", &mut out);
        }
    }

    out.push(b'e');
    out
}

/// Decodes an untrusted KRPC UDP packet under [`KRPC_BENCODE_LIMITS`].
///
/// # Errors
///
/// Returns [`KrpcCodecError`] on malformed bencode, missing/invalid required fields,
/// non-multiple compact slice lengths, or invalid `y` / `t` fields.
pub fn decode_krpc(input: &[u8]) -> Result<KrpcMessageIn, KrpcCodecError> {
    let root = decode_exact(input, KRPC_BENCODE_LIMITS)?;
    if root.as_dict().is_none() {
        return Err(KrpcCodecError::RootNotDict);
    }

    let tx_bytes = root
        .dict_get(b"t")
        .ok_or(KrpcCodecError::MissingField("t"))?
        .as_bytes()
        .ok_or(KrpcCodecError::InvalidField("t"))?;
    let tx_id = TxId::new(tx_bytes)?;

    let y_bytes = root
        .dict_get(b"y")
        .ok_or(KrpcCodecError::MissingField("y"))?
        .as_bytes()
        .ok_or(KrpcCodecError::InvalidField("y"))?;

    let external_ip = root.dict_get(b"ip").and_then(parse_advisory_external_ip);

    let body = match y_bytes {
        b"q" => KrpcBodyIn::Query(decode_query(&root)?),
        b"r" => KrpcBodyIn::Response(decode_response(&root)?),
        b"e" => KrpcBodyIn::Error(decode_error(&root)?),
        _ => return Err(KrpcCodecError::UnknownMessageType),
    };

    Ok(KrpcMessageIn {
        tx_id,
        external_ip,
        body,
    })
}

fn write_bbytes(bytes: &[u8], out: &mut Vec<u8>) {
    let _ = write!(out, "{}:", bytes.len());
    out.extend_from_slice(bytes);
}

fn write_bytes_entry(key: &[u8], val: &[u8], out: &mut Vec<u8>) {
    write_bbytes(key, out);
    write_bbytes(val, out);
}

fn write_int_entry(key: &[u8], val: i64, out: &mut Vec<u8>) {
    write_bbytes(key, out);
    let _ = write!(out, "i{val}e");
}

fn write_optional_want(want: Option<Want>, out: &mut Vec<u8>) {
    if let Some(w) = want {
        write_bbytes(b"want", out);
        match w {
            Want::N4 => out.extend_from_slice(b"l2:n4e"),
            Want::N6 => out.extend_from_slice(b"l2:n6e"),
            Want::Both => out.extend_from_slice(b"l2:n42:n6e"),
        }
    }
}

fn write_compact_addr(addr: SocketAddr, out: &mut Vec<u8>) {
    match addr {
        SocketAddr::V4(v4) => {
            out.extend_from_slice(&v4.ip().octets());
            out.extend_from_slice(&v4.port().to_be_bytes());
        }
        SocketAddr::V6(v6) => {
            if let Some(v4) = v6.ip().to_ipv4_mapped() {
                out.extend_from_slice(&v4.octets());
            } else {
                out.extend_from_slice(&v6.ip().octets());
            }
            out.extend_from_slice(&v6.port().to_be_bytes());
        }
    }
}

fn write_optional_external_ip(external_ip: Option<SocketAddr>, out: &mut Vec<u8>) {
    if let Some(addr) = external_ip {
        let mut buf = Vec::with_capacity(18);
        write_compact_addr(addr, &mut buf);
        write_bytes_entry(b"ip", &buf, out);
    }
}

const fn query_method_name(query: &KrpcQueryOut) -> &'static [u8] {
    match query {
        KrpcQueryOut::Ping { .. } => b"ping",
        KrpcQueryOut::FindNode { .. } => b"find_node",
        KrpcQueryOut::GetPeers { .. } => b"get_peers",
        KrpcQueryOut::AnnouncePeer { .. } => b"announce_peer",
        KrpcQueryOut::SampleInfohashes { .. } => b"sample_infohashes",
    }
}

fn write_query_a_entry(query: &KrpcQueryOut, out: &mut Vec<u8>) {
    write_bbytes(b"a", out);
    out.push(b'd');
    // Keys within `a` are written in strict ASCII lexicographical order.
    match query {
        KrpcQueryOut::Ping { id } => {
            write_bytes_entry(b"id", id.as_bytes(), out);
        }
        KrpcQueryOut::FindNode { id, target, want }
        | KrpcQueryOut::SampleInfohashes { id, target, want } => {
            write_bytes_entry(b"id", id.as_bytes(), out);
            write_bytes_entry(b"target", target.as_bytes(), out);
            write_optional_want(*want, out);
        }
        KrpcQueryOut::GetPeers {
            id,
            info_hash,
            want,
        } => {
            write_bytes_entry(b"id", id.as_bytes(), out);
            write_bytes_entry(b"info_hash", info_hash.as_bytes(), out);
            write_optional_want(*want, out);
        }
        KrpcQueryOut::AnnouncePeer {
            id,
            info_hash,
            port,
            token,
        } => {
            write_bytes_entry(b"id", id.as_bytes(), out);
            let port_num = match port {
                AnnouncePort::Explicit(p) => i64::from(p.get()),
                AnnouncePort::Implied => {
                    write_int_entry(b"implied_port", 1, out);
                    0
                }
            };
            write_bytes_entry(b"info_hash", info_hash.as_bytes(), out);
            write_int_entry(b"port", port_num, out);
            write_bytes_entry(b"token", token, out);
        }
    }
    out.push(b'e');
}

fn write_response_r_entry(resp: &KrpcResponse, out: &mut Vec<u8>) {
    write_bbytes(b"r", out);
    out.push(b'd');
    // Keys within `r` are written in strict ASCII order:
    // "id" < "interval" < "nodes" < "nodes6" < "num" < "samples" < "token" < "values".
    write_bytes_entry(b"id", resp.id.as_bytes(), out);

    if let Some(interval) = resp.interval {
        write_int_entry(b"interval", i64::from(interval), out);
    }

    if !resp.nodes.is_empty() {
        let mut buf = Vec::with_capacity(resp.nodes.len() * 26);
        for node in &resp.nodes {
            buf.extend_from_slice(node.id().as_bytes());
            buf.extend_from_slice(&node.addr().ip().octets());
            buf.extend_from_slice(&node.addr().port().to_be_bytes());
        }
        write_bytes_entry(b"nodes", &buf, out);
    }

    if !resp.nodes6.is_empty() {
        let mut buf = Vec::with_capacity(resp.nodes6.len() * 38);
        for node in &resp.nodes6 {
            buf.extend_from_slice(node.id().as_bytes());
            buf.extend_from_slice(&node.addr().ip().octets());
            buf.extend_from_slice(&node.addr().port().to_be_bytes());
        }
        write_bytes_entry(b"nodes6", &buf, out);
    }

    if let Some(num) = resp.num {
        write_int_entry(b"num", i64::try_from(num).unwrap_or(i64::MAX), out);
    }

    if let Some(samples) = &resp.samples {
        let mut buf = Vec::with_capacity(samples.len() * 20);
        for hash in samples {
            buf.extend_from_slice(hash.as_bytes());
        }
        write_bytes_entry(b"samples", &buf, out);
    }

    if let Some(token) = &resp.token {
        write_bytes_entry(b"token", token, out);
    }

    if !resp.values.is_empty() {
        write_bbytes(b"values", out);
        out.push(b'l');
        let mut entry = Vec::with_capacity(18);
        for &addr in &resp.values {
            entry.clear();
            write_compact_addr(addr, &mut entry);
            write_bbytes(&entry, out);
        }
        out.push(b'e');
    }

    out.push(b'e');
}

fn require_bytes_field<'a>(
    dict: &BValue<'a>,
    key: &'static str,
) -> Result<&'a [u8], KrpcCodecError> {
    dict.dict_get(key.as_bytes())
        .ok_or(KrpcCodecError::MissingField(key))?
        .as_bytes()
        .ok_or(KrpcCodecError::InvalidField(key))
}

fn require_id_20<T>(dict: &BValue<'_>, key: &'static str) -> Result<T, KrpcCodecError>
where
    for<'a> T: TryFrom<&'a [u8]>,
{
    let bytes = require_bytes_field(dict, key)?;
    T::try_from(bytes).map_err(|_| KrpcCodecError::InvalidField(key))
}

fn parse_want(dict: &BValue<'_>) -> Result<Option<Want>, KrpcCodecError> {
    let Some(val) = dict.dict_get(b"want") else {
        return Ok(None);
    };
    let list = val.as_list().ok_or(KrpcCodecError::InvalidField("want"))?;
    let mut n4 = false;
    let mut n6 = false;
    for item in list {
        let entry = item
            .as_bytes()
            .ok_or(KrpcCodecError::InvalidField("want"))?;
        match entry {
            b"n4" => n4 = true,
            b"n6" => n6 = true,
            _ => {}
        }
    }
    Ok(match (n4, n6) {
        (true, true) => Some(Want::Both),
        (true, false) => Some(Want::N4),
        (false, true) => Some(Want::N6),
        (false, false) => None,
    })
}

fn parse_compact_v4(bytes: &[u8]) -> Option<SocketAddrV4> {
    let [a, b, c, d, p0, p1] = *bytes else {
        return None;
    };
    let ip = Ipv4Addr::new(a, b, c, d);
    let port = u16::from_be_bytes([p0, p1]);
    if port == 0 || ip.is_unspecified() {
        return None;
    }
    Some(SocketAddrV4::new(ip, port))
}

fn parse_compact_v6(bytes: &[u8]) -> Option<SocketAddr> {
    if bytes.len() != 18 {
        return None;
    }
    let ip_bytes: [u8; 16] = bytes[..16].try_into().ok()?;
    let port = u16::from_be_bytes([bytes[16], bytes[17]]);
    let ip = Ipv6Addr::from(ip_bytes);
    if port == 0 || ip.is_unspecified() {
        return None;
    }
    if let Some(v4) = ip.to_ipv4_mapped() {
        if v4.is_unspecified() {
            return None;
        }
        return Some(SocketAddr::V4(SocketAddrV4::new(v4, port)));
    }
    Some(SocketAddr::V6(SocketAddrV6::new(ip, port, 0, 0)))
}

fn parse_advisory_external_ip(val: &BValue<'_>) -> Option<SocketAddr> {
    let bytes = val.as_bytes()?;
    match bytes.len() {
        6 => parse_compact_v4(bytes).map(SocketAddr::V4),
        18 => parse_compact_v6(bytes),
        _ => None,
    }
}

fn decode_query(root: &BValue<'_>) -> Result<KrpcQueryIn, KrpcCodecError> {
    let method = require_bytes_field(root, "q")?;
    let args = root
        .dict_get(b"a")
        .ok_or(KrpcCodecError::MissingField("a"))?;
    if args.as_dict().is_none() {
        return Err(KrpcCodecError::InvalidField("a"));
    }

    match method {
        b"ping" => {
            let id = require_id_20(args, "id")?;
            Ok(KrpcQueryIn::Known(KrpcQueryOut::Ping { id }))
        }
        b"find_node" => {
            let id = require_id_20(args, "id")?;
            let target = require_id_20(args, "target")?;
            let want = parse_want(args)?;
            Ok(KrpcQueryIn::Known(KrpcQueryOut::FindNode {
                id,
                target,
                want,
            }))
        }
        b"get_peers" => {
            let id = require_id_20(args, "id")?;
            let info_hash = require_id_20(args, "info_hash")?;
            let want = parse_want(args)?;
            Ok(KrpcQueryIn::Known(KrpcQueryOut::GetPeers {
                id,
                info_hash,
                want,
            }))
        }
        b"announce_peer" => {
            let id = require_id_20(args, "id")?;
            let info_hash = require_id_20(args, "info_hash")?;
            let token = require_bytes_field(args, "token")?.to_vec();
            let port = decode_announce_port(args)?;
            Ok(KrpcQueryIn::Known(KrpcQueryOut::AnnouncePeer {
                id,
                info_hash,
                port,
                token,
            }))
        }
        b"sample_infohashes" => {
            let id = require_id_20(args, "id")?;
            let target = require_id_20(args, "target")?;
            let want = parse_want(args)?;
            Ok(KrpcQueryIn::Known(KrpcQueryOut::SampleInfohashes {
                id,
                target,
                want,
            }))
        }
        _ => {
            let id = args
                .dict_get(b"id")
                .and_then(BValue::as_bytes)
                .and_then(|b| NodeId::try_from(b).ok());
            Ok(KrpcQueryIn::Unknown {
                method: method.to_vec(),
                id,
            })
        }
    }
}

fn decode_announce_port(args: &BValue<'_>) -> Result<AnnouncePort, KrpcCodecError> {
    let implied = match args.dict_get(b"implied_port") {
        Some(val) => {
            let n = val
                .as_int()
                .ok_or(KrpcCodecError::InvalidField("implied_port"))?;
            if n < 0 {
                return Err(KrpcCodecError::InvalidField("implied_port"));
            }
            n != 0
        }
        None => false,
    };

    if implied {
        return Ok(AnnouncePort::Implied);
    }

    let raw_port = args
        .dict_get(b"port")
        .ok_or(KrpcCodecError::MissingField("port"))?
        .as_int()
        .ok_or(KrpcCodecError::InvalidField("port"))?;
    let port_u16 = u16::try_from(raw_port).map_err(|_| KrpcCodecError::InvalidField("port"))?;
    let port = NonZeroU16::new(port_u16).ok_or(KrpcCodecError::InvalidField("port"))?;
    Ok(AnnouncePort::Explicit(port))
}

fn decode_compact_nodes_v4(r: &BValue<'_>) -> Result<Vec<CompactNodeV4>, KrpcCodecError> {
    let Some(val) = r.dict_get(b"nodes") else {
        return Ok(Vec::new());
    };
    let bytes = val
        .as_bytes()
        .ok_or(KrpcCodecError::InvalidField("nodes"))?;
    let (chunks, rem) = bytes.as_chunks::<26>();
    if !rem.is_empty() {
        return Err(KrpcCodecError::InvalidCompactLength {
            field: "nodes",
            len: bytes.len(),
            stride: 26,
        });
    }
    let mut nodes = Vec::with_capacity(chunks.len());
    for chunk in chunks {
        let id_bytes: [u8; 20] = chunk[..20]
            .try_into()
            .map_err(|_| KrpcCodecError::InvalidField("nodes"))?;
        let node_id = NodeId::new(id_bytes);
        if let Some(addr) = parse_compact_v4(&chunk[20..26])
            && let Ok(node) = CompactNodeV4::new(node_id, addr)
        {
            nodes.push(node);
        }
    }
    Ok(nodes)
}

fn decode_compact_nodes_v6(r: &BValue<'_>) -> Result<Vec<CompactNodeV6>, KrpcCodecError> {
    let Some(val) = r.dict_get(b"nodes6") else {
        return Ok(Vec::new());
    };
    let bytes = val
        .as_bytes()
        .ok_or(KrpcCodecError::InvalidField("nodes6"))?;
    let (chunks, rem) = bytes.as_chunks::<38>();
    if !rem.is_empty() {
        return Err(KrpcCodecError::InvalidCompactLength {
            field: "nodes6",
            len: bytes.len(),
            stride: 38,
        });
    }
    let mut nodes6 = Vec::with_capacity(chunks.len());
    for chunk in chunks {
        let node_bytes: [u8; 20] = chunk[..20]
            .try_into()
            .map_err(|_| KrpcCodecError::InvalidField("nodes6"))?;
        let addr_bytes: [u8; 16] = chunk[20..36]
            .try_into()
            .map_err(|_| KrpcCodecError::InvalidField("nodes6"))?;
        let port = u16::from_be_bytes([chunk[36], chunk[37]]);
        let addr = SocketAddrV6::new(Ipv6Addr::from(addr_bytes), port, 0, 0);
        if let Ok(node) = CompactNodeV6::new(NodeId::new(node_bytes), addr) {
            nodes6.push(node);
        }
    }
    Ok(nodes6)
}

fn decode_values(r: &BValue<'_>) -> Result<Vec<SocketAddr>, KrpcCodecError> {
    let Some(val) = r.dict_get(b"values") else {
        return Ok(Vec::new());
    };
    let list = val
        .as_list()
        .ok_or(KrpcCodecError::InvalidField("values"))?;
    let mut values = Vec::with_capacity(list.len());
    for item in list {
        let entry = item
            .as_bytes()
            .ok_or(KrpcCodecError::InvalidField("values"))?;
        match entry.len() {
            6 => {
                if let Some(v4) = parse_compact_v4(entry) {
                    values.push(SocketAddr::V4(v4));
                }
            }
            18 => {
                if let Some(addr) = parse_compact_v6(entry) {
                    values.push(addr);
                }
            }
            _ => return Err(KrpcCodecError::InvalidField("values")),
        }
    }
    Ok(values)
}

fn decode_samples(r: &BValue<'_>) -> Result<Option<Vec<DhtHash>>, KrpcCodecError> {
    let Some(val) = r.dict_get(b"samples") else {
        return Ok(None);
    };
    let bytes = val
        .as_bytes()
        .ok_or(KrpcCodecError::InvalidField("samples"))?;
    let (chunks, rem) = bytes.as_chunks::<20>();
    if !rem.is_empty() {
        return Err(KrpcCodecError::InvalidCompactLength {
            field: "samples",
            len: bytes.len(),
            stride: 20,
        });
    }
    Ok(Some(chunks.iter().copied().map(DhtHash::new).collect()))
}

fn decode_response(root: &BValue<'_>) -> Result<KrpcResponse, KrpcCodecError> {
    let r = root
        .dict_get(b"r")
        .ok_or(KrpcCodecError::MissingField("r"))?;
    if r.as_dict().is_none() {
        return Err(KrpcCodecError::InvalidField("r"));
    }

    let id = require_id_20(r, "id")?;

    let token = match r.dict_get(b"token") {
        Some(val) => Some(
            val.as_bytes()
                .ok_or(KrpcCodecError::InvalidField("token"))?
                .to_vec(),
        ),
        None => None,
    };

    let nodes = decode_compact_nodes_v4(r)?;
    let nodes6 = decode_compact_nodes_v6(r)?;
    let values = decode_values(r)?;
    let samples = decode_samples(r)?;

    let interval = match r.dict_get(b"interval") {
        Some(val) => {
            let raw = val
                .as_int()
                .ok_or(KrpcCodecError::InvalidField("interval"))?;
            let secs = u32::try_from(raw).map_err(|_| KrpcCodecError::InvalidField("interval"))?;
            Some(secs)
        }
        None => None,
    };

    let num = match r.dict_get(b"num") {
        Some(val) => {
            let raw = val.as_int().ok_or(KrpcCodecError::InvalidField("num"))?;
            let count = u64::try_from(raw).map_err(|_| KrpcCodecError::InvalidField("num"))?;
            Some(count)
        }
        None => None,
    };

    Ok(KrpcResponse {
        id,
        token,
        nodes,
        nodes6,
        values,
        samples,
        interval,
        num,
    })
}

fn decode_error(root: &BValue<'_>) -> Result<KrpcError, KrpcCodecError> {
    let e = root
        .dict_get(b"e")
        .ok_or(KrpcCodecError::MissingField("e"))?;
    let list = e.as_list().ok_or(KrpcCodecError::InvalidField("e"))?;
    if list.len() != 2 {
        return Err(KrpcCodecError::InvalidField("e"));
    }
    let code_int = list[0].as_int().ok_or(KrpcCodecError::InvalidField("e"))?;
    let msg_bytes = list[1]
        .as_bytes()
        .ok_or(KrpcCodecError::InvalidField("e"))?;
    Ok(KrpcError {
        code: KrpcErrorCode::from_i64(code_int),
        message: String::from_utf8_lossy(msg_bytes).into_owned(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bencode::encode;

    fn assert_canonical_bencode(wire: &[u8]) {
        let parsed = decode_exact(wire, KRPC_BENCODE_LIMITS).expect("valid bencode");
        let mut canonical = Vec::new();
        encode(&parsed, &mut canonical).expect("no duplicate keys");
        assert_eq!(wire, canonical);
    }

    fn node_id(fill: u8) -> NodeId {
        let mut bytes = [fill; 20];
        bytes[19] = fill.wrapping_add(1);
        NodeId::new(bytes)
    }

    fn dht_hash(fill: u8) -> DhtHash {
        let mut bytes = [fill; 20];
        bytes[0] = fill.wrapping_add(3);
        DhtHash::new(bytes)
    }

    #[test]
    fn tx_id_boundaries_and_equality() {
        assert_eq!(
            TxId::new(&[]),
            Err(KrpcCodecError::InvalidTxIdLength { len: 0 })
        );
        let one = TxId::new(&[0xaa]).expect("1 byte valid");
        assert_eq!(one.as_bytes(), &[0xaa]);

        let max = [0x55u8; 64];
        let sixty_four = TxId::new(&max).expect("64 bytes valid");
        assert_eq!(sixty_four.as_bytes(), &max);

        let too_long = [0x55u8; 65];
        assert_eq!(
            TxId::new(&too_long),
            Err(KrpcCodecError::InvalidTxIdLength { len: 65 })
        );

        let a = TxId::new(b"ab").expect("valid");
        let b = TxId::new(b"ab").expect("valid");
        let c = TxId::new(b"abc").expect("valid");
        assert_eq!(a, b);
        assert_ne!(a, c);
    }

    #[test]
    fn compact_node_constructors_reject_invalid_endpoints() {
        let id = node_id(1);
        assert_eq!(
            CompactNodeV4::new(id, SocketAddrV4::new(Ipv4Addr::new(1, 2, 3, 4), 0)),
            Err(KrpcCodecError::InvalidNodeAddress)
        );
        assert_eq!(
            CompactNodeV4::new(id, SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 6881)),
            Err(KrpcCodecError::InvalidNodeAddress)
        );
        assert!(CompactNodeV4::new(id, SocketAddrV4::new(Ipv4Addr::new(1, 2, 3, 4), 6881)).is_ok());

        let v6_valid: Ipv6Addr = "2001:db8::1".parse().expect("valid");
        let v6_mapped: Ipv6Addr = "::ffff:192.0.2.1".parse().expect("valid");
        assert_eq!(
            CompactNodeV6::new(id, SocketAddrV6::new(v6_valid, 0, 0, 0)),
            Err(KrpcCodecError::InvalidNodeAddress)
        );
        assert_eq!(
            CompactNodeV6::new(id, SocketAddrV6::new(Ipv6Addr::UNSPECIFIED, 6881, 0, 0)),
            Err(KrpcCodecError::InvalidNodeAddress)
        );
        assert_eq!(
            CompactNodeV6::new(id, SocketAddrV6::new(v6_mapped, 6881, 0, 0)),
            Err(KrpcCodecError::InvalidNodeAddress)
        );
        assert!(CompactNodeV6::new(id, SocketAddrV6::new(v6_valid, 6881, 0, 0)).is_ok());
    }

    #[test]
    fn krpc_query_round_trips() {
        let tx_id = TxId::new(b"tx01").expect("valid");
        let ext_v4: SocketAddr = "198.51.100.42:51413".parse().expect("valid");
        let ext_v6: SocketAddr = "[2001:db8::99]:6881".parse().expect("valid");

        let queries = [
            KrpcQueryOut::Ping { id: node_id(1) },
            KrpcQueryOut::FindNode {
                id: node_id(2),
                target: node_id(3),
                want: None,
            },
            KrpcQueryOut::FindNode {
                id: node_id(2),
                target: node_id(3),
                want: Some(Want::N4),
            },
            KrpcQueryOut::GetPeers {
                id: node_id(4),
                info_hash: dht_hash(5),
                want: Some(Want::N6),
            },
            KrpcQueryOut::AnnouncePeer {
                id: node_id(6),
                info_hash: dht_hash(7),
                port: AnnouncePort::Explicit(NonZeroU16::new(6881).expect("non-zero")),
                token: b"tok\x00\xff".to_vec(),
            },
            KrpcQueryOut::AnnouncePeer {
                id: node_id(6),
                info_hash: dht_hash(7),
                port: AnnouncePort::Implied,
                token: vec![1, 2, 3],
            },
            KrpcQueryOut::SampleInfohashes {
                id: node_id(8),
                target: node_id(9),
                want: Some(Want::Both),
            },
        ];

        for (i, query) in queries.into_iter().enumerate() {
            let msg = KrpcMessageOut {
                tx_id,
                external_ip: if i % 2 == 0 {
                    Some(ext_v4)
                } else {
                    Some(ext_v6)
                },
                body: KrpcBodyOut::Query(query.clone()),
            };
            let encoded = encode_krpc(&msg);
            assert_canonical_bencode(&encoded);
            let decoded = decode_krpc(&encoded).expect("valid encoded query");
            assert_eq!(decoded.tx_id, msg.tx_id);
            assert_eq!(decoded.external_ip, msg.external_ip);
            assert_eq!(decoded.body, KrpcBodyIn::Query(KrpcQueryIn::Known(query)));
        }
    }

    #[test]
    fn krpc_response_and_error_round_trips() {
        let tx_id = TxId::new(b"tx02").expect("valid");
        let ext_v4: SocketAddr = "198.51.100.42:51413".parse().expect("valid");

        // Response round-trips covering samples: None vs Some([]) vs Some([..])
        let n4 = CompactNodeV4::new(
            node_id(10),
            SocketAddrV4::new(Ipv4Addr::new(203, 0, 113, 5), 6881),
        )
        .expect("valid v4");
        let n6 = CompactNodeV6::new(
            node_id(11),
            SocketAddrV6::new("2001:db8::5".parse().expect("v6"), 6882, 0, 0),
        )
        .expect("valid v6");
        let peer_v4: SocketAddr = "203.0.113.99:50000".parse().expect("v4");
        let peer_v6: SocketAddr = "[2001:db8::88]:50001".parse().expect("v6");

        for samples in [
            None,
            Some(Vec::new()),
            Some(vec![dht_hash(20), dht_hash(21)]),
        ] {
            let resp = KrpcResponse {
                id: node_id(12),
                token: Some(b"write-token".to_vec()),
                nodes: vec![n4],
                nodes6: vec![n6],
                values: vec![peer_v4, peer_v6],
                samples,
                interval: Some(300),
                num: Some(1_234_567),
            };
            let out_msg = KrpcMessageOut {
                tx_id,
                external_ip: None,
                body: KrpcBodyOut::Response(resp.clone()),
            };
            let encoded = encode_krpc(&out_msg);
            assert_canonical_bencode(&encoded);
            let decoded = decode_krpc(&encoded).expect("valid response");
            assert_eq!(decoded.body, KrpcBodyIn::Response(resp));
        }

        // Error round-trips including standard & Other codes
        for code in [
            KrpcErrorCode::Generic,
            KrpcErrorCode::Server,
            KrpcErrorCode::Protocol,
            KrpcErrorCode::MethodUnknown,
            KrpcErrorCode::Other(205),
        ] {
            let err = KrpcError {
                code,
                message: "something failed".to_owned(),
            };
            let out_msg = KrpcMessageOut {
                tx_id,
                external_ip: Some(ext_v4),
                body: KrpcBodyOut::Error(err.clone()),
            };
            let encoded = encode_krpc(&out_msg);
            assert_canonical_bencode(&encoded);
            let decoded = decode_krpc(&encoded).expect("valid error");
            assert_eq!(decoded.body, KrpcBodyIn::Error(err));
        }
    }

    #[test]
    fn encode_krpc_saturates_num_and_unmaps_ipv4_mapped_addrs() {
        let tx_id = TxId::new(b"tx03").expect("valid");
        // Outbound num > i64::MAX (u64::MAX) saturates to i64::MAX so wire bencode stays valid.
        let sat_resp = KrpcResponse {
            id: node_id(13),
            token: None,
            nodes: Vec::new(),
            nodes6: Vec::new(),
            values: Vec::new(),
            samples: None,
            interval: None,
            num: Some(u64::MAX),
        };
        let encoded_sat = encode_krpc(&KrpcMessageOut {
            tx_id,
            external_ip: None,
            body: KrpcBodyOut::Response(sat_resp),
        });
        assert_canonical_bencode(&encoded_sat);
        let decoded_sat = decode_krpc(&encoded_sat).expect("saturated num decodes");
        let KrpcBodyIn::Response(decoded_sat_resp) = decoded_sat.body else {
            panic!("expected response");
        };
        assert_eq!(decoded_sat_resp.num, Some(i64::MAX as u64));

        // encode_krpc unmaps IPv4-mapped IPv6 in external_ip and values to 6-byte compact IPv4.
        let mapped_ext: SocketAddr = "[::ffff:203.0.113.10]:51413".parse().expect("valid");
        let mapped_peer: SocketAddr = "[::ffff:198.51.100.20]:6881".parse().expect("valid");
        let mapped_wire = encode_krpc(&KrpcMessageOut {
            tx_id,
            external_ip: Some(mapped_ext),
            body: KrpcBodyOut::Response(KrpcResponse {
                id: node_id(14),
                token: None,
                nodes: Vec::new(),
                nodes6: Vec::new(),
                values: vec![mapped_peer],
                samples: None,
                interval: None,
                num: None,
            }),
        });
        let raw_bval = decode_exact(&mapped_wire, KRPC_BENCODE_LIMITS).expect("valid bencode");
        assert_eq!(
            raw_bval
                .dict_get(b"ip")
                .and_then(BValue::as_bytes)
                .map(<[u8]>::len),
            Some(6)
        );
        assert_eq!(
            raw_bval
                .dict_get(b"r")
                .and_then(|r| r.dict_get(b"values"))
                .and_then(BValue::as_list)
                .and_then(|l| l[0].as_bytes())
                .map(<[u8]>::len),
            Some(6)
        );
        let decoded_mapped = decode_krpc(&mapped_wire).expect("unmapped decodes");
        assert_eq!(
            decoded_mapped.external_ip,
            Some("203.0.113.10:51413".parse().unwrap())
        );
        let KrpcBodyIn::Response(decoded_mapped_resp) = decoded_mapped.body else {
            panic!("expected response");
        };
        assert_eq!(
            decoded_mapped_resp.values,
            vec!["198.51.100.20:6881".parse().unwrap()]
        );
    }

    #[test]
    fn forward_compatibility_and_unknown_query_handling() {
        // Unknown entries in want ("n99") ignored; unknown dict keys (v, ro) ignored.
        let pkt = b"d1:ad2:id20:012345678901234567896:target20:abcdefghij01234567894:wantl2:n63:n99ee1:q9:find_node2:roi1e1:t2:aa1:v4:LT011:y1:qe";
        let decoded = decode_krpc(pkt).expect("forward compatible query");
        assert_eq!(
            decoded.body,
            KrpcBodyIn::Query(KrpcQueryIn::Known(KrpcQueryOut::FindNode {
                id: NodeId::new(*b"01234567890123456789"),
                target: NodeId::new(*b"abcdefghij0123456789"),
                want: Some(Want::N6),
            }))
        );

        // Unknown-only want list collapses to None.
        let pkt_unknown_want = b"d1:ad2:id20:012345678901234567896:target20:abcdefghij01234567894:wantl3:n99ee1:q9:find_node1:t2:aa1:y1:qe";
        let decoded = decode_krpc(pkt_unknown_want).expect("unknown want collapsed to None");
        assert_eq!(
            decoded.body,
            KrpcBodyIn::Query(KrpcQueryIn::Known(KrpcQueryOut::FindNode {
                id: NodeId::new(*b"01234567890123456789"),
                target: NodeId::new(*b"abcdefghij0123456789"),
                want: None,
            }))
        );

        // Unknown query method preserved with optional id (present, missing, or wrong length).
        let pkt_unknown_method =
            b"d1:ad2:id20:01234567890123456789e1:q11:vote_custom1:t2:bb1:y1:qe";
        let decoded = decode_krpc(pkt_unknown_method).expect("unknown method ok");
        assert_eq!(
            decoded.body,
            KrpcBodyIn::Query(KrpcQueryIn::Unknown {
                method: b"vote_custom".to_vec(),
                id: Some(NodeId::new(*b"01234567890123456789")),
            })
        );

        let pkt_unknown_missing_id = b"d1:ade1:q11:vote_custom1:t2:bb1:y1:qe";
        let decoded_missing = decode_krpc(pkt_unknown_missing_id).expect("unknown missing id ok");
        assert_eq!(
            decoded_missing.body,
            KrpcBodyIn::Query(KrpcQueryIn::Unknown {
                method: b"vote_custom".to_vec(),
                id: None,
            })
        );

        let pkt_unknown_short_id = b"d1:ad2:id3:abce1:q11:vote_custom1:t2:bb1:y1:qe";
        let decoded_short = decode_krpc(pkt_unknown_short_id).expect("unknown short id -> None");
        assert_eq!(
            decoded_short.body,
            KrpcBodyIn::Query(KrpcQueryIn::Unknown {
                method: b"vote_custom".to_vec(),
                id: None,
            })
        );

        // Non-list want and non-Bytes want element fail closed.
        let non_list_want =
            b"d1:ad2:id20:012345678901234567896:target20:abcdefghij01234567894:wanti1ee1:q9:find_node1:t2:aa1:y1:qe";
        assert_eq!(
            decode_krpc(non_list_want),
            Err(KrpcCodecError::InvalidField("want"))
        );
        let non_bytes_want_elem =
            b"d1:ad2:id20:012345678901234567896:target20:abcdefghij01234567894:wantli1eee1:q9:find_node1:t2:aa1:y1:qe";
        assert_eq!(
            decode_krpc(non_bytes_want_elem),
            Err(KrpcCodecError::InvalidField("want"))
        );
    }

    #[test]
    fn announce_peer_implied_and_explicit_port_rules() {
        // implied_port=1 with omitted port -> Implied
        let implied_omitted =
            b"d1:ad2:id20:0123456789012345678912:implied_porti1e9:info_hash20:abcdefghij01234567895:token3:toke1:q13:announce_peer1:t2:aa1:y1:qe";
        assert!(matches!(
            decode_krpc(implied_omitted)
                .expect("implied omitted port")
                .body,
            KrpcBodyIn::Query(KrpcQueryIn::Known(KrpcQueryOut::AnnouncePeer {
                port: AnnouncePort::Implied,
                ..
            }))
        ));

        // implied_port=1 with port=0 -> Implied
        let implied_zero =
            b"d1:ad2:id20:0123456789012345678912:implied_porti1e9:info_hash20:abcdefghij01234567894:porti0e5:token3:toke1:q13:announce_peer1:t2:aa1:y1:qe";
        assert!(matches!(
            decode_krpc(implied_zero).expect("implied zero port").body,
            KrpcBodyIn::Query(KrpcQueryIn::Known(KrpcQueryOut::AnnouncePeer {
                port: AnnouncePort::Implied,
                ..
            }))
        ));

        // implied_port=0 with port=0 -> fail closed
        let explicit_zero =
            b"d1:ad2:id20:0123456789012345678912:implied_porti0e9:info_hash20:abcdefghij01234567894:porti0e5:token3:toke1:q13:announce_peer1:t2:aa1:y1:qe";
        assert_eq!(
            decode_krpc(explicit_zero),
            Err(KrpcCodecError::InvalidField("port"))
        );

        // implied_port=-1 -> fail closed
        let implied_neg =
            b"d1:ad2:id20:0123456789012345678912:implied_porti-1e9:info_hash20:abcdefghij01234567894:porti6881e5:token3:toke1:q13:announce_peer1:t2:aa1:y1:qe";
        assert_eq!(
            decode_krpc(implied_neg),
            Err(KrpcCodecError::InvalidField("implied_port"))
        );

        // port > 65535 -> fail closed
        let port_overflow =
            b"d1:ad2:id20:012345678901234567899:info_hash20:abcdefghij01234567894:porti65536e5:token3:toke1:q13:announce_peer1:t2:aa1:y1:qe";
        assert_eq!(
            decode_krpc(port_overflow),
            Err(KrpcCodecError::InvalidField("port"))
        );
    }

    #[test]
    fn compact_slice_strides_and_fail_open_sibling_filtering() {
        // Non-multiple lengths fail closed for nodes (25, 27), nodes6 (37, 39), samples (19, 21).
        for (field, stride, bad_lens) in [
            ("nodes", 26usize, [25usize, 27]),
            ("nodes6", 38usize, [37usize, 39]),
            ("samples", 20usize, [19usize, 21]),
        ] {
            for len in bad_lens {
                let mut pkt = b"d1:rd2:id20:01234567890123456789".to_vec();
                let _ = write!(pkt, "{}:{field}{len}:", field.len());
                pkt.extend(std::iter::repeat_n(b'x', len));
                pkt.extend_from_slice(b"e1:t2:aa1:y1:re");
                assert_eq!(
                    decode_krpc(&pkt),
                    Err(KrpcCodecError::InvalidCompactLength { field, len, stride })
                );
            }
        }

        // Bad lengths inside values list (0, 1, 5, 7, 17, 19) or non-Bytes fail closed.
        for bad_len in [0usize, 1, 5, 7, 17, 19] {
            let mut pkt = b"d1:rd2:id20:012345678901234567896:valuesl".to_vec();
            let _ = write!(pkt, "{bad_len}:");
            pkt.extend(std::iter::repeat_n(b'a', bad_len));
            pkt.extend_from_slice(b"ee1:t2:aa1:y1:re");
            assert_eq!(
                decode_krpc(&pkt),
                Err(KrpcCodecError::InvalidField("values"))
            );
        }
        let non_bytes_values = b"d1:rd2:id20:012345678901234567896:valuesli1eee1:t2:aa1:y1:re";
        assert_eq!(
            decode_krpc(non_bytes_values),
            Err(KrpcCodecError::InvalidField("values"))
        );

        // nodes6 mixing an IPv4-mapped IPv6 entry with a valid IPv6 sibling drops only the mapped one.
        let mut nodes6_bytes = Vec::with_capacity(76);
        let mapped_ip: Ipv6Addr = "::ffff:192.0.2.10".parse().expect("v6");
        nodes6_bytes.extend_from_slice(node_id(1).as_bytes());
        nodes6_bytes.extend_from_slice(&mapped_ip.octets());
        nodes6_bytes.extend_from_slice(&6881u16.to_be_bytes());

        let good_ip: Ipv6Addr = "2001:db8::42".parse().expect("v6");
        let sibling_id = node_id(2);
        nodes6_bytes.extend_from_slice(sibling_id.as_bytes());
        nodes6_bytes.extend_from_slice(&good_ip.octets());
        nodes6_bytes.extend_from_slice(&6882u16.to_be_bytes());

        let mut pkt = b"d1:rd2:id20:012345678901234567896:nodes676:".to_vec();
        pkt.extend_from_slice(&nodes6_bytes);
        pkt.extend_from_slice(b"e1:t2:aa1:y1:re");

        let decoded = decode_krpc(&pkt).expect("healthy sibling survives");
        let KrpcBodyIn::Response(resp) = decoded.body else {
            panic!("expected response");
        };
        assert_eq!(
            resp.nodes6,
            vec![CompactNodeV6::new(sibling_id, SocketAddrV6::new(good_ip, 6882, 0, 0)).unwrap()]
        );

        // values with 18-byte IPv4-mapped IPv6 unmaps to SocketAddr::V4; port-0 sibling dropped.
        let mut values_pkt = b"d1:rd2:id20:012345678901234567896:valuesl".to_vec();
        // Entry 1: port 0 IPv4 -> dropped
        values_pkt.extend_from_slice(b"6:\xc6\x33\x64\x01\x00\x00");
        // Entry 2: ::ffff:198.51.100.2:6881 -> unmapped to V4
        values_pkt.extend_from_slice(b"18:");
        values_pkt.extend_from_slice(&"2001:db8::1".parse::<Ipv6Addr>().unwrap().octets());
        values_pkt.extend_from_slice(&6883u16.to_be_bytes());
        values_pkt.extend_from_slice(b"18:");
        values_pkt.extend_from_slice(&"::ffff:198.51.100.2".parse::<Ipv6Addr>().unwrap().octets());
        values_pkt.extend_from_slice(&6881u16.to_be_bytes());
        values_pkt.extend_from_slice(b"ee1:t2:aa1:y1:re");

        let decoded = decode_krpc(&values_pkt).expect("values ok");
        let KrpcBodyIn::Response(resp) = decoded.body else {
            panic!("expected response");
        };
        assert_eq!(
            resp.values,
            vec![
                "[2001:db8::1]:6883".parse().unwrap(),
                "198.51.100.2:6881".parse().unwrap(),
            ]
        );
    }

    #[test]
    fn advisory_ip_strict_y_dispatch_and_error_decoding() {
        // Malformed ip (3 bytes) fails open to external_ip: None while response still succeeds.
        let bad_ip_pkt = b"d2:ip3:bad1:rd2:id20:01234567890123456789e1:t2:aa1:y1:re";
        let decoded = decode_krpc(bad_ip_pkt).expect("bad advisory ip fails open");
        assert_eq!(decoded.external_ip, None);

        // 18-byte IPv4-mapped external_ip unmaps to V4.
        let mut mapped_ip_pkt = b"d2:ip18:".to_vec();
        mapped_ip_pkt
            .extend_from_slice(&"::ffff:203.0.113.7".parse::<Ipv6Addr>().unwrap().octets());
        mapped_ip_pkt.extend_from_slice(&51413u16.to_be_bytes());
        mapped_ip_pkt.extend_from_slice(b"1:rd2:id20:01234567890123456789e1:t2:aa1:y1:re");
        let decoded = decode_krpc(&mapped_ip_pkt).expect("mapped external ip unmaps");
        assert_eq!(
            decoded.external_ip,
            Some("203.0.113.7:51413".parse().unwrap())
        );

        // Buggy y="r" with stray "e" field dispatches strictly by y="r".
        let stray_e_pkt = b"d1:eli201e3:fooe1:rd2:id20:01234567890123456789e1:t2:aa1:y1:re";
        let decoded = decode_krpc(stray_e_pkt).expect("stray e ignored when y=r");
        assert!(matches!(decoded.body, KrpcBodyIn::Response(_)));

        // Unknown error code 205 + invalid UTF-8 message uses lossy UTF-8.
        let err_pkt = b"d1:eli205e5:bad\xff!e1:t2:aa1:y1:ee";
        let decoded = decode_krpc(err_pkt).expect("lossy error message ok");
        assert_eq!(
            decoded.body,
            KrpcBodyIn::Error(KrpcError {
                code: KrpcErrorCode::Other(205),
                message: "bad\u{FFFD}!".to_owned(),
            })
        );

        // Advisory ip with port 0 or ::ffff:0.0.0.0:6881 fails open to None.
        let zero_port_ip =
            b"d2:ip6:\xc6\x33\x64\x01\x00\x001:rd2:id20:01234567890123456789e1:t2:aa1:y1:re";
        assert_eq!(
            decode_krpc(zero_port_ip)
                .expect("port 0 advisory ip")
                .external_ip,
            None
        );

        let mut mapped_unspec_ip = b"d2:ip18:".to_vec();
        mapped_unspec_ip.extend_from_slice(&"::ffff:0.0.0.0".parse::<Ipv6Addr>().unwrap().octets());
        mapped_unspec_ip.extend_from_slice(&6881u16.to_be_bytes());
        mapped_unspec_ip.extend_from_slice(b"1:rd2:id20:01234567890123456789e1:t2:aa1:y1:re");
        assert_eq!(
            decode_krpc(&mapped_unspec_ip)
                .expect("mapped unspec advisory ip")
                .external_ip,
            None
        );

        // Negative or > u32::MAX BEP 51 interval / negative num fail closed.
        let neg_interval = b"d1:rd2:id20:012345678901234567898:intervali-1ee1:t2:aa1:y1:re";
        assert_eq!(
            decode_krpc(neg_interval),
            Err(KrpcCodecError::InvalidField("interval"))
        );
        let overflow_interval =
            b"d1:rd2:id20:012345678901234567898:intervali4294967296ee1:t2:aa1:y1:re";
        assert_eq!(
            decode_krpc(overflow_interval),
            Err(KrpcCodecError::InvalidField("interval"))
        );
        let neg_num = b"d1:rd2:id20:012345678901234567893:numi-5ee1:t2:aa1:y1:re";
        assert_eq!(
            decode_krpc(neg_num),
            Err(KrpcCodecError::InvalidField("num"))
        );
    }

    #[test]
    fn missing_required_fields_unknown_y_and_malformed_e_fail_closed() {
        assert_eq!(
            decode_krpc(b"d1:y1:qe"),
            Err(KrpcCodecError::MissingField("t"))
        );
        assert_eq!(
            decode_krpc(b"d1:t2:aae"),
            Err(KrpcCodecError::MissingField("y"))
        );
        assert_eq!(
            decode_krpc(b"d1:t2:aa1:y1:xe"),
            Err(KrpcCodecError::UnknownMessageType)
        );
        assert_eq!(
            decode_krpc(b"d1:ad2:id20:01234567890123456789e1:t2:aa1:y1:qe"),
            Err(KrpcCodecError::MissingField("q"))
        );
        assert_eq!(
            decode_krpc(b"d1:q4:ping1:t2:aa1:y1:qe"),
            Err(KrpcCodecError::MissingField("a"))
        );
        assert_eq!(
            decode_krpc(b"d1:t2:aa1:y1:re"),
            Err(KrpcCodecError::MissingField("r"))
        );
        assert_eq!(
            decode_krpc(b"d1:t2:aa1:y1:ee"),
            Err(KrpcCodecError::MissingField("e"))
        );
        assert_eq!(
            decode_krpc(b"d1:eli201ee1:t2:aa1:y1:ee"),
            Err(KrpcCodecError::InvalidField("e"))
        );
        assert_eq!(
            decode_krpc(b"d1:eli201e3:foo3:bare1:t2:aa1:y1:ee"),
            Err(KrpcCodecError::InvalidField("e"))
        );
    }

    #[test]
    fn byte_by_byte_truncation_fails_cleanly() {
        let msg = KrpcMessageOut {
            tx_id: TxId::new(b"tx").expect("valid"),
            external_ip: Some("198.51.100.1:6881".parse().unwrap()),
            body: KrpcBodyOut::Response(KrpcResponse {
                id: node_id(5),
                token: Some(b"tok".to_vec()),
                nodes: vec![
                    CompactNodeV4::new(node_id(6), "198.51.100.2:6882".parse().unwrap()).unwrap(),
                ],
                nodes6: vec![
                    CompactNodeV6::new(node_id(7), "[2001:db8::2]:6883".parse().unwrap()).unwrap(),
                ],
                values: vec!["198.51.100.3:6884".parse().unwrap()],
                samples: Some(vec![dht_hash(9)]),
                interval: Some(60),
                num: Some(42),
            }),
        };
        let wire = encode_krpc(&msg);
        assert!(decode_krpc(&wire).is_ok());
        for cut in 0..wire.len() {
            assert!(decode_krpc(&wire[..cut]).is_err());
        }
    }
}
