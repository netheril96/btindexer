//! Transport-agnostic BEP 10 / BEP 9 peer metadata exchange over an async byte stream.

use std::num::{NonZeroU8, NonZeroUsize};
use std::time::Duration;

use bt_protocol::id::{DhtHash, NodeId};
use bt_protocol::metainfo::{MetainfoError, ParseOptions, ParsedTorrent, parse_and_verify_info};
use bt_protocol::wire::{
    BT_EXTENDED_MSG_ID, HANDSHAKE_LEN, ReservedBits, UtMetadataMessage, WireError,
    decode_ext_handshake_payload, decode_handshake, decode_ut_metadata_payload, encode_bep10_frame,
    encode_ext_handshake_payload, encode_handshake, encode_ut_metadata_request_payload,
};
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _, BufReader};

use crate::assembler::{AssembleOutcome, MetadataAssembler};
use crate::error::{AssemblerError, FetchError};

/// Local BEP 10 extended message ID advertised for `ut_metadata`.
pub const LOCAL_UT_METADATA_ID: NonZeroU8 = NonZeroU8::new(1).expect("1 is non-zero");

/// Maximum permitted inner payload size (bytes) for BEP 10 extension messages (`id == 20`).
pub const MAX_EXT_MESSAGE_BYTES: usize = 32_768;

/// Maximum permitted payload size (bytes) for non-extension frames drained and ignored.
pub const MAX_IGNORED_FRAME_BYTES: usize = 524_288;

/// Maximum number of non-progress frames tolerated before failing closed.
pub const MAX_NON_METADATA_MESSAGES: usize = 128;

/// Maximum number of `ut_metadata` piece requests pipelined concurrently.
pub const MAX_PIPELINED_REQUESTS: usize = 256;

/// Maximum pre-handshake exchange timeout (`1.5s`) before failing fast on stalled peers.
pub const DEFAULT_HANDSHAKE_TIMEOUT: Duration = Duration::from_millis(1_500);

const STREAM_READ_BUF_BYTES: usize = 8 * 1024;
const IGNORED_SCRATCH_BYTES: usize = 1024;

struct MetadataSessionState {
    remote_ut_metadata_id: NonZeroU8,
    assembler: MetadataAssembler,
    next_piece_to_request: usize,
}

/// Fetches, assembles, cryptographically verifies, and parses `BitTorrent` `info` metadata
/// over an arbitrary connected `AsyncRead + AsyncWrite + Unpin` stream.
///
/// # Errors
///
/// Returns [`FetchError`] on timeout, handshake/extension mismatch, protocol framing or bounds
/// violations, peer rejection, excessive non-progress frames, cryptographic hash mismatch, or
/// hash-verified structurally invalid metainfo.
pub async fn fetch_metadata_over_stream<S>(
    stream: S,
    expected_dht_hash: DhtHash,
    peer_id: NodeId,
    max_metadata_size: NonZeroUsize,
    parse_opts: &ParseOptions,
    fetch_timeout: Duration,
) -> Result<ParsedTorrent, FetchError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let handshake_timeout = fetch_timeout.min(DEFAULT_HANDSHAKE_TIMEOUT);
    tokio::time::timeout(
        fetch_timeout,
        fetch_metadata_inner(
            stream,
            expected_dht_hash,
            peer_id,
            max_metadata_size,
            parse_opts,
            handshake_timeout,
        ),
    )
    .await
    .map_err(|_| FetchError::Timeout)?
}

async fn fetch_metadata_inner<S>(
    stream: S,
    expected_dht_hash: DhtHash,
    peer_id: NodeId,
    max_metadata_size: NonZeroUsize,
    parse_opts: &ParseOptions,
    handshake_timeout: Duration,
) -> Result<ParsedTorrent, FetchError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut io = BufReader::with_capacity(STREAM_READ_BUF_BYTES, stream);
    tokio::time::timeout(
        handshake_timeout,
        exchange_handshakes(&mut io, expected_dht_hash, peer_id),
    )
    .await
    .map_err(|_| FetchError::Timeout)??;

    let mut ext_buf = Vec::new();
    let mut state: Option<MetadataSessionState> = None;
    let mut non_progress_frames: usize = 0;

    loop {
        let mut len_buf = [0u8; 4];
        io.read_exact(&mut len_buf)
            .await
            .map_err(FetchError::PostHandshakeIo)?;
        let frame_len =
            usize::try_from(u32::from_be_bytes(len_buf)).map_err(|_| FetchError::FrameTooLarge)?;

        if frame_len == 0 {
            record_non_progress(&mut non_progress_frames)?;
            continue;
        }

        let mut msg_id_buf = [0u8; 1];
        io.read_exact(&mut msg_id_buf)
            .await
            .map_err(FetchError::PostHandshakeIo)?;
        let msg_id = msg_id_buf[0];

        if msg_id != BT_EXTENDED_MSG_ID {
            let payload_len = frame_len - 1;
            if payload_len > MAX_IGNORED_FRAME_BYTES {
                return Err(FetchError::FrameTooLarge);
            }
            drain_ignored_frame(&mut io, payload_len).await?;
            record_non_progress(&mut non_progress_frames)?;
            continue;
        }

        let inner_len = frame_len.checked_sub(2).ok_or(FetchError::MalformedFrame)?;
        if inner_len > MAX_EXT_MESSAGE_BYTES {
            return Err(FetchError::FrameTooLarge);
        }

        let mut ext_id_buf = [0u8; 1];
        io.read_exact(&mut ext_id_buf)
            .await
            .map_err(FetchError::PostHandshakeIo)?;
        let ext_id = ext_id_buf[0];

        ext_buf.resize(inner_len, 0);
        if inner_len > 0 {
            io.read_exact(&mut ext_buf)
                .await
                .map_err(FetchError::PostHandshakeIo)?;
        }

        if let Some(torrent) = handle_ext_frame(
            &mut io,
            ext_id,
            &ext_buf,
            expected_dht_hash,
            max_metadata_size,
            parse_opts,
            &mut state,
            &mut non_progress_frames,
        )
        .await?
        {
            return Ok(torrent);
        }
    }
}

async fn exchange_handshakes<S>(
    io: &mut BufReader<S>,
    expected_dht_hash: DhtHash,
    peer_id: NodeId,
) -> Result<(), FetchError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let reserved = ReservedBits::DHT | ReservedBits::LTEP | ReservedBits::V2;
    let our_hs = encode_handshake(reserved, expected_dht_hash, peer_id);
    io.write_all(&our_hs)
        .await
        .map_err(FetchError::PreHandshakeIo)?;
    io.flush().await.map_err(FetchError::PreHandshakeIo)?;

    let mut remote_hs_buf = [0u8; HANDSHAKE_LEN];
    io.read_exact(&mut remote_hs_buf)
        .await
        .map_err(FetchError::PreHandshakeIo)?;
    let remote_hs = decode_handshake(&remote_hs_buf)?;

    if remote_hs.info_hash != expected_dht_hash {
        return Err(FetchError::HandshakeMismatch);
    }
    if !remote_hs.reserved.supports_ltep() {
        return Err(FetchError::UnsupportedExtension);
    }

    let ext_hs_payload = encode_ext_handshake_payload(LOCAL_UT_METADATA_ID);
    let ext_hs_frame = encode_bep10_frame(0, &ext_hs_payload)?;
    io.write_all(&ext_hs_frame)
        .await
        .map_err(FetchError::PostHandshakeIo)?;
    io.flush().await.map_err(FetchError::PostHandshakeIo)?;
    Ok(())
}

async fn drain_ignored_frame<S>(
    io: &mut BufReader<S>,
    mut remaining: usize,
) -> Result<(), FetchError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut scratch = [0u8; IGNORED_SCRATCH_BYTES];
    while remaining > 0 {
        let chunk = remaining.min(scratch.len());
        io.read_exact(&mut scratch[..chunk])
            .await
            .map_err(FetchError::PostHandshakeIo)?;
        remaining -= chunk;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn handle_ext_frame<S>(
    io: &mut BufReader<S>,
    ext_id: u8,
    ext_buf: &[u8],
    expected_dht_hash: DhtHash,
    max_metadata_size: NonZeroUsize,
    parse_opts: &ParseOptions,
    state: &mut Option<MetadataSessionState>,
    non_progress_frames: &mut usize,
) -> Result<Option<ParsedTorrent>, FetchError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    if ext_id == 0 {
        if state.is_some() {
            return Err(FetchError::DuplicateExtHandshake);
        }
        let hs = decode_ext_handshake_payload(ext_buf, max_metadata_size)?;
        let assembler = MetadataAssembler::new(hs.metadata_size, max_metadata_size)?;
        let initial_window = assembler.num_pieces().min(MAX_PIPELINED_REQUESTS);
        send_initial_requests(io, hs.ut_metadata_id, initial_window).await?;
        *state = Some(MetadataSessionState {
            remote_ut_metadata_id: hs.ut_metadata_id,
            assembler,
            next_piece_to_request: initial_window,
        });
        return Ok(None);
    }

    if ext_id == LOCAL_UT_METADATA_ID.get() {
        let Some(st) = state.as_mut() else {
            return Err(FetchError::UnexpectedMetadataBeforeHandshake);
        };
        let msg = decode_ut_metadata_payload(ext_buf, st.assembler.metadata_size())?;
        match msg {
            UtMetadataMessage::Reject { .. } => return Err(FetchError::PeerRejected),
            UtMetadataMessage::Request { .. } => {
                record_non_progress(non_progress_frames)?;
            }
            UtMetadataMessage::Data { piece, data, .. } => {
                match st.assembler.insert_piece(piece, data) {
                    Ok(AssembleOutcome::DuplicateIgnored) => {
                        record_non_progress(non_progress_frames)?;
                    }
                    Ok(AssembleOutcome::InProgress { .. }) => {
                        if st.next_piece_to_request < st.assembler.num_pieces() {
                            let next_piece = u32::try_from(st.next_piece_to_request)
                                .map_err(|_| WireError::PieceOutOfRange { piece: u32::MAX })?;
                            let req_payload = encode_ut_metadata_request_payload(next_piece);
                            let frame =
                                encode_bep10_frame(st.remote_ut_metadata_id.get(), &req_payload)?;
                            io.write_all(&frame)
                                .await
                                .map_err(FetchError::PostHandshakeIo)?;
                            io.flush().await.map_err(FetchError::PostHandshakeIo)?;
                            st.next_piece_to_request += 1;
                        }
                    }
                    Ok(AssembleOutcome::Complete(raw_bytes)) => {
                        let torrent =
                            parse_and_verify_info(expected_dht_hash, &raw_bytes, parse_opts)
                                .map_err(|err| match err {
                                    MetainfoError::HashMismatch => FetchError::HashMismatch,
                                    other => FetchError::InvalidMetainfo(other),
                                })?;
                        return Ok(Some(torrent));
                    }
                    Err(AssemblerError::InvalidPiece(wire_err)) => {
                        return Err(FetchError::Wire(wire_err));
                    }
                    Err(other) => return Err(FetchError::Assembler(other)),
                }
            }
        }
        return Ok(None);
    }

    record_non_progress(non_progress_frames)?;
    Ok(None)
}

async fn send_initial_requests<S>(
    io: &mut BufReader<S>,
    remote_ut_metadata_id: NonZeroU8,
    count: usize,
) -> Result<(), FetchError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut batch = Vec::with_capacity(count * 40);
    for idx in 0..count {
        let piece =
            u32::try_from(idx).map_err(|_| WireError::PieceOutOfRange { piece: u32::MAX })?;
        let payload = encode_ut_metadata_request_payload(piece);
        let frame = encode_bep10_frame(remote_ut_metadata_id.get(), &payload)?;
        batch.extend_from_slice(&frame);
    }
    io.write_all(&batch)
        .await
        .map_err(FetchError::PostHandshakeIo)?;
    io.flush().await.map_err(FetchError::PostHandshakeIo)?;
    Ok(())
}

fn record_non_progress(count: &mut usize) -> Result<(), FetchError> {
    *count += 1;
    if *count > MAX_NON_METADATA_MESSAGES {
        return Err(FetchError::TooManyIgnoredFrames);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::io::Write as _;

    use bt_protocol::infohash::{InfoHash, InfoHashV2};
    use bt_protocol::metainfo::TorrentFilesLayout;
    use bt_protocol::wire::{
        METADATA_PIECE_SIZE, encode_ut_metadata_data_payload, encode_ut_metadata_reject_payload,
    };
    use sha1::{Digest as _, Sha1};
    use sha2::Sha256;
    use tokio::io::DuplexStream;

    use super::*;

    fn nz(n: usize) -> NonZeroUsize {
        NonZeroUsize::new(n).expect("non-zero")
    }

    fn sha1_dht(raw: &[u8]) -> DhtHash {
        let digest: [u8; 20] = Sha1::digest(raw).into();
        DhtHash::new(digest)
    }

    fn sha256_dht(raw: &[u8]) -> DhtHash {
        let digest: [u8; 32] = Sha256::digest(raw).into();
        InfoHashV2::new(digest).truncated_dht_hash()
    }

    fn v1_single_info(name: &[u8], len: u64, pieces_len: usize) -> Vec<u8> {
        let mut out = Vec::new();
        let _ = write!(out, "d6:lengthi{len}e4:name{}:", name.len());
        out.extend_from_slice(name);
        let _ = write!(out, "12:piece lengthi16384e6:pieces{pieces_len}:");
        out.resize(out.len() + pieces_len, 0xab);
        out.push(b'e');
        out
    }

    fn v1_multi_info() -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(b"d5:filesl");
        out.extend_from_slice(b"d6:lengthi1024e4:pathl3:dir5:a.binee");
        out.extend_from_slice(b"d6:lengthi2048e4:pathl5:b.binee");
        out.extend_from_slice(b"e4:name10:multi-test12:piece lengthi16384e6:pieces20:");
        out.resize(out.len() + 20, 0xcd);
        out.push(b'e');
        out
    }

    fn v2_only_info() -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(b"d9:file treed6:v2.bind0:d6:lengthi4096e11:pieces root32:");
        out.resize(out.len() + 32, 0x55);
        out.extend_from_slice(b"eee12:meta versioni2e4:name6:v2.bin12:piece lengthi16384ee");
        out
    }

    fn hybrid_info() -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(b"d9:file treed10:hybrid.bind0:d6:lengthi8192e11:pieces root32:");
        out.resize(out.len() + 32, 0x77);
        out.extend_from_slice(
            b"eee6:lengthi8192e12:meta versioni2e4:name10:hybrid.bin12:piece lengthi16384e6:pieces20:",
        );
        out.resize(out.len() + 20, 0x88);
        out.push(b'e');
        out
    }

    fn encode_bt_frame(msg_id: u8, payload: &[u8]) -> Vec<u8> {
        let frame_len = u32::try_from(1 + payload.len()).expect("fits u32");
        let mut out = Vec::with_capacity(4 + 1 + payload.len());
        out.extend_from_slice(&frame_len.to_be_bytes());
        out.push(msg_id);
        out.extend_from_slice(payload);
        out
    }

    async fn read_peer_handshake(
        peer: &mut DuplexStream,
        expected_hash: DhtHash,
    ) -> bt_protocol::wire::Handshake {
        let mut buf = [0u8; HANDSHAKE_LEN];
        peer.read_exact(&mut buf).await.expect("client handshake");
        let hs = decode_handshake(&buf).expect("valid handshake");
        assert_eq!(hs.info_hash, expected_hash);
        assert!(hs.reserved.supports_dht(), "client must advertise DHT bit");
        assert!(
            hs.reserved.supports_ltep(),
            "client must advertise LTEP bit"
        );
        assert!(
            hs.reserved.supports_v2(),
            "client must advertise BEP 52 v2 bit (0x10)"
        );
        hs
    }

    async fn read_one_frame(peer: &mut DuplexStream) -> (u8, u8, Vec<u8>) {
        let mut len_buf = [0u8; 4];
        peer.read_exact(&mut len_buf).await.expect("frame len");
        let len = usize::try_from(u32::from_be_bytes(len_buf)).expect("fits");
        assert!(len >= 2);
        let mut hdr = [0u8; 2];
        peer.read_exact(&mut hdr).await.expect("msg_id + ext_id");
        let mut payload = vec![0u8; len - 2];
        peer.read_exact(&mut payload).await.expect("payload");
        (hdr[0], hdr[1], payload)
    }

    async fn write_ext_handshake(peer: &mut DuplexStream, remote_ut_id: u8, metadata_size: usize) {
        let payload =
            format!("d1:md11:ut_metadatai{remote_ut_id}ee13:metadata_sizei{metadata_size}ee");
        let frame = encode_bep10_frame(0, payload.as_bytes()).expect("frame");
        peer.write_all(&frame).await.expect("write ext hs");
    }

    async fn send_piece(peer: &mut DuplexStream, piece: u32, total_size: usize, raw_info: &[u8]) {
        let start = usize::try_from(piece).expect("fits") * METADATA_PIECE_SIZE;
        let end = (start + METADATA_PIECE_SIZE).min(raw_info.len());
        let payload = encode_ut_metadata_data_payload(piece, nz(total_size), &raw_info[start..end]);
        let frame = encode_bep10_frame(LOCAL_UT_METADATA_ID.get(), &payload).expect("frame");
        peer.write_all(&frame).await.expect("write piece");
    }

    #[tokio::test(start_paused = true)]
    async fn fetches_v1_single_multi_v2_and_hybrid_torrents_and_verifies_bep52_bit() {
        let v1_single = v1_single_info(b"single.bin", 1234, 20);
        let v1_multi = v1_multi_info();
        let v2_only = v2_only_info();
        let hybrid = hybrid_info();

        let cases = [
            (sha1_dht(&v1_single), v1_single, "single.bin", true),
            (sha1_dht(&v1_multi), v1_multi, "multi-test", false),
            (sha256_dht(&v2_only), v2_only, "v2.bin", true),
            (sha1_dht(&hybrid), hybrid.clone(), "hybrid.bin", true),
            (sha256_dht(&hybrid), hybrid, "hybrid.bin", true),
        ];

        for (expected_hash, raw_info, expected_name, is_single) in cases {
            let (client, mut peer) = tokio::io::duplex(64 * 1024);
            let info_clone = raw_info.clone();
            let peer_task = tokio::spawn(async move {
                let _ = read_peer_handshake(&mut peer, expected_hash).await;
                let peer_hs = encode_handshake(
                    ReservedBits::LTEP | ReservedBits::V2,
                    expected_hash,
                    NodeId::new([0x33; 20]),
                );
                peer.write_all(&peer_hs).await.expect("write hs");

                let (msg_id, ext_id, _) = read_one_frame(&mut peer).await;
                assert_eq!(msg_id, BT_EXTENDED_MSG_ID);
                assert_eq!(ext_id, 0);

                write_ext_handshake(&mut peer, 2, info_clone.len()).await;

                let (req_msg_id, req_ext_id, req_payload) = read_one_frame(&mut peer).await;
                assert_eq!(req_msg_id, BT_EXTENDED_MSG_ID);
                assert_eq!(req_ext_id, 2);
                assert_eq!(
                    decode_ut_metadata_payload(&req_payload, nz(info_clone.len())),
                    Ok(UtMetadataMessage::Request { piece: 0 })
                );

                send_piece(&mut peer, 0, info_clone.len(), &info_clone).await;
            });

            let torrent = fetch_metadata_over_stream(
                client,
                expected_hash,
                NodeId::new([0x11; 20]),
                nz(1024 * 1024),
                &ParseOptions::default(),
                Duration::from_secs(6),
            )
            .await
            .expect("fetch succeeds");
            peer_task.await.expect("peer task");

            assert_eq!(torrent.name, expected_name);
            if is_single {
                assert_eq!(torrent.layout, TorrentFilesLayout::SingleFile);
            } else {
                assert!(matches!(
                    torrent.layout,
                    TorrentFilesLayout::MultiFile { .. }
                ));
            }
            if expected_name == "hybrid.bin" {
                assert!(matches!(torrent.info_hash, InfoHash::Hybrid { .. }));
            } else if expected_name == "v2.bin" {
                assert!(matches!(torrent.info_hash, InfoHash::V2(_)));
            } else {
                assert!(matches!(torrent.info_hash, InfoHash::V1(_)));
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn out_of_order_multi_piece_and_ut_metadata_id_255_accepted() {
        // 3 pieces: > 32 KiB (pieces_len must be a multiple of 20 bytes)
        let raw_info = v1_single_info(b"ooo.bin", 99_999, 33_000);
        let expected_hash = sha1_dht(&raw_info);
        let total = raw_info.len();
        assert_eq!(total.div_ceil(METADATA_PIECE_SIZE), 3);

        let (client, mut peer) = tokio::io::duplex(64 * 1024);
        let info_clone = raw_info.clone();
        let peer_task = tokio::spawn(async move {
            let _ = read_peer_handshake(&mut peer, expected_hash).await;
            let peer_hs =
                encode_handshake(ReservedBits::LTEP, expected_hash, NodeId::new([0x44; 20]));
            peer.write_all(&peer_hs).await.expect("write hs");
            let _ = read_one_frame(&mut peer).await;

            // Advertise ut_metadata == 255 (max valid u8 ID).
            write_ext_handshake(&mut peer, 255, info_clone.len()).await;

            for expected_piece in 0..3u32 {
                let (_, ext_id, payload) = read_one_frame(&mut peer).await;
                assert_eq!(ext_id, 255);
                assert_eq!(
                    decode_ut_metadata_payload(&payload, nz(info_clone.len())),
                    Ok(UtMetadataMessage::Request {
                        piece: expected_piece,
                    })
                );
            }

            // Deliver pieces completely out of order: 2 (short final), 0, 1.
            send_piece(&mut peer, 2, info_clone.len(), &info_clone).await;
            send_piece(&mut peer, 0, info_clone.len(), &info_clone).await;
            send_piece(&mut peer, 1, info_clone.len(), &info_clone).await;
        });

        let torrent = fetch_metadata_over_stream(
            client,
            expected_hash,
            NodeId::new([0x11; 20]),
            nz(1024 * 1024),
            &ParseOptions::default(),
            Duration::from_secs(6),
        )
        .await
        .expect("out-of-order fetch succeeds");
        peer_task.await.expect("peer task");
        assert_eq!(torrent.name, "ooo.bin");
        assert_eq!(torrent.total_size, 99_999);
    }

    #[tokio::test(start_paused = true)]
    async fn sliding_window_refills_beyond_256_pieces() {
        // 260 pieces (> 4 MiB, exceeds MAX_PIPELINED_REQUESTS = 256).
        let raw_info = v1_single_info(b"huge.bin", 1_000_000, 260 * METADATA_PIECE_SIZE);
        let expected_hash = sha1_dht(&raw_info);
        let num_pieces = raw_info.len().div_ceil(METADATA_PIECE_SIZE);
        assert_eq!(num_pieces, 261);

        let (client, mut peer) = tokio::io::duplex(128 * 1024);
        let info_clone = raw_info.clone();
        let peer_task = tokio::spawn(async move {
            let _ = read_peer_handshake(&mut peer, expected_hash).await;
            let peer_hs =
                encode_handshake(ReservedBits::LTEP, expected_hash, NodeId::new([0x55; 20]));
            peer.write_all(&peer_hs).await.expect("write hs");
            let _ = read_one_frame(&mut peer).await;

            write_ext_handshake(&mut peer, 7, info_clone.len()).await;

            // Client must pipeline exactly 256 initial requests upfront.
            for expected_piece in 0..256u32 {
                let (_, ext_id, payload) = read_one_frame(&mut peer).await;
                assert_eq!(ext_id, 7);
                assert_eq!(
                    decode_ut_metadata_payload(&payload, nz(info_clone.len())),
                    Ok(UtMetadataMessage::Request {
                        piece: expected_piece,
                    })
                );
            }

            // Sending piece 0..5 triggers sliding refill of pieces 256..261.
            for idx in 0..5u32 {
                send_piece(&mut peer, idx, info_clone.len(), &info_clone).await;
                let (_, ext_id, payload) = read_one_frame(&mut peer).await;
                assert_eq!(ext_id, 7);
                assert_eq!(
                    decode_ut_metadata_payload(&payload, nz(info_clone.len())),
                    Ok(UtMetadataMessage::Request { piece: 256 + idx })
                );
            }

            // Deliver remaining pieces 5..261.
            for idx in 5..261u32 {
                send_piece(&mut peer, idx, info_clone.len(), &info_clone).await;
            }
        });

        let torrent = fetch_metadata_over_stream(
            client,
            expected_hash,
            NodeId::new([0x11; 20]),
            nz(16 * 1024 * 1024),
            &ParseOptions::default(),
            Duration::from_secs(6),
        )
        .await
        .expect("sliding window > 256 pieces succeeds");
        peer_task.await.expect("peer task");
        assert_eq!(torrent.name, "huge.bin");
    }

    #[tokio::test(start_paused = true)]
    async fn unchoke_zero_byte_drain_and_100kib_bitfield_succeed_while_len1_ext_is_malformed() {
        let raw_info = v1_single_info(b"frames.bin", 500, 20);
        let expected_hash = sha1_dht(&raw_info);

        // Case A: len=1 msg_id=1 (unchoke) + 100 KiB bitfield (msg_id=5) -> succeeds.
        let (client, mut peer) = tokio::io::duplex(256 * 1024);
        let info_clone = raw_info.clone();
        let peer_task = tokio::spawn(async move {
            let _ = read_peer_handshake(&mut peer, expected_hash).await;
            peer.write_all(&encode_handshake(
                ReservedBits::LTEP,
                expected_hash,
                NodeId::new([0x21; 20]),
            ))
            .await
            .expect("hs");
            let _ = read_one_frame(&mut peer).await;

            // len=1, msg_id=1 (unchoke) -> 0 bytes drained cleanly
            peer.write_all(&encode_bt_frame(1, &[]))
                .await
                .expect("unchoke");
            // 100 KiB bitfield (msg_id=5)
            peer.write_all(&encode_bt_frame(5, &vec![0xff; 100 * 1024]))
                .await
                .expect("bitfield");

            write_ext_handshake(&mut peer, 1, info_clone.len()).await;
            let _ = read_one_frame(&mut peer).await;
            send_piece(&mut peer, 0, info_clone.len(), &info_clone).await;
        });

        let torrent = fetch_metadata_over_stream(
            client,
            expected_hash,
            NodeId::new([0x11; 20]),
            nz(1024 * 1024),
            &ParseOptions::default(),
            Duration::from_secs(6),
        )
        .await
        .expect("unchoke and 100KiB bitfield tolerated");
        peer_task.await.expect("peer task");
        assert_eq!(torrent.name, "frames.bin");

        // Case B: len=1, msg_id=20 (missing ext_id) -> MalformedFrame (no underflow).
        let (client, mut peer) = tokio::io::duplex(8 * 1024);
        tokio::spawn(async move {
            let _ = read_peer_handshake(&mut peer, expected_hash).await;
            peer.write_all(&encode_handshake(
                ReservedBits::LTEP,
                expected_hash,
                NodeId::new([0x21; 20]),
            ))
            .await
            .expect("hs");
            let _ = read_one_frame(&mut peer).await;
            peer.write_all(&encode_bt_frame(BT_EXTENDED_MSG_ID, &[]))
                .await
                .expect("malformed len=1 ext frame");
        });

        let err = fetch_metadata_over_stream(
            client,
            expected_hash,
            NodeId::new([0x11; 20]),
            nz(1024 * 1024),
            &ParseOptions::default(),
            Duration::from_secs(6),
        )
        .await
        .unwrap_err();
        assert!(matches!(err, FetchError::MalformedFrame));
        assert!(!err.allows_utp_fallback());
    }

    #[tokio::test(start_paused = true)]
    async fn exact_ignored_frame_size_boundary_524288_ok_524289_err() {
        let raw_info = v1_single_info(b"bounds.bin", 42, 20);
        let expected_hash = sha1_dht(&raw_info);

        for (payload_len, should_succeed) in [
            (MAX_IGNORED_FRAME_BYTES, true),
            (MAX_IGNORED_FRAME_BYTES + 1, false),
        ] {
            let (client, mut peer) = tokio::io::duplex(64 * 1024);
            let info_clone = raw_info.clone();
            tokio::spawn(async move {
                let _ = read_peer_handshake(&mut peer, expected_hash).await;
                peer.write_all(&encode_handshake(
                    ReservedBits::LTEP,
                    expected_hash,
                    NodeId::new([0x22; 20]),
                ))
                .await
                .expect("hs");
                let _ = read_one_frame(&mut peer).await;

                let frame_len = u32::try_from(1 + payload_len).expect("fits");
                let _ = peer.write_all(&frame_len.to_be_bytes()).await;
                let _ = peer.write_all(&[5u8]).await;
                if should_succeed {
                    let chunk = vec![0u8; 64 * 1024];
                    let mut rem = payload_len;
                    while rem > 0 {
                        let n = rem.min(chunk.len());
                        if peer.write_all(&chunk[..n]).await.is_err() {
                            return;
                        }
                        rem -= n;
                    }
                    write_ext_handshake(&mut peer, 1, info_clone.len()).await;
                    let _ = read_one_frame(&mut peer).await;
                    send_piece(&mut peer, 0, info_clone.len(), &info_clone).await;
                }
            });

            let res = fetch_metadata_over_stream(
                client,
                expected_hash,
                NodeId::new([0x11; 20]),
                nz(1024 * 1024),
                &ParseOptions::default(),
                Duration::from_secs(6),
            )
            .await;
            if should_succeed {
                assert!(
                    res.is_ok(),
                    "expected {payload_len} ignored frame to succeed"
                );
            } else {
                let err = res.unwrap_err();
                assert!(matches!(err, FetchError::FrameTooLarge));
                assert!(!err.allows_utp_fallback());
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn exact_ext_frame_size_boundary_32768_ok_32769_err() {
        let raw_info = v1_single_info(b"bounds.bin", 42, 20);
        let expected_hash = sha1_dht(&raw_info);
        for (inner_len, should_succeed) in [
            (MAX_EXT_MESSAGE_BYTES, true),
            (MAX_EXT_MESSAGE_BYTES + 1, false),
        ] {
            let (client, mut peer) = tokio::io::duplex(64 * 1024);
            let info_clone = raw_info.clone();
            tokio::spawn(async move {
                let _ = read_peer_handshake(&mut peer, expected_hash).await;
                peer.write_all(&encode_handshake(
                    ReservedBits::LTEP,
                    expected_hash,
                    NodeId::new([0x23; 20]),
                ))
                .await
                .expect("hs");
                let _ = read_one_frame(&mut peer).await;

                if should_succeed {
                    // Unknown ext_id=99 with exact 32_768-byte payload is read & ignored cleanly.
                    let frame = encode_bep10_frame(99, &vec![0xaa; inner_len]).expect("frame");
                    peer.write_all(&frame).await.expect("max ext frame");
                    write_ext_handshake(&mut peer, 1, info_clone.len()).await;
                    let _ = read_one_frame(&mut peer).await;
                    send_piece(&mut peer, 0, info_clone.len(), &info_clone).await;
                } else {
                    let frame_len = u32::try_from(2 + inner_len).expect("fits");
                    let _ = peer.write_all(&frame_len.to_be_bytes()).await;
                    let _ = peer.write_all(&[BT_EXTENDED_MSG_ID, 99]).await;
                }
            });

            let res = fetch_metadata_over_stream(
                client,
                expected_hash,
                NodeId::new([0x11; 20]),
                nz(1024 * 1024),
                &ParseOptions::default(),
                Duration::from_secs(6),
            )
            .await;
            if should_succeed {
                assert!(res.is_ok(), "expected {inner_len} ext frame to succeed");
            } else {
                let err = res.unwrap_err();
                assert!(matches!(err, FetchError::FrameTooLarge));
                assert!(!err.allows_utp_fallback());
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn duplicate_piece_flood_enforces_128_ok_129_err() {
        // 2-piece torrent for duplicate flood testing (pieces_len must be a multiple of 20).
        let raw_info = v1_single_info(b"flood.bin", 123, 16_400);
        let expected_hash = sha1_dht(&raw_info);

        // 128 duplicates of piece 0 + piece 1 -> succeeds; 129 duplicates -> TooManyIgnoredFrames.
        for dup_count in [MAX_NON_METADATA_MESSAGES, MAX_NON_METADATA_MESSAGES + 1] {
            let (client, mut peer) = tokio::io::duplex(64 * 1024);
            let info_clone = raw_info.clone();
            tokio::spawn(async move {
                let _ = read_peer_handshake(&mut peer, expected_hash).await;
                let _ = peer
                    .write_all(&encode_handshake(
                        ReservedBits::LTEP,
                        expected_hash,
                        NodeId::new([0x24; 20]),
                    ))
                    .await;
                let _ = read_one_frame(&mut peer).await;
                write_ext_handshake(&mut peer, 1, info_clone.len()).await;
                let _ = read_one_frame(&mut peer).await;
                let _ = read_one_frame(&mut peer).await;

                // Send piece 0 once, then `dup_count` duplicate copies of piece 0.
                send_piece(&mut peer, 0, info_clone.len(), &info_clone).await;
                let dup_payload = encode_ut_metadata_data_payload(
                    0,
                    nz(info_clone.len()),
                    &info_clone[..METADATA_PIECE_SIZE],
                );
                let dup_frame =
                    encode_bep10_frame(LOCAL_UT_METADATA_ID.get(), &dup_payload).expect("frame");
                for _ in 0..dup_count {
                    if peer.write_all(&dup_frame).await.is_err() {
                        return;
                    }
                }
                if dup_count <= MAX_NON_METADATA_MESSAGES {
                    send_piece(&mut peer, 1, info_clone.len(), &info_clone).await;
                }
            });

            let res = fetch_metadata_over_stream(
                client,
                expected_hash,
                NodeId::new([0x11; 20]),
                nz(1024 * 1024),
                &ParseOptions::default(),
                Duration::from_secs(6),
            )
            .await;
            if dup_count <= MAX_NON_METADATA_MESSAGES {
                assert!(res.is_ok(), "128 duplicate pieces must succeed");
            } else {
                let err = res.unwrap_err();
                assert!(matches!(err, FetchError::TooManyIgnoredFrames));
                assert!(!err.allows_utp_fallback());
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn non_progress_tarpits_enforce_128_ok_129_err() {
        let raw_info = v1_single_info(b"tarpit.bin", 123, 16_400);
        let expected_hash = sha1_dht(&raw_info);

        // Mixed keepalive + inbound Request + unknown ext_id tarpit: 128 ok / 129 err.
        for noise_count in [MAX_NON_METADATA_MESSAGES, MAX_NON_METADATA_MESSAGES + 1] {
            let (client, mut peer) = tokio::io::duplex(64 * 1024);
            let info_clone = raw_info.clone();
            tokio::spawn(async move {
                let _ = read_peer_handshake(&mut peer, expected_hash).await;
                let _ = peer
                    .write_all(&encode_handshake(
                        ReservedBits::LTEP,
                        expected_hash,
                        NodeId::new([0x25; 20]),
                    ))
                    .await;
                let _ = read_one_frame(&mut peer).await;
                write_ext_handshake(&mut peer, 1, info_clone.len()).await;
                let _ = read_one_frame(&mut peer).await;
                let _ = read_one_frame(&mut peer).await;

                let req_frame = encode_bep10_frame(
                    LOCAL_UT_METADATA_ID.get(),
                    &encode_ut_metadata_request_payload(0),
                )
                .expect("frame");
                let unknown_ext = encode_bep10_frame(42, b"d1:ai1ee").expect("frame");

                for i in 0..noise_count {
                    let bytes: &[u8] = match i % 3 {
                        0 => &[0, 0, 0, 0], // keepalive
                        1 => &req_frame,    // inbound ut_metadata Request
                        _ => &unknown_ext,  // unknown ext_id
                    };
                    if peer.write_all(bytes).await.is_err() {
                        return;
                    }
                }
                if noise_count <= MAX_NON_METADATA_MESSAGES {
                    send_piece(&mut peer, 0, info_clone.len(), &info_clone).await;
                    send_piece(&mut peer, 1, info_clone.len(), &info_clone).await;
                }
            });

            let res = fetch_metadata_over_stream(
                client,
                expected_hash,
                NodeId::new([0x11; 20]),
                nz(1024 * 1024),
                &ParseOptions::default(),
                Duration::from_secs(6),
            )
            .await;
            if noise_count <= MAX_NON_METADATA_MESSAGES {
                assert!(res.is_ok(), "128 non-progress frames must succeed");
            } else {
                let err = res.unwrap_err();
                assert!(matches!(err, FetchError::TooManyIgnoredFrames));
                assert!(!err.allows_utp_fallback());
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn hash_mismatch_on_unverified_garbage_vs_invalid_metainfo_when_hash_verified() {
        let fake_hash = DhtHash::new([0x99; 20]);

        // 1) Unverified non-bencode garbage AND unverified invalid dict -> HashMismatch (NOT InvalidMetainfo).
        for payload in [
            b"\xff\x00not-bencode!!!".to_vec(),
            b"d12:meta versioni99e4:name2:..e".to_vec(),
        ] {
            let (client, mut peer) = tokio::io::duplex(16 * 1024);
            tokio::spawn(async move {
                let _ = read_peer_handshake(&mut peer, fake_hash).await;
                peer.write_all(&encode_handshake(
                    ReservedBits::LTEP,
                    fake_hash,
                    NodeId::new([0x26; 20]),
                ))
                .await
                .expect("hs");
                let _ = read_one_frame(&mut peer).await;
                write_ext_handshake(&mut peer, 1, payload.len()).await;
                let _ = read_one_frame(&mut peer).await;
                send_piece(&mut peer, 0, payload.len(), &payload).await;
            });

            let err = fetch_metadata_over_stream(
                client,
                fake_hash,
                NodeId::new([0x11; 20]),
                nz(1024 * 1024),
                &ParseOptions::default(),
                Duration::from_secs(6),
            )
            .await
            .unwrap_err();
            assert!(
                matches!(err, FetchError::HashMismatch),
                "unverified payload must produce HashMismatch, got {err:?}"
            );
            assert!(!err.allows_utp_fallback());
        }

        // 2) Cryptographically hash-verified invalid dict -> InvalidMetainfo.
        let invalid_dict = b"d12:meta versioni99e4:name2:..e".to_vec();
        let verified_hash = sha1_dht(&invalid_dict);
        let (client, mut peer) = tokio::io::duplex(16 * 1024);
        tokio::spawn(async move {
            let _ = read_peer_handshake(&mut peer, verified_hash).await;
            peer.write_all(&encode_handshake(
                ReservedBits::LTEP,
                verified_hash,
                NodeId::new([0x27; 20]),
            ))
            .await
            .expect("hs");
            let _ = read_one_frame(&mut peer).await;
            write_ext_handshake(&mut peer, 1, invalid_dict.len()).await;
            let _ = read_one_frame(&mut peer).await;
            send_piece(&mut peer, 0, invalid_dict.len(), &invalid_dict).await;
        });

        let err = fetch_metadata_over_stream(
            client,
            verified_hash,
            NodeId::new([0x11; 20]),
            nz(1024 * 1024),
            &ParseOptions::default(),
            Duration::from_secs(6),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(
                err,
                FetchError::InvalidMetainfo(MetainfoError::UnsupportedMetaVersion { version: 99 })
            ),
            "hash-verified invalid dict must produce InvalidMetainfo, got {err:?}"
        );
        assert!(!err.allows_utp_fallback());
    }

    #[tokio::test(start_paused = true)]
    async fn protocol_errors_reject_peer_reject_duplicate_and_early_ut_metadata() {
        let expected_hash = DhtHash::new([0xaa; 20]);

        // PeerRejected
        {
            let (client, mut peer) = tokio::io::duplex(8 * 1024);
            tokio::spawn(async move {
                let _ = read_peer_handshake(&mut peer, expected_hash).await;
                peer.write_all(&encode_handshake(
                    ReservedBits::LTEP,
                    expected_hash,
                    NodeId::new([0x28; 20]),
                ))
                .await
                .expect("hs");
                let _ = read_one_frame(&mut peer).await;
                write_ext_handshake(&mut peer, 1, 100).await;
                let _ = read_one_frame(&mut peer).await;
                let rej = encode_bep10_frame(
                    LOCAL_UT_METADATA_ID.get(),
                    &encode_ut_metadata_reject_payload(0),
                )
                .expect("frame");
                peer.write_all(&rej).await.expect("reject");
            });

            let err = fetch_metadata_over_stream(
                client,
                expected_hash,
                NodeId::new([0x11; 20]),
                nz(1024 * 1024),
                &ParseOptions::default(),
                Duration::from_secs(6),
            )
            .await
            .unwrap_err();
            assert!(matches!(err, FetchError::PeerRejected));
            assert!(!err.allows_utp_fallback());
        }

        // DuplicateExtHandshake
        {
            let (client, mut peer) = tokio::io::duplex(8 * 1024);
            tokio::spawn(async move {
                let _ = read_peer_handshake(&mut peer, expected_hash).await;
                peer.write_all(&encode_handshake(
                    ReservedBits::LTEP,
                    expected_hash,
                    NodeId::new([0x29; 20]),
                ))
                .await
                .expect("hs");
                let _ = read_one_frame(&mut peer).await;
                write_ext_handshake(&mut peer, 1, 100).await;
                write_ext_handshake(&mut peer, 1, 100).await;
                let _ = read_one_frame(&mut peer).await;
            });

            let err = fetch_metadata_over_stream(
                client,
                expected_hash,
                NodeId::new([0x11; 20]),
                nz(1024 * 1024),
                &ParseOptions::default(),
                Duration::from_secs(6),
            )
            .await
            .unwrap_err();
            assert!(matches!(err, FetchError::DuplicateExtHandshake));
            assert!(!err.allows_utp_fallback());
        }

        // UnexpectedMetadataBeforeHandshake
        {
            let (client, mut peer) = tokio::io::duplex(8 * 1024);
            tokio::spawn(async move {
                let _ = read_peer_handshake(&mut peer, expected_hash).await;
                peer.write_all(&encode_handshake(
                    ReservedBits::LTEP,
                    expected_hash,
                    NodeId::new([0x2a; 20]),
                ))
                .await
                .expect("hs");
                let _ = read_one_frame(&mut peer).await;
                let rej = encode_bep10_frame(
                    LOCAL_UT_METADATA_ID.get(),
                    &encode_ut_metadata_reject_payload(0),
                )
                .expect("frame");
                peer.write_all(&rej)
                    .await
                    .expect("ut_metadata before ext hs");
            });

            let err = fetch_metadata_over_stream(
                client,
                expected_hash,
                NodeId::new([0x11; 20]),
                nz(1024 * 1024),
                &ParseOptions::default(),
                Duration::from_secs(6),
            )
            .await
            .unwrap_err();
            assert!(matches!(err, FetchError::UnexpectedMetadataBeforeHandshake));
            assert!(!err.allows_utp_fallback());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn handshake_rejects_wrong_info_hash_and_missing_ltep() {
        let expected_hash = DhtHash::new([0xaa; 20]);

        // HandshakeMismatch (wrong info_hash) & UnsupportedExtension (missing LTEP bit)
        {
            let (client, mut peer) = tokio::io::duplex(8 * 1024);
            tokio::spawn(async move {
                let _ = read_peer_handshake(&mut peer, expected_hash).await;
                peer.write_all(&encode_handshake(
                    ReservedBits::LTEP,
                    DhtHash::new([0xbb; 20]),
                    NodeId::new([0x2b; 20]),
                ))
                .await
                .expect("hs");
            });
            let err = fetch_metadata_over_stream(
                client,
                expected_hash,
                NodeId::new([0x11; 20]),
                nz(1024 * 1024),
                &ParseOptions::default(),
                Duration::from_secs(6),
            )
            .await
            .unwrap_err();
            assert!(matches!(err, FetchError::HandshakeMismatch));
            assert!(!err.allows_utp_fallback());
        }
        {
            let (client, mut peer) = tokio::io::duplex(8 * 1024);
            tokio::spawn(async move {
                let _ = read_peer_handshake(&mut peer, expected_hash).await;
                peer.write_all(&encode_handshake(
                    ReservedBits::DHT,
                    expected_hash,
                    NodeId::new([0x2c; 20]),
                ))
                .await
                .expect("hs");
            });
            let err = fetch_metadata_over_stream(
                client,
                expected_hash,
                NodeId::new([0x11; 20]),
                nz(1024 * 1024),
                &ParseOptions::default(),
                Duration::from_secs(6),
            )
            .await
            .unwrap_err();
            assert!(matches!(err, FetchError::UnsupportedExtension));
            assert!(!err.allows_utp_fallback());
        }
    }

    async fn assert_stalled_fetch_times_out(
        expected_hash: DhtHash,
        complete_handshake: bool,
        fetch_timeout: Duration,
        pending_advance: Duration,
        trigger_advance: Duration,
    ) {
        let (client, mut peer) = tokio::io::duplex(8 * 1024);
        let _peer_guard = tokio::spawn(async move {
            let _ = read_peer_handshake(&mut peer, expected_hash).await;
            if complete_handshake {
                peer.write_all(&encode_handshake(
                    ReservedBits::LTEP,
                    expected_hash,
                    NodeId::new([0x2e; 20]),
                ))
                .await
                .expect("hs");
                let _ = read_one_frame(&mut peer).await;
            }
            std::future::pending::<()>().await;
        });

        let started = tokio::time::Instant::now();
        let parse_opts = ParseOptions::default();
        let fetch_fut = fetch_metadata_over_stream(
            client,
            expected_hash,
            NodeId::new([0x11; 20]),
            nz(1024 * 1024),
            &parse_opts,
            fetch_timeout,
        );
        tokio::pin!(fetch_fut);

        tokio::select! {
            _ = &mut fetch_fut => panic!("must not finish before {pending_advance:?}"),
            () = tokio::time::sleep(pending_advance) => {}
        }
        let err = tokio::select! {
            res = &mut fetch_fut => res.unwrap_err(),
            () = tokio::time::sleep(trigger_advance) => {
                panic!(
                    "timeout did not fire within {:?}",
                    pending_advance + trigger_advance
                );
            }
        };
        assert!(
            started.elapsed() <= pending_advance + trigger_advance,
            "timeout fired late at {:?} (expected within {:?})",
            started.elapsed(),
            pending_advance + trigger_advance,
        );
        assert!(matches!(err, FetchError::Timeout));
        assert!(!err.allows_utp_fallback());
    }

    #[tokio::test(start_paused = true)]
    async fn premature_eof_pre_vs_post_handshake_and_timeout_under_paused_clock() {
        let expected_hash = DhtHash::new([0xcc; 20]);

        // 1) Premature EOF mid-handshake -> PreHandshakeIo(UnexpectedEof) (allows_utp_fallback() == false).
        {
            let (client, mut peer) = tokio::io::duplex(8 * 1024);
            tokio::spawn(async move {
                let _ = read_peer_handshake(&mut peer, expected_hash).await;
                peer.write_all(b"\x13BitTorrent").await.expect("partial hs");
                drop(peer);
            });
            let err = fetch_metadata_over_stream(
                client,
                expected_hash,
                NodeId::new([0x11; 20]),
                nz(1024 * 1024),
                &ParseOptions::default(),
                Duration::from_secs(6),
            )
            .await
            .unwrap_err();
            assert!(matches!(err, FetchError::PreHandshakeIo(_)));
            assert!(!err.allows_utp_fallback());
        }

        // 2) Premature EOF mid-frame after handshake -> PostHandshakeIo (allows_utp_fallback() == false).
        {
            let (client, mut peer) = tokio::io::duplex(8 * 1024);
            tokio::spawn(async move {
                let _ = read_peer_handshake(&mut peer, expected_hash).await;
                peer.write_all(&encode_handshake(
                    ReservedBits::LTEP,
                    expected_hash,
                    NodeId::new([0x2d; 20]),
                ))
                .await
                .expect("hs");
                let _ = read_one_frame(&mut peer).await;
                // Send half of a 4-byte length prefix then close.
                peer.write_all(&[0x00, 0x00]).await.expect("partial frame");
                drop(peer);
            });
            let err = fetch_metadata_over_stream(
                client,
                expected_hash,
                NodeId::new([0x11; 20]),
                nz(1024 * 1024),
                &ParseOptions::default(),
                Duration::from_secs(6),
            )
            .await
            .unwrap_err();
            assert!(matches!(err, FetchError::PostHandshakeIo(_)));
            assert!(!err.allows_utp_fallback());
        }

        // 3a) Pre-handshake stall with fetch_timeout = 6s: stays pending at 1.4s, times out past 1.5s.
        assert_stalled_fetch_times_out(
            expected_hash,
            false,
            Duration::from_secs(6),
            Duration::from_millis(1_400),
            Duration::from_millis(200),
        )
        .await;

        // 3b) Post-handshake stall with fetch_timeout = 6s: stays pending at 5s, times out past 6s.
        assert_stalled_fetch_times_out(
            expected_hash,
            true,
            Duration::from_secs(6),
            Duration::from_secs(5),
            Duration::from_secs(2),
        )
        .await;

        // 3c) Short fetch_timeout (500ms < 1.5s): pre-handshake stall stays pending at 400ms and
        //     times out at 500ms without extending the caller's shorter timeout.
        assert_stalled_fetch_times_out(
            expected_hash,
            false,
            Duration::from_millis(500),
            Duration::from_millis(400),
            Duration::from_millis(150),
        )
        .await;
    }
}
