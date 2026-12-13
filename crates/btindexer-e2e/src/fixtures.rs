//! Pure-Rust deterministic `BitTorrent` payload and `.torrent` fixture generator.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use bt_protocol::bencode::{BValue, encode};
use bt_protocol::infohash::{InfoHash, InfoHashV1, InfoHashV2};
use sha1::{Digest as _, Sha1};
use sha2::Sha256;

use crate::error::E2eError;
use crate::topology::PeerRole;

/// Standard 16 KiB piece length used across all E2E fixtures (minimum BEP 52 v2 piece size).
pub const PIECE_LENGTH: usize = 16_384;

/// Seed timing phase inside the E2E test harness.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SeedPhase {
    /// Seeded before `btindexer` starts (proves BEP 51 `sample_infohashes` + `get_peers`).
    PhaseA,
    /// Added after `btindexer` completes BEP 42 rekeying (proves live passive `announce_peer`).
    PhaseB,
}

/// Metadata and on-disk paths for one generated torrent fixture.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FixtureSpec {
    pub slug: &'static str,
    pub seeder: PeerRole,
    pub phase: SeedPhase,
    pub name: String,
    pub torrent_path: PathBuf,
    pub payload_paths: Vec<PathBuf>,
    pub info_hash: InfoHash,
    pub total_size: u64,
    pub file_count: u64,
    pub files_truncated: bool,
    pub private: bool,
}

/// Complete set of generated `.torrent` files and on-disk payloads for a test run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FixtureSet {
    payloads_dir: PathBuf,
    torrents_dir: PathBuf,
    fixtures: Vec<FixtureSpec>,
    by_slug: BTreeMap<&'static str, usize>,
}

impl FixtureSet {
    /// Root directory containing payload files (mounted as `/payloads` in peer containers).
    #[must_use]
    pub fn payloads_dir(&self) -> &Path {
        &self.payloads_dir
    }

    /// Root directory containing generated `.torrent` files (mounted as `/torrents` in peer containers).
    #[must_use]
    pub fn torrents_dir(&self) -> &Path {
        &self.torrents_dir
    }

    /// All 8 generated fixtures in deterministic order.
    #[must_use]
    pub fn all(&self) -> &[FixtureSpec] {
        &self.fixtures
    }

    /// Looks up a generated fixture by its stable slug (e.g., `"alpha-v1-multi"`).
    ///
    /// # Panics
    ///
    /// Panics if `slug` is not one of the 8 known Plan 10 fixtures.
    #[must_use]
    pub fn by_slug(&self, slug: &str) -> &FixtureSpec {
        let idx = *self
            .by_slug
            .get(slug)
            .unwrap_or_else(|| panic!("unknown fixture slug '{slug}'"));
        &self.fixtures[idx]
    }

    /// Iterates over fixtures seeded in a given [`SeedPhase`] for a specific [`PeerRole`].
    pub fn for_seeder_and_phase(
        &self,
        seeder: PeerRole,
        phase: SeedPhase,
    ) -> impl Iterator<Item = &FixtureSpec> {
        self.fixtures
            .iter()
            .filter(move |f| f.seeder == seeder && f.phase == phase)
    }
}

/// Generates all 8 deterministic Plan 10 fixtures (both `.torrent` files and on-disk payloads) under
/// `<root_dir>/payloads` and `<root_dir>/torrents`.
///
/// # Errors
///
/// Returns [`E2eError::Io`] on filesystem errors or [`E2eError::Fixture`] on encoding/overflow errors.
pub fn generate_all(root_dir: &Path) -> Result<FixtureSet, E2eError> {
    let payloads_dir = root_dir.join("payloads");
    let torrents_dir = root_dir.join("torrents");
    fs::create_dir_all(&payloads_dir)?;
    fs::create_dir_all(&torrents_dir)?;

    let specs = vec![
        generate_alpha_v1_multi(&payloads_dir, &torrents_dir)?,
        generate_bravo_v2_only(&payloads_dir, &torrents_dir)?,
        generate_charlie_hybrid(&payloads_dir, &torrents_dir)?,
        generate_v1_single_fixture(
            "private-secret",
            "private-secret.bin",
            PeerRole::QbtDual,
            SeedPhase::PhaseA,
            16_384,
            true,
            &payloads_dir,
            &torrents_dir,
        )?,
        generate_v1_single_fixture(
            "echo-utp-only",
            "echo-utp-only.bin",
            PeerRole::QbtUtp,
            SeedPhase::PhaseA,
            20_000,
            false,
            &payloads_dir,
            &torrents_dir,
        )?,
        generate_v1_single_fixture(
            "foxtrot-ipv6-only",
            "foxtrot-ipv6-only.bin",
            PeerRole::QbtV6,
            SeedPhase::PhaseA,
            20_000,
            false,
            &payloads_dir,
            &torrents_dir,
        )?,
        generate_v1_single_fixture(
            "delta-transmission-v1",
            "delta-transmission-v1.bin",
            PeerRole::TransmissionV1,
            SeedPhase::PhaseB,
            24_576,
            false,
            &payloads_dir,
            &torrents_dir,
        )?,
        generate_v1_single_fixture(
            "golf-qbt-phase-b",
            "golf-qbt-phase-b.bin",
            PeerRole::QbtDual,
            SeedPhase::PhaseB,
            16_384,
            false,
            &payloads_dir,
            &torrents_dir,
        )?,
    ];

    let mut by_slug = BTreeMap::new();
    for (idx, spec) in specs.iter().enumerate() {
        by_slug.insert(spec.slug, idx);
    }

    Ok(FixtureSet {
        payloads_dir,
        torrents_dir,
        fixtures: specs,
        by_slug,
    })
}

struct MultiFileInput {
    segments: Vec<String>,
    bytes: Vec<u8>,
    is_padding: bool,
}

fn generate_alpha_v1_multi(
    payloads_dir: &Path,
    torrents_dir: &Path,
) -> Result<FixtureSpec, E2eError> {
    const SLUG: &str = "alpha-v1-multi";
    let torrent_root = payloads_dir.join(SLUG);
    fs::create_dir_all(&torrent_root)?;

    let mut files = Vec::with_capacity(56);
    files.push(MultiFileInput {
        segments: vec!["文档".to_owned(), "测试-alpha.txt".to_owned()],
        bytes: deterministic_bytes("alpha-unicode-txt", 8_192),
        is_padding: false,
    });
    files.push(MultiFileInput {
        segments: vec!["docs".to_owned(), "readme-alpha.md".to_owned()],
        bytes: deterministic_bytes("alpha-readme-md", 4_096),
        is_padding: false,
    });
    for i in 0..48_usize {
        files.push(MultiFileInput {
            segments: vec!["files".to_owned(), format!("medium-{i:02}.bin")],
            bytes: deterministic_bytes(&format!("alpha-medium-{i:02}"), 1_024 + i),
            is_padding: false,
        });
    }
    for i in 0..5_usize {
        files.push(MultiFileInput {
            segments: vec!["files".to_owned(), format!("tiny-{i:02}.bin")],
            bytes: deterministic_bytes(&format!("alpha-tiny-{i:02}"), 10 + i),
            is_padding: false,
        });
    }
    // BEP 47 padding file (16,384 zero bytes written on disk so v1 piece verification passes 100%).
    files.push(MultiFileInput {
        segments: vec![".pad".to_owned(), "16384".to_owned()],
        bytes: vec![0u8; PIECE_LENGTH],
        is_padding: true,
    });

    let mut payload_paths = Vec::with_capacity(files.len());
    let mut stream = Vec::new();
    let mut total_real_size = 0_u64;
    let mut real_file_count = 0_u64;

    for entry in &files {
        let mut path = torrent_root.clone();
        for seg in &entry.segments {
            path.push(seg);
        }
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::write(&path, &entry.bytes)?;
        payload_paths.push(path);

        stream.extend_from_slice(&entry.bytes);
        if !entry.is_padding {
            let len_u64 = u64::try_from(entry.bytes.len())
                .map_err(|_| E2eError::Fixture("file length overflow".to_owned()))?;
            total_real_size += len_u64;
            real_file_count += 1;
        }
    }

    let pieces = compute_v1_pieces(&stream, PIECE_LENGTH);
    let piece_len_i64 = to_bencode_int(PIECE_LENGTH)?;

    let mut file_dicts = Vec::with_capacity(files.len());
    for entry in &files {
        let len_i64 = to_bencode_int(entry.bytes.len())?;
        let path_list: Vec<BValue<'_>> = entry
            .segments
            .iter()
            .map(|seg| BValue::Bytes(seg.as_bytes()))
            .collect();
        let mut dict_entries = vec![
            (b"length".as_slice(), BValue::Int(len_i64)),
            (b"path".as_slice(), BValue::List(path_list)),
        ];
        if entry.is_padding {
            dict_entries.push((b"attr".as_slice(), BValue::Bytes(b"p")));
        }
        file_dicts.push(BValue::Dict(dict_entries));
    }

    let info_bvalue = BValue::Dict(vec![
        (b"files".as_slice(), BValue::List(file_dicts)),
        (b"name".as_slice(), BValue::Bytes(SLUG.as_bytes())),
        (b"piece length".as_slice(), BValue::Int(piece_len_i64)),
        (b"pieces".as_slice(), BValue::Bytes(&pieces)),
    ]);

    let raw_info = encode_bvalue(&info_bvalue)?;
    let info_hash = InfoHash::V1(InfoHashV1::new(Sha1::digest(&raw_info).into()));

    let torrent_bvalue = BValue::Dict(vec![(b"info".as_slice(), info_bvalue)]);
    let torrent_bytes = encode_bvalue(&torrent_bvalue)?;
    let torrent_path = torrents_dir.join(format!("{SLUG}.torrent"));
    fs::write(&torrent_path, &torrent_bytes)?;

    Ok(FixtureSpec {
        slug: SLUG,
        seeder: PeerRole::QbtDual,
        phase: SeedPhase::PhaseA,
        name: SLUG.to_owned(),
        torrent_path,
        payload_paths,
        info_hash,
        total_size: total_real_size,
        file_count: real_file_count,
        files_truncated: true,
        private: false,
    })
}

fn generate_bravo_v2_only(
    payloads_dir: &Path,
    torrents_dir: &Path,
) -> Result<FixtureSpec, E2eError> {
    const SLUG: &str = "bravo-v2-only";
    const FILE_NAME: &str = "bravo-v2-only.bin";
    const TOTAL_LEN: usize = PIECE_LENGTH * 2; // 32_768 bytes = 2 blocks

    let payload = deterministic_bytes(SLUG, TOTAL_LEN);
    let payload_path = payloads_dir.join(FILE_NAME);
    fs::write(&payload_path, &payload)?;

    let (merkle_root, piece_layer) = compute_v2_two_block_merkle(&payload)?;
    let piece_len_i64 = to_bencode_int(PIECE_LENGTH)?;
    let len_i64 = to_bencode_int(TOTAL_LEN)?;

    let file_tree = BValue::Dict(vec![(
        FILE_NAME.as_bytes(),
        BValue::Dict(vec![(
            b"".as_slice(),
            BValue::Dict(vec![
                (b"length".as_slice(), BValue::Int(len_i64)),
                (b"pieces root".as_slice(), BValue::Bytes(&merkle_root)),
            ]),
        )]),
    )]);

    let info_bvalue = BValue::Dict(vec![
        (b"file tree".as_slice(), file_tree),
        (b"meta version".as_slice(), BValue::Int(2)),
        (b"name".as_slice(), BValue::Bytes(FILE_NAME.as_bytes())),
        (b"piece length".as_slice(), BValue::Int(piece_len_i64)),
    ]);

    let raw_info = encode_bvalue(&info_bvalue)?;
    let info_hash = InfoHash::V2(InfoHashV2::new(Sha256::digest(&raw_info).into()));

    let piece_layers = BValue::Dict(vec![(merkle_root.as_slice(), BValue::Bytes(&piece_layer))]);
    let torrent_bvalue = BValue::Dict(vec![
        (b"info".as_slice(), info_bvalue),
        (b"piece layers".as_slice(), piece_layers),
    ]);
    let torrent_bytes = encode_bvalue(&torrent_bvalue)?;
    let torrent_path = torrents_dir.join(format!("{SLUG}.torrent"));
    fs::write(&torrent_path, &torrent_bytes)?;

    Ok(FixtureSpec {
        slug: SLUG,
        seeder: PeerRole::QbtDual,
        phase: SeedPhase::PhaseA,
        name: FILE_NAME.to_owned(),
        torrent_path,
        payload_paths: vec![payload_path],
        info_hash,
        total_size: u64::try_from(TOTAL_LEN)
            .map_err(|_| E2eError::Fixture("size overflow".to_owned()))?,
        file_count: 1,
        files_truncated: false,
        private: false,
    })
}

fn generate_charlie_hybrid(
    payloads_dir: &Path,
    torrents_dir: &Path,
) -> Result<FixtureSpec, E2eError> {
    const SLUG: &str = "charlie-hybrid";
    const FILE_NAME: &str = "charlie-hybrid.bin";
    const TOTAL_LEN: usize = PIECE_LENGTH * 2; // 32_768 bytes = 2 blocks

    let payload = deterministic_bytes(SLUG, TOTAL_LEN);
    let payload_path = payloads_dir.join(FILE_NAME);
    fs::write(&payload_path, &payload)?;

    let v1_pieces = compute_v1_pieces(&payload, PIECE_LENGTH);
    let (merkle_root, piece_layer) = compute_v2_two_block_merkle(&payload)?;
    let piece_len_i64 = to_bencode_int(PIECE_LENGTH)?;
    let len_i64 = to_bencode_int(TOTAL_LEN)?;

    let file_tree = BValue::Dict(vec![(
        FILE_NAME.as_bytes(),
        BValue::Dict(vec![(
            b"".as_slice(),
            BValue::Dict(vec![
                (b"length".as_slice(), BValue::Int(len_i64)),
                (b"pieces root".as_slice(), BValue::Bytes(&merkle_root)),
            ]),
        )]),
    )]);

    // Hybrid single-file torrent: v1 `length` (NOT `files`) + v1 `pieces` + v2 `file tree`.
    let info_bvalue = BValue::Dict(vec![
        (b"file tree".as_slice(), file_tree),
        (b"length".as_slice(), BValue::Int(len_i64)),
        (b"meta version".as_slice(), BValue::Int(2)),
        (b"name".as_slice(), BValue::Bytes(FILE_NAME.as_bytes())),
        (b"piece length".as_slice(), BValue::Int(piece_len_i64)),
        (b"pieces".as_slice(), BValue::Bytes(&v1_pieces)),
    ]);

    let raw_info = encode_bvalue(&info_bvalue)?;
    let info_hash = InfoHash::Hybrid {
        v1: InfoHashV1::new(Sha1::digest(&raw_info).into()),
        v2: InfoHashV2::new(Sha256::digest(&raw_info).into()),
    };

    let piece_layers = BValue::Dict(vec![(merkle_root.as_slice(), BValue::Bytes(&piece_layer))]);
    let torrent_bvalue = BValue::Dict(vec![
        (b"info".as_slice(), info_bvalue),
        (b"piece layers".as_slice(), piece_layers),
    ]);
    let torrent_bytes = encode_bvalue(&torrent_bvalue)?;
    let torrent_path = torrents_dir.join(format!("{SLUG}.torrent"));
    fs::write(&torrent_path, &torrent_bytes)?;

    Ok(FixtureSpec {
        slug: SLUG,
        seeder: PeerRole::QbtDual,
        phase: SeedPhase::PhaseA,
        name: FILE_NAME.to_owned(),
        torrent_path,
        payload_paths: vec![payload_path],
        info_hash,
        total_size: u64::try_from(TOTAL_LEN)
            .map_err(|_| E2eError::Fixture("size overflow".to_owned()))?,
        file_count: 1,
        files_truncated: false,
        private: false,
    })
}

#[allow(clippy::too_many_arguments)]
fn generate_v1_single_fixture(
    slug: &'static str,
    file_name: &str,
    seeder: PeerRole,
    phase: SeedPhase,
    total_len: usize,
    private: bool,
    payloads_dir: &Path,
    torrents_dir: &Path,
) -> Result<FixtureSpec, E2eError> {
    let payload = deterministic_bytes(slug, total_len);
    let payload_path = payloads_dir.join(file_name);
    fs::write(&payload_path, &payload)?;

    let pieces = compute_v1_pieces(&payload, PIECE_LENGTH);
    let piece_len_i64 = to_bencode_int(PIECE_LENGTH)?;
    let len_i64 = to_bencode_int(total_len)?;

    let mut info_entries = vec![
        (b"length".as_slice(), BValue::Int(len_i64)),
        (b"name".as_slice(), BValue::Bytes(file_name.as_bytes())),
        (b"piece length".as_slice(), BValue::Int(piece_len_i64)),
        (b"pieces".as_slice(), BValue::Bytes(&pieces)),
    ];
    if private {
        info_entries.push((b"private".as_slice(), BValue::Int(1)));
    }

    let info_bvalue = BValue::Dict(info_entries);
    let raw_info = encode_bvalue(&info_bvalue)?;
    let info_hash = InfoHash::V1(InfoHashV1::new(Sha1::digest(&raw_info).into()));

    let torrent_bvalue = BValue::Dict(vec![(b"info".as_slice(), info_bvalue)]);
    let torrent_bytes = encode_bvalue(&torrent_bvalue)?;
    let torrent_path = torrents_dir.join(format!("{slug}.torrent"));
    fs::write(&torrent_path, &torrent_bytes)?;

    Ok(FixtureSpec {
        slug,
        seeder,
        phase,
        name: file_name.to_owned(),
        torrent_path,
        payload_paths: vec![payload_path],
        info_hash,
        total_size: u64::try_from(total_len)
            .map_err(|_| E2eError::Fixture("size overflow".to_owned()))?,
        file_count: 1,
        files_truncated: false,
        private,
    })
}

fn compute_v1_pieces(data: &[u8], piece_length: usize) -> Vec<u8> {
    let mut pieces = Vec::with_capacity(data.len().div_ceil(piece_length) * 20);
    for chunk in data.chunks(piece_length) {
        let digest: [u8; 20] = Sha1::digest(chunk).into();
        pieces.extend_from_slice(&digest);
    }
    pieces
}

fn compute_v2_two_block_merkle(data: &[u8]) -> Result<([u8; 32], [u8; 64]), E2eError> {
    if data.len() != PIECE_LENGTH * 2 {
        return Err(E2eError::Fixture(format!(
            "expected exactly {} bytes for 2-block BEP 52 tree, got {}",
            PIECE_LENGTH * 2,
            data.len()
        )));
    }
    let leaf0: [u8; 32] = Sha256::digest(&data[..PIECE_LENGTH]).into();
    let leaf1: [u8; 32] = Sha256::digest(&data[PIECE_LENGTH..]).into();

    let mut layer = [0u8; 64];
    layer[..32].copy_from_slice(&leaf0);
    layer[32..].copy_from_slice(&leaf1);

    let root: [u8; 32] = Sha256::digest(layer).into();
    Ok((root, layer))
}

fn deterministic_bytes(label: &str, len: usize) -> Vec<u8> {
    let seed_digest: [u8; 32] = Sha256::digest(label.as_bytes()).into();
    let mut state = u64::from_le_bytes(seed_digest[..8].try_into().expect("8 bytes"));
    let mut out = Vec::with_capacity(len);
    while out.len() < len {
        state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = state;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^= z >> 31;
        let bytes = z.to_le_bytes();
        let remaining = len - out.len();
        out.extend_from_slice(&bytes[..remaining.min(8)]);
    }
    out
}

fn encode_bvalue(val: &BValue<'_>) -> Result<Vec<u8>, E2eError> {
    let mut out = Vec::new();
    encode(val, &mut out)
        .map_err(|err| E2eError::Fixture(format!("bencode encode failed: {err}")))?;
    Ok(out)
}

fn to_bencode_int(val: usize) -> Result<i64, E2eError> {
    i64::try_from(val).map_err(|_| E2eError::Fixture(format!("integer {val} exceeds i64::MAX")))
}

#[cfg(test)]
mod tests {
    use bt_protocol::bencode::{METAINFO_BENCODE_LIMITS, decode_exact};
    use bt_protocol::metainfo::{ParseOptions, TorrentFilesLayout, parse_and_verify_info};
    use tempfile::TempDir;

    use super::*;

    #[test]
    fn all_eight_fixtures_round_trip_through_bt_protocol() {
        let dir = TempDir::new().unwrap();
        let set = generate_all(dir.path()).unwrap();
        assert_eq!(set.all().len(), 8);

        for spec in set.all() {
            let torrent_bytes = fs::read(&spec.torrent_path).unwrap();
            let decoded = decode_exact(&torrent_bytes, METAINFO_BENCODE_LIMITS).unwrap();
            let info_val = decoded.dict_get(b"info").expect("torrent has info dict");
            let mut raw_info = Vec::new();
            encode(info_val, &mut raw_info).unwrap();

            for dht_hash in spec.info_hash.dht_hashes() {
                let parsed =
                    parse_and_verify_info(dht_hash, &raw_info, &ParseOptions::default()).unwrap();
                assert_eq!(parsed.info_hash, spec.info_hash);
                assert_eq!(parsed.name, spec.name);
                assert_eq!(parsed.total_size, spec.total_size);
                assert_eq!(parsed.layout.file_count(), spec.file_count);
                assert_eq!(parsed.layout.is_truncated(), spec.files_truncated);
                assert_eq!(parsed.private, spec.private);
            }
        }
    }

    #[test]
    fn alpha_v1_multi_handles_bep47_padding_top_50_and_disk_parity() {
        let dir = TempDir::new().unwrap();
        let set = generate_all(dir.path()).unwrap();

        let alpha = set.by_slug("alpha-v1-multi");
        assert_eq!(alpha.seeder, PeerRole::QbtDual);
        assert_eq!(alpha.phase, SeedPhase::PhaseA);
        assert_eq!(alpha.file_count, 55);
        assert!(alpha.files_truncated);
        assert_eq!(
            alpha.total_size,
            8_192 + 4_096 + (1024..1072).sum::<u64>() + (10..15).sum::<u64>()
        );
        assert_eq!(alpha.payload_paths.len(), 56);

        let pad_path = set.payloads_dir().join("alpha-v1-multi/.pad/16384");
        let pad_bytes = fs::read(&pad_path).unwrap();
        assert_eq!(pad_bytes.len(), PIECE_LENGTH);
        assert!(pad_bytes.iter().all(|&b| b == 0));

        let alpha_torrent = fs::read(&alpha.torrent_path).unwrap();
        let alpha_decoded = decode_exact(&alpha_torrent, METAINFO_BENCODE_LIMITS).unwrap();
        let alpha_info = alpha_decoded.dict_get(b"info").unwrap();
        let mut alpha_raw_info = Vec::new();
        encode(alpha_info, &mut alpha_raw_info).unwrap();
        let parsed_alpha = parse_and_verify_info(
            alpha.info_hash.v1().unwrap().to_dht_hash(),
            &alpha_raw_info,
            &ParseOptions::default(),
        )
        .unwrap();
        match parsed_alpha.layout {
            TorrentFilesLayout::MultiFile {
                total_files,
                top_files,
            } => {
                assert_eq!(total_files.get(), 55);
                assert_eq!(top_files.len(), 50);
                assert_eq!(top_files[0].path, "文档/测试-alpha.txt");
                assert_eq!(top_files[0].size, 8_192);
                assert!(top_files.iter().all(|f| !f.path.contains(".pad")));
            }
            TorrentFilesLayout::SingleFile => panic!("alpha-v1-multi must be MultiFile"),
        }

        let mut alpha_disk_stream = Vec::new();
        for file_entry in alpha_info.dict_get(b"files").unwrap().as_list().unwrap() {
            let mut p = set.payloads_dir().join("alpha-v1-multi");
            for seg in file_entry.dict_get(b"path").unwrap().as_list().unwrap() {
                p.push(std::str::from_utf8(seg.as_bytes().unwrap()).unwrap());
            }
            let data = fs::read(&p).unwrap();
            assert_eq!(
                i64::try_from(data.len()).unwrap(),
                file_entry.dict_get(b"length").unwrap().as_int().unwrap()
            );
            alpha_disk_stream.extend_from_slice(&data);
        }
        assert_eq!(
            compute_v1_pieces(&alpha_disk_stream, PIECE_LENGTH).as_slice(),
            alpha_info.dict_get(b"pieces").unwrap().as_bytes().unwrap()
        );
    }

    #[test]
    fn bravo_and_charlie_v2_and_hybrid_match_bep52_and_disk_parity() {
        let dir = TempDir::new().unwrap();
        let set = generate_all(dir.path()).unwrap();

        // bravo-v2-only: 2-block BEP 52 Merkle root & top-level 64B piece layers.
        let bravo = set.by_slug("bravo-v2-only");
        assert!(bravo.info_hash.v1().is_none());
        assert!(bravo.info_hash.v2().is_some());
        let bravo_disk = fs::read(&bravo.payload_paths[0]).unwrap();
        assert_eq!(bravo_disk.len(), 32_768);
        let (bravo_root, bravo_layer) = compute_v2_two_block_merkle(&bravo_disk).unwrap();
        let bravo_torrent = fs::read(&bravo.torrent_path).unwrap();
        let bravo_decoded = decode_exact(&bravo_torrent, METAINFO_BENCODE_LIMITS).unwrap();
        let bravo_info = bravo_decoded.dict_get(b"info").unwrap();
        assert!(bravo_info.dict_get(b"pieces").is_none());
        let bravo_leaf = bravo_info
            .dict_get(b"file tree")
            .unwrap()
            .dict_get(b"bravo-v2-only.bin")
            .unwrap()
            .dict_get(b"")
            .unwrap();
        assert_eq!(
            bravo_leaf
                .dict_get(b"pieces root")
                .unwrap()
                .as_bytes()
                .unwrap(),
            &bravo_root
        );
        assert_eq!(
            bravo_decoded
                .dict_get(b"piece layers")
                .unwrap()
                .dict_get(&bravo_root)
                .unwrap()
                .as_bytes()
                .unwrap(),
            &bravo_layer
        );

        // charlie-hybrid: single-file v1 `length` + 40B `pieces` + v2 `file tree` + 64B `piece layers`.
        let charlie = set.by_slug("charlie-hybrid");
        assert!(charlie.info_hash.v1().is_some());
        assert!(charlie.info_hash.v2().is_some());
        let charlie_disk = fs::read(&charlie.payload_paths[0]).unwrap();
        assert_eq!(charlie_disk.len(), 32_768);
        let (charlie_root, charlie_layer) = compute_v2_two_block_merkle(&charlie_disk).unwrap();
        let charlie_torrent = fs::read(&charlie.torrent_path).unwrap();
        let charlie_decoded = decode_exact(&charlie_torrent, METAINFO_BENCODE_LIMITS).unwrap();
        let charlie_info = charlie_decoded.dict_get(b"info").unwrap();
        assert_eq!(
            charlie_info.dict_get(b"length").unwrap().as_int(),
            Some(32_768)
        );
        assert!(charlie_info.dict_get(b"files").is_none());
        assert_eq!(
            charlie_info
                .dict_get(b"pieces")
                .unwrap()
                .as_bytes()
                .unwrap(),
            compute_v1_pieces(&charlie_disk, PIECE_LENGTH).as_slice()
        );
        let charlie_leaf = charlie_info
            .dict_get(b"file tree")
            .unwrap()
            .dict_get(b"charlie-hybrid.bin")
            .unwrap()
            .dict_get(b"")
            .unwrap();
        assert_eq!(
            charlie_leaf
                .dict_get(b"pieces root")
                .unwrap()
                .as_bytes()
                .unwrap(),
            &charlie_root
        );
        assert_eq!(
            charlie_decoded
                .dict_get(b"piece layers")
                .unwrap()
                .dict_get(&charlie_root)
                .unwrap()
                .as_bytes()
                .unwrap(),
            &charlie_layer
        );
    }

    #[test]
    fn single_file_v1_fixtures_match_disk_sha1_parity() {
        let dir = TempDir::new().unwrap();
        let set = generate_all(dir.path()).unwrap();

        for slug in [
            "private-secret",
            "echo-utp-only",
            "foxtrot-ipv6-only",
            "delta-transmission-v1",
            "golf-qbt-phase-b",
        ] {
            let spec = set.by_slug(slug);
            let disk = fs::read(&spec.payload_paths[0]).unwrap();
            assert_eq!(u64::try_from(disk.len()).unwrap(), spec.total_size);
            let torrent = fs::read(&spec.torrent_path).unwrap();
            let decoded = decode_exact(&torrent, METAINFO_BENCODE_LIMITS).unwrap();
            let info = decoded.dict_get(b"info").unwrap();
            assert_eq!(
                info.dict_get(b"pieces").unwrap().as_bytes().unwrap(),
                compute_v1_pieces(&disk, PIECE_LENGTH).as_slice()
            );
        }
        assert!(set.by_slug("private-secret").private);
        assert_eq!(set.by_slug("echo-utp-only").seeder, PeerRole::QbtUtp);
        assert_eq!(set.by_slug("foxtrot-ipv6-only").seeder, PeerRole::QbtV6);
        assert_eq!(
            set.by_slug("delta-transmission-v1").seeder,
            PeerRole::TransmissionV1
        );
        assert_eq!(
            set.by_slug("delta-transmission-v1").phase,
            SeedPhase::PhaseB
        );
        assert_eq!(set.by_slug("golf-qbt-phase-b").phase, SeedPhase::PhaseB);
    }
}
