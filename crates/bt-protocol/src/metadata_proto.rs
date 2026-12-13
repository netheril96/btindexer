//! Protobuf codec for `proto/metadata.proto` (`TorrentFiles`).

use prost::Message as _;

use crate::metainfo::TorrentFile;

#[allow(clippy::all, clippy::pedantic)]
pub(crate) mod metadata_pb {
    include!(concat!(env!("OUT_DIR"), "/btindexer.metadata.v1.rs"));
}

/// Error returned when decoding a `TorrentFiles` protobuf payload fails.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum MetadataProtoError {
    /// Underlying protobuf wire decode error.
    #[error("protobuf decode error: {0}")]
    Decode(#[from] prost::DecodeError),
}

/// Encodes a slice of [`TorrentFile`] entries as a canonical `btindexer.metadata.v1.TorrentFiles`
/// protobuf message.
#[must_use]
pub fn encode_torrent_files(files: &[TorrentFile]) -> Vec<u8> {
    let msg = metadata_pb::TorrentFiles {
        files: files
            .iter()
            .map(|f| metadata_pb::FileEntry {
                path: f.path.clone(),
                size: f.size,
            })
            .collect(),
    };
    msg.encode_to_vec()
}

/// Decodes a `btindexer.metadata.v1.TorrentFiles` protobuf payload into [`TorrentFile`] entries.
///
/// # Errors
///
/// Returns [`MetadataProtoError::Decode`] if `bytes` is not a valid `TorrentFiles` protobuf wire
/// payload.
pub fn decode_torrent_files(bytes: &[u8]) -> Result<Vec<TorrentFile>, MetadataProtoError> {
    let msg = metadata_pb::TorrentFiles::decode(bytes)?;
    Ok(msg
        .files
        .into_iter()
        .map(|entry| TorrentFile {
            path: entry.path,
            size: entry.size,
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_and_single_file_round_trip() {
        let encoded_empty = encode_torrent_files(&[]);
        assert_eq!(encoded_empty, b"");
        assert_eq!(decode_torrent_files(&encoded_empty), Ok(Vec::new()));

        let single = vec![TorrentFile {
            path: "dir/movie.mkv".to_owned(),
            size: 1_073_741_824,
        }];
        let encoded_single = encode_torrent_files(&single);
        assert_eq!(decode_torrent_files(&encoded_single), Ok(single));
    }

    #[test]
    fn fifty_files_unicode_cjk_and_u64_max_scale_round_trip() {
        let mut files = Vec::with_capacity(50);
        for i in 0..50usize {
            let size = match i {
                0 => 0,
                1 => u64::MAX,
                2 => u64::MAX - 1,
                _ => (i as u64) * 1_000_000_000_007,
            };
            files.push(TorrentFile {
                path: format!("合集/{i:02}_日本語_файл [2026].bin"),
                size,
            });
        }

        let wire = encode_torrent_files(&files);
        assert_eq!(decode_torrent_files(&wire), Ok(files));
    }

    #[test]
    fn malformed_protobuf_wire_bytes_fail_closed() {
        // Truncated varint / invalid wire type / truncated length-delimited field / invalid UTF-8 string
        for malformed in [
            b"\x08\x80".as_slice(),
            b"\x0f",
            b"\x0a\x10short",
            b"\x0a\x04\x0a\x02\xff\xff",
            b"\x0a\x03\x0a\x10a",
        ] {
            assert!(
                matches!(
                    decode_torrent_files(malformed),
                    Err(MetadataProtoError::Decode(_))
                ),
                "expected decode error for {malformed:02x?}"
            );
        }
    }
}
