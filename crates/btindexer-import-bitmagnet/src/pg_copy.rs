//! Pure incremental parser for PostgreSQL `COPY ... TO STDOUT (FORMAT binary)` streams.
//!
//! Performs zero network or filesystem I/O and enforces strict bounds on header flags, extension
//! areas, field counts, field lengths, column nullability, and binary scalar encodings.

use crate::error::ImportError;
use crate::transform::{BitmagnetFilesStatus, RawBitmagnetSource, RawBitmagnetTorrent};

/// 11-byte PostgreSQL binary `COPY` stream signature (`"PGCOPY\n\xff\r\n\0"`).
pub const PGCOPY_SIGNATURE: &[u8; 11] = b"PGCOPY\n\xff\r\n\0";

/// Hard upper bound (16 MiB) on any single header extension area or column payload.
pub const MAX_COPY_FIELD_BYTES: usize = 16 * 1024 * 1024;

const HEADER_FIXED_LEN: usize = 19;
const CRITICAL_FLAGS_MASK: u32 = 0xFFFF_0000;

/// Zero-copy view of one decoded PostgreSQL binary `COPY` tuple.
#[derive(Debug, Clone, Copy)]
pub struct BinaryTuple<'a> {
    storage: &'a [u8],
    spans: &'a [Option<(usize, usize)>],
}

impl<'a> BinaryTuple<'a> {
    /// Returns the number of columns in this tuple.
    #[must_use]
    pub const fn len(&self) -> usize {
        self.spans.len()
    }

    /// Returns `true` if this tuple has zero columns.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.spans.is_empty()
    }

    /// Returns column `idx`: `None` if `idx >= len()`, `Some(None)` if SQL `NULL`, or
    /// `Some(Some(bytes))` for non-null binary field bytes.
    #[must_use]
    pub fn get(&self, idx: usize) -> Option<Option<&'a [u8]>> {
        self.spans
            .get(idx)
            .map(|span| span.map(|(start, end)| &self.storage[start..end]))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DecoderState {
    HeaderFixed,
    HeaderExt {
        remaining: usize,
    },
    TupleCount,
    FieldLen {
        field_count: usize,
        field_idx: usize,
    },
    FieldBody {
        field_count: usize,
        field_idx: usize,
        start: usize,
        remaining: usize,
    },
    Done,
}

/// Incremental, chunk-boundary-agnostic PostgreSQL `COPY (FORMAT binary)` stream decoder.
#[derive(Debug, Clone)]
pub struct PgCopyBinaryDecoder {
    expected_fields: Option<usize>,
    state: DecoderState,
    scratch: Vec<u8>,
    tuple_storage: Vec<u8>,
    field_spans: Vec<Option<(usize, usize)>>,
}

impl Default for PgCopyBinaryDecoder {
    fn default() -> Self {
        Self::new()
    }
}

impl PgCopyBinaryDecoder {
    /// Creates a new decoder accepting any non-negative tuple column count.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            expected_fields: None,
            state: DecoderState::HeaderFixed,
            scratch: Vec::new(),
            tuple_storage: Vec::new(),
            field_spans: Vec::new(),
        }
    }

    /// Creates a new decoder requiring every tuple to have exactly `expected_fields` columns.
    #[must_use]
    pub const fn with_expected_fields(expected_fields: usize) -> Self {
        Self {
            expected_fields: Some(expected_fields),
            state: DecoderState::HeaderFixed,
            scratch: Vec::new(),
            tuple_storage: Vec::new(),
            field_spans: Vec::new(),
        }
    }

    /// Feeds an arbitrary slice of `COPY BINARY` bytes, invoking `on_tuple` for each complete row.
    ///
    /// # Errors
    ///
    /// Returns [`ImportError::InvalidServerResponse`] on invalid header signature, non-zero
    /// critical flags, negative/oversized extension or field lengths, unexpected column count,
    /// trailing bytes after the `-1` trailer, or propagates any error returned by `on_tuple`.
    pub fn feed(
        &mut self,
        mut input: &[u8],
        mut on_tuple: impl FnMut(BinaryTuple<'_>) -> Result<(), ImportError>,
    ) -> Result<(), ImportError> {
        loop {
            match self.state {
                DecoderState::HeaderFixed => {
                    let Some(hdr) =
                        read_fixed_bytes::<HEADER_FIXED_LEN>(&mut self.scratch, &mut input)
                    else {
                        break;
                    };
                    self.handle_header_fixed(hdr)?;
                }
                DecoderState::HeaderExt { remaining } => {
                    if input.is_empty() {
                        break;
                    }
                    let take = remaining.min(input.len());
                    input = &input[take..];
                    let new_rem = remaining - take;
                    self.state = if new_rem == 0 {
                        DecoderState::TupleCount
                    } else {
                        DecoderState::HeaderExt { remaining: new_rem }
                    };
                }
                DecoderState::TupleCount => {
                    let Some(raw) = read_fixed_bytes::<2>(&mut self.scratch, &mut input) else {
                        break;
                    };
                    self.handle_tuple_count(raw, &mut on_tuple)?;
                }
                DecoderState::FieldLen {
                    field_count,
                    field_idx,
                } => {
                    let Some(raw) = read_fixed_bytes::<4>(&mut self.scratch, &mut input) else {
                        break;
                    };
                    self.handle_field_len(raw, field_count, field_idx, &mut on_tuple)?;
                }
                DecoderState::FieldBody {
                    field_count,
                    field_idx,
                    start,
                    remaining,
                } => {
                    if input.is_empty() {
                        break;
                    }
                    let take = remaining.min(input.len());
                    self.tuple_storage.extend_from_slice(&input[..take]);
                    input = &input[take..];
                    let new_rem = remaining - take;
                    if new_rem == 0 {
                        let end = self.tuple_storage.len();
                        self.field_spans.push(Some((start, end)));
                        self.advance_field(field_count, field_idx, &mut on_tuple)?;
                    } else {
                        self.state = DecoderState::FieldBody {
                            field_count,
                            field_idx,
                            start,
                            remaining: new_rem,
                        };
                    }
                }
                DecoderState::Done => {
                    if input.is_empty() {
                        break;
                    }
                    return Err(ImportError::InvalidServerResponse(
                        "trailing bytes after PostgreSQL COPY binary trailer".to_owned(),
                    ));
                }
            }
        }
        Ok(())
    }

    fn handle_header_fixed(&mut self, hdr: [u8; HEADER_FIXED_LEN]) -> Result<(), ImportError> {
        if &hdr[..11] != PGCOPY_SIGNATURE {
            return Err(ImportError::InvalidServerResponse(
                "invalid PostgreSQL COPY binary signature".to_owned(),
            ));
        }
        let flags = u32::from_be_bytes([hdr[11], hdr[12], hdr[13], hdr[14]]);
        if flags & CRITICAL_FLAGS_MASK != 0 {
            return Err(ImportError::InvalidServerResponse(format!(
                "unsupported PostgreSQL COPY critical flags: 0x{flags:08x}"
            )));
        }
        let ext_len_raw = i32::from_be_bytes([hdr[15], hdr[16], hdr[17], hdr[18]]);
        if ext_len_raw < 0 {
            return Err(ImportError::InvalidServerResponse(format!(
                "negative PostgreSQL COPY header extension length: {ext_len_raw}"
            )));
        }
        let ext_len = usize::try_from(ext_len_raw).map_err(|_| {
            ImportError::InvalidServerResponse(format!(
                "PostgreSQL COPY header extension length out of range: {ext_len_raw}"
            ))
        })?;
        if ext_len > MAX_COPY_FIELD_BYTES {
            return Err(ImportError::InvalidServerResponse(format!(
                "oversized PostgreSQL COPY header extension length: {ext_len}"
            )));
        }
        self.state = if ext_len == 0 {
            DecoderState::TupleCount
        } else {
            DecoderState::HeaderExt { remaining: ext_len }
        };
        Ok(())
    }

    fn handle_tuple_count(
        &mut self,
        raw: [u8; 2],
        on_tuple: &mut impl FnMut(BinaryTuple<'_>) -> Result<(), ImportError>,
    ) -> Result<(), ImportError> {
        let count_raw = i16::from_be_bytes(raw);
        if count_raw == -1 {
            self.state = DecoderState::Done;
            return Ok(());
        }
        if count_raw < -1 {
            return Err(ImportError::InvalidServerResponse(format!(
                "invalid PostgreSQL COPY tuple field_count: {count_raw}"
            )));
        }
        let field_count = usize::try_from(count_raw).unwrap_or(0);
        if let Some(expected) = self.expected_fields
            && field_count != expected
        {
            return Err(ImportError::InvalidServerResponse(format!(
                "unexpected PostgreSQL COPY tuple field_count: expected {expected}, got {field_count}"
            )));
        }
        self.tuple_storage.clear();
        self.field_spans.clear();
        if field_count == 0 {
            let tuple = BinaryTuple {
                storage: &self.tuple_storage,
                spans: &self.field_spans,
            };
            on_tuple(tuple)?;
            self.state = DecoderState::TupleCount;
        } else {
            self.state = DecoderState::FieldLen {
                field_count,
                field_idx: 0,
            };
        }
        Ok(())
    }

    fn handle_field_len(
        &mut self,
        raw: [u8; 4],
        field_count: usize,
        field_idx: usize,
        on_tuple: &mut impl FnMut(BinaryTuple<'_>) -> Result<(), ImportError>,
    ) -> Result<(), ImportError> {
        let len_raw = i32::from_be_bytes(raw);
        if len_raw == -1 {
            self.field_spans.push(None);
            return self.advance_field(field_count, field_idx, on_tuple);
        }
        if len_raw < -1 {
            return Err(ImportError::InvalidServerResponse(format!(
                "invalid PostgreSQL COPY field length: {len_raw}"
            )));
        }
        let len = usize::try_from(len_raw).map_err(|_| {
            ImportError::InvalidServerResponse(format!(
                "PostgreSQL COPY field length out of range: {len_raw}"
            ))
        })?;
        if len > MAX_COPY_FIELD_BYTES {
            return Err(ImportError::InvalidServerResponse(format!(
                "oversized PostgreSQL COPY field length: {len}"
            )));
        }
        if len == 0 {
            let pos = self.tuple_storage.len();
            self.field_spans.push(Some((pos, pos)));
            self.advance_field(field_count, field_idx, on_tuple)?;
        } else {
            self.state = DecoderState::FieldBody {
                field_count,
                field_idx,
                start: self.tuple_storage.len(),
                remaining: len,
            };
        }
        Ok(())
    }

    fn advance_field(
        &mut self,
        field_count: usize,
        field_idx: usize,
        on_tuple: &mut impl FnMut(BinaryTuple<'_>) -> Result<(), ImportError>,
    ) -> Result<(), ImportError> {
        let next_idx = field_idx + 1;
        if next_idx == field_count {
            let tuple = BinaryTuple {
                storage: &self.tuple_storage,
                spans: &self.field_spans,
            };
            on_tuple(tuple)?;
            self.tuple_storage.clear();
            self.field_spans.clear();
            self.state = DecoderState::TupleCount;
        } else {
            self.state = DecoderState::FieldLen {
                field_count,
                field_idx: next_idx,
            };
        }
        Ok(())
    }

    /// Verifies that the `COPY BINARY` stream reached a clean `-1` end-of-data trailer with no
    /// buffered partial bytes.
    ///
    /// # Errors
    ///
    /// Returns [`ImportError::InvalidServerResponse`] if the stream terminated prematurely.
    pub fn finish(&self) -> Result<(), ImportError> {
        if self.state == DecoderState::Done && self.scratch.is_empty() {
            Ok(())
        } else {
            Err(ImportError::InvalidServerResponse(
                "premature EOF in PostgreSQL COPY binary stream".to_owned(),
            ))
        }
    }
}

fn read_fixed_bytes<const N: usize>(scratch: &mut Vec<u8>, input: &mut &[u8]) -> Option<[u8; N]> {
    if scratch.is_empty() && input.len() >= N {
        let arr: [u8; N] = input[..N].try_into().expect("N bytes");
        *input = &input[N..];
        return Some(arr);
    }
    let need = N.saturating_sub(scratch.len());
    let take = need.min(input.len());
    scratch.extend_from_slice(&input[..take]);
    *input = &input[take..];
    if scratch.len() == N {
        let arr: [u8; N] = scratch[..N].try_into().expect("N bytes");
        scratch.clear();
        Some(arr)
    } else {
        None
    }
}

/// Decodes a non-nullable binary `bytea` column.
///
/// # Errors
///
/// Returns [`ImportError::InvalidServerResponse`] if the field is `NULL`.
pub fn decode_bytea<'a>(field: Option<&'a [u8]>, col: &str) -> Result<&'a [u8], ImportError> {
    field.ok_or_else(|| ImportError::InvalidServerResponse(format!("unexpected NULL in `{col}`")))
}

/// Decodes a nullable binary `bytea` column.
#[must_use]
pub const fn decode_nullable_bytea(field: Option<&[u8]>) -> Option<&[u8]> {
    field
}

/// Decodes a non-nullable binary `text` column as UTF-8.
///
/// # Errors
///
/// Returns [`ImportError::InvalidServerResponse`] if the field is `NULL` or invalid UTF-8.
pub fn decode_text<'a>(field: Option<&'a [u8]>, col: &str) -> Result<&'a str, ImportError> {
    let bytes = decode_bytea(field, col)?;
    std::str::from_utf8(bytes).map_err(|err| {
        ImportError::InvalidServerResponse(format!("invalid UTF-8 in `{col}`: {err}"))
    })
}

/// Decodes a nullable binary `text` column as UTF-8.
///
/// # Errors
///
/// Returns [`ImportError::InvalidServerResponse`] if non-null bytes are invalid UTF-8.
pub fn decode_nullable_text<'a>(
    field: Option<&'a [u8]>,
    col: &str,
) -> Result<Option<&'a str>, ImportError> {
    field.map(|b| decode_text(Some(b), col)).transpose()
}

/// Decodes a non-nullable binary `boolean` column (strictly 1 byte: `0` or `1`).
///
/// # Errors
///
/// Returns [`ImportError::InvalidServerResponse`] if `NULL`, length != 1, or byte not `0`/`1`.
pub fn decode_bool(field: Option<&[u8]>, col: &str) -> Result<bool, ImportError> {
    let bytes = decode_bytea(field, col)?;
    match bytes {
        [0] => Ok(false),
        [1] => Ok(true),
        _ => Err(ImportError::InvalidServerResponse(format!(
            "invalid PostgreSQL binary bool in `{col}`: {bytes:02x?}"
        ))),
    }
}

/// Decodes a nullable binary `boolean` column.
///
/// # Errors
///
/// Returns [`ImportError::InvalidServerResponse`] if non-null bytes are not `[0]` or `[1]`.
pub fn decode_nullable_bool(field: Option<&[u8]>, col: &str) -> Result<Option<bool>, ImportError> {
    field.map(|b| decode_bool(Some(b), col)).transpose()
}

/// Decodes a non-nullable 4-byte big-endian `int4` (`i32`) column.
///
/// # Errors
///
/// Returns [`ImportError::InvalidServerResponse`] if `NULL` or byte width != 4.
pub fn decode_i32(field: Option<&[u8]>, col: &str) -> Result<i32, ImportError> {
    let bytes = decode_bytea(field, col)?;
    let arr: [u8; 4] = bytes.try_into().map_err(|_| {
        ImportError::InvalidServerResponse(format!(
            "invalid PostgreSQL binary i32 width in `{col}`: {}",
            bytes.len()
        ))
    })?;
    Ok(i32::from_be_bytes(arr))
}

/// Decodes a nullable 4-byte big-endian `int4` (`i32`) column.
///
/// # Errors
///
/// Returns [`ImportError::InvalidServerResponse`] if non-null byte width != 4.
pub fn decode_nullable_i32(field: Option<&[u8]>, col: &str) -> Result<Option<i32>, ImportError> {
    field.map(|b| decode_i32(Some(b), col)).transpose()
}

/// Decodes a non-nullable 8-byte big-endian `int8` (`i64`) column.
///
/// # Errors
///
/// Returns [`ImportError::InvalidServerResponse`] if `NULL` or byte width != 8.
pub fn decode_i64(field: Option<&[u8]>, col: &str) -> Result<i64, ImportError> {
    let bytes = decode_bytea(field, col)?;
    let arr: [u8; 8] = bytes.try_into().map_err(|_| {
        ImportError::InvalidServerResponse(format!(
            "invalid PostgreSQL binary i64 width in `{col}`: {}",
            bytes.len()
        ))
    })?;
    Ok(i64::from_be_bytes(arr))
}

/// Decodes a nullable 8-byte big-endian `int8` (`i64`) column.
///
/// # Errors
///
/// Returns [`ImportError::InvalidServerResponse`] if non-null byte width != 8.
pub fn decode_nullable_i64(field: Option<&[u8]>, col: &str) -> Result<Option<i64>, ImportError> {
    field.map(|b| decode_i64(Some(b), col)).transpose()
}

fn expect_col_count(
    tuple: BinaryTuple<'_>,
    expected: usize,
    table: &str,
) -> Result<(), ImportError> {
    if tuple.len() == expected {
        Ok(())
    } else {
        Err(ImportError::InvalidServerResponse(format!(
            "expected {expected} columns in `{table}` COPY tuple, got {}",
            tuple.len()
        )))
    }
}

/// Decodes a 7-column `torrents` binary `COPY` tuple:
/// `(info_hash, name, size, private, files_status::text, files_count, created_at_unix)`.
///
/// # Errors
///
/// Returns [`ImportError::UnknownFilesStatus`] if `files_status` is unrecognized, or
/// [`ImportError::InvalidServerResponse`] on column count, nullability, or scalar format errors.
pub fn decode_torrent_tuple(tuple: BinaryTuple<'_>) -> Result<RawBitmagnetTorrent, ImportError> {
    expect_col_count(tuple, 7, "torrents")?;
    let info_hash = decode_bytea(tuple.get(0).flatten(), "torrents.info_hash")?.to_vec();
    let name = decode_text(tuple.get(1).flatten(), "torrents.name")?.to_owned();
    let size = decode_i64(tuple.get(2).flatten(), "torrents.size")?;
    let private = decode_bool(tuple.get(3).flatten(), "torrents.private")?;
    let status_label = decode_text(tuple.get(4).flatten(), "torrents.files_status")?;
    let files_status = BitmagnetFilesStatus::parse_pg_label(status_label)
        .ok_or_else(|| ImportError::UnknownFilesStatus(status_label.to_owned()))?;
    let files_count = decode_nullable_i32(tuple.get(5).flatten(), "torrents.files_count")?;
    let created_at_unix = decode_i64(tuple.get(6).flatten(), "torrents.created_at_unix")?;

    Ok(RawBitmagnetTorrent {
        info_hash,
        name,
        size,
        private,
        files_status,
        files_count,
        created_at_unix,
    })
}

/// Decodes a 5-column `torrents_torrent_sources` binary `COPY` tuple:
/// `(info_hash, seeders, leechers, published_at_unix, created_at_unix)`.
///
/// # Errors
///
/// Returns [`ImportError::InvalidServerResponse`] on column count, nullability, or scalar errors.
pub fn decode_source_tuple(
    tuple: BinaryTuple<'_>,
) -> Result<(&[u8], RawBitmagnetSource), ImportError> {
    expect_col_count(tuple, 5, "torrents_torrent_sources")?;
    let info_hash = decode_bytea(tuple.get(0).flatten(), "sources.info_hash")?;
    let seeders = decode_nullable_i32(tuple.get(1).flatten(), "sources.seeders")?;
    let leechers = decode_nullable_i32(tuple.get(2).flatten(), "sources.leechers")?;
    let published_at_unix =
        decode_nullable_i64(tuple.get(3).flatten(), "sources.published_at_unix")?;
    let created_at_unix = decode_i64(tuple.get(4).flatten(), "sources.created_at_unix")?;

    Ok((
        info_hash,
        RawBitmagnetSource {
            seeders,
            leechers,
            published_at_unix,
            created_at_unix,
        },
    ))
}

/// Decodes a 3-column `torrent_files` binary `COPY` tuple:
/// `(info_hash, path, size)`.
///
/// # Errors
///
/// Returns [`ImportError::InvalidServerResponse`] on column count, nullability, UTF-8, or width errors.
pub fn decode_file_tuple(tuple: BinaryTuple<'_>) -> Result<(&[u8], &str, i64), ImportError> {
    expect_col_count(tuple, 3, "torrent_files")?;
    let info_hash = decode_bytea(tuple.get(0).flatten(), "torrent_files.info_hash")?;
    let path = decode_text(tuple.get(1).flatten(), "torrent_files.path")?;
    let size = decode_i64(tuple.get(2).flatten(), "torrent_files.size")?;
    Ok((info_hash, path, size))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn push_header(buf: &mut Vec<u8>, flags: u32, ext: &[u8]) {
        buf.extend_from_slice(PGCOPY_SIGNATURE);
        buf.extend_from_slice(&flags.to_be_bytes());
        buf.extend_from_slice(&i32::try_from(ext.len()).unwrap().to_be_bytes());
        buf.extend_from_slice(ext);
    }

    fn push_tuple(buf: &mut Vec<u8>, fields: &[Option<&[u8]>]) {
        buf.extend_from_slice(&i16::try_from(fields.len()).unwrap().to_be_bytes());
        for field in fields {
            match field {
                None => buf.extend_from_slice(&(-1_i32).to_be_bytes()),
                Some(bytes) => {
                    buf.extend_from_slice(&i32::try_from(bytes.len()).unwrap().to_be_bytes());
                    buf.extend_from_slice(bytes);
                }
            }
        }
    }

    fn push_trailer(buf: &mut Vec<u8>) {
        buf.extend_from_slice(&(-1_i16).to_be_bytes());
    }

    #[test]
    fn decodes_one_byte_chunks_with_non_zero_extension_and_non_critical_flags() {
        let mut stream = Vec::new();
        // Non-critical lower 16 bits set (0x0000_FFFF) + 7-byte header extension area.
        push_header(&mut stream, 0x0000_FFFF, b"extdata");

        let hash = [0xab_u8; 20];
        let size_bytes = 4_096_i64.to_be_bytes();
        let count_bytes = 12_i32.to_be_bytes();
        let ts_bytes = 1_700_000_000_i64.to_be_bytes();
        push_tuple(
            &mut stream,
            &[
                Some(&hash),
                Some(b"Ubuntu ISO"),
                Some(&size_bytes),
                Some(&[1]),
                Some(b"multi"),
                Some(&count_bytes),
                Some(&ts_bytes),
            ],
        );
        // Second row with NULL files_count and empty string name (allowed at binary level).
        push_tuple(
            &mut stream,
            &[
                Some(&hash),
                Some(b""),
                Some(&0_i64.to_be_bytes()),
                Some(&[0]),
                Some(b"no_info"),
                None,
                Some(&ts_bytes),
            ],
        );
        push_trailer(&mut stream);

        let mut dec = PgCopyBinaryDecoder::with_expected_fields(7);
        let mut rows = Vec::new();
        for byte in &stream {
            dec.feed(std::slice::from_ref(byte), |tup| {
                rows.push(decode_torrent_tuple(tup)?);
                Ok(())
            })
            .expect("1-byte chunk decode");
        }
        dec.finish().expect("clean EOF");
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].info_hash, hash);
        assert_eq!(rows[0].name, "Ubuntu ISO");
        assert_eq!(rows[0].size, 4_096);
        assert!(rows[0].private);
        assert_eq!(rows[0].files_status, BitmagnetFilesStatus::Multi);
        assert_eq!(rows[0].files_count, Some(12));
        assert_eq!(rows[0].created_at_unix, 1_700_000_000);

        assert_eq!(rows[1].name, "");
        assert!(!rows[1].private);
        assert_eq!(rows[1].files_status, BitmagnetFilesStatus::NoInfo);
        assert_eq!(rows[1].files_count, None);
    }

    #[test]
    fn decodes_source_and_file_tuples_including_nullable_columns() {
        let mut src_stream = Vec::new();
        push_header(&mut src_stream, 0, &[]);
        let hash = [0x33_u8; 20];
        push_tuple(
            &mut src_stream,
            &[
                Some(&hash),
                None,
                Some(&15_i32.to_be_bytes()),
                None,
                Some(&1_700_000_500_i64.to_be_bytes()),
            ],
        );
        push_trailer(&mut src_stream);

        let mut dec_src = PgCopyBinaryDecoder::with_expected_fields(5);
        let mut got_sources = Vec::new();
        dec_src
            .feed(&src_stream, |tup| {
                let (h, src) = decode_source_tuple(tup)?;
                got_sources.push((h.to_vec(), src));
                Ok(())
            })
            .unwrap();
        dec_src.finish().unwrap();
        assert_eq!(
            got_sources,
            vec![(
                hash.to_vec(),
                RawBitmagnetSource {
                    seeders: None,
                    leechers: Some(15),
                    published_at_unix: None,
                    created_at_unix: 1_700_000_500,
                }
            )]
        );

        let mut file_stream = Vec::new();
        push_header(&mut file_stream, 0, &[]);
        push_tuple(
            &mut file_stream,
            &[
                Some(&hash),
                Some(b"dir/file.bin"),
                Some(&512_i64.to_be_bytes()),
            ],
        );
        push_trailer(&mut file_stream);

        let mut dec_file = PgCopyBinaryDecoder::with_expected_fields(3);
        let mut got_files = Vec::new();
        for chunk in file_stream.chunks(3) {
            dec_file
                .feed(chunk, |tup| {
                    let (h, p, s) = decode_file_tuple(tup)?;
                    got_files.push((h.to_vec(), p.to_owned(), s));
                    Ok(())
                })
                .unwrap();
        }
        dec_file.finish().unwrap();
        assert_eq!(
            got_files,
            vec![(hash.to_vec(), "dir/file.bin".to_owned(), 512)]
        );
    }

    #[test]
    fn rejects_header_flag_extension_count_and_length_corruptions() {
        // Bad signature.
        let mut dec = PgCopyBinaryDecoder::new();
        assert!(matches!(
            dec.feed(
                b"NOTPGCOPY\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00",
                |_| Ok(())
            ),
            Err(ImportError::InvalidServerResponse(_))
        ));

        // Critical flags bit set (0x0001_0000).
        let mut bad_flags = Vec::new();
        push_header(&mut bad_flags, 0x0001_0000, &[]);
        let mut dec = PgCopyBinaryDecoder::new();
        assert!(matches!(
            dec.feed(&bad_flags, |_| Ok(())),
            Err(ImportError::InvalidServerResponse(_))
        ));

        // Negative ext_len (-1).
        let mut neg_ext = Vec::new();
        neg_ext.extend_from_slice(PGCOPY_SIGNATURE);
        neg_ext.extend_from_slice(&0_u32.to_be_bytes());
        neg_ext.extend_from_slice(&(-1_i32).to_be_bytes());
        let mut dec = PgCopyBinaryDecoder::new();
        assert!(matches!(
            dec.feed(&neg_ext, |_| Ok(())),
            Err(ImportError::InvalidServerResponse(_))
        ));

        // Oversized ext_len (> MAX_COPY_FIELD_BYTES).
        let mut big_ext = Vec::new();
        big_ext.extend_from_slice(PGCOPY_SIGNATURE);
        big_ext.extend_from_slice(&0_u32.to_be_bytes());
        big_ext.extend_from_slice(
            &i32::try_from(MAX_COPY_FIELD_BYTES + 1)
                .unwrap()
                .to_be_bytes(),
        );
        let mut dec = PgCopyBinaryDecoder::new();
        assert!(matches!(
            dec.feed(&big_ext, |_| Ok(())),
            Err(ImportError::InvalidServerResponse(_))
        ));

        // field_count < -1 (-2).
        let mut bad_field_count = Vec::new();
        push_header(&mut bad_field_count, 0, &[]);
        bad_field_count.extend_from_slice(&(-2_i16).to_be_bytes());
        let mut dec = PgCopyBinaryDecoder::new();
        assert!(matches!(
            dec.feed(&bad_field_count, |_| Ok(())),
            Err(ImportError::InvalidServerResponse(_))
        ));

        // Unexpected field_count vs with_expected_fields(3).
        let mut wrong_fc = Vec::new();
        push_header(&mut wrong_fc, 0, &[]);
        wrong_fc.extend_from_slice(&2_i16.to_be_bytes());
        let mut dec = PgCopyBinaryDecoder::with_expected_fields(3);
        assert!(matches!(
            dec.feed(&wrong_fc, |_| Ok(())),
            Err(ImportError::InvalidServerResponse(_))
        ));

        // field_len < -1 (-2).
        let mut bad_field_len = Vec::new();
        push_header(&mut bad_field_len, 0, &[]);
        bad_field_len.extend_from_slice(&1_i16.to_be_bytes());
        bad_field_len.extend_from_slice(&(-2_i32).to_be_bytes());
        let mut dec = PgCopyBinaryDecoder::new();
        assert!(matches!(
            dec.feed(&bad_field_len, |_| Ok(())),
            Err(ImportError::InvalidServerResponse(_))
        ));

        // Oversized field_len (> MAX_COPY_FIELD_BYTES).
        let mut big_fl = Vec::new();
        push_header(&mut big_fl, 0, &[]);
        big_fl.extend_from_slice(&1_i16.to_be_bytes());
        big_fl.extend_from_slice(
            &i32::try_from(MAX_COPY_FIELD_BYTES + 1)
                .unwrap()
                .to_be_bytes(),
        );
        let mut dec = PgCopyBinaryDecoder::new();
        assert!(matches!(
            dec.feed(&big_fl, |_| Ok(())),
            Err(ImportError::InvalidServerResponse(_))
        ));
    }

    #[test]
    fn rejects_null_non_nullable_unknown_files_status_trailing_bytes_and_premature_eof() {
        // NULL in non-nullable column (`torrents.name`, `sources.info_hash`, `torrent_files.path`).
        let mut null_stream = Vec::new();
        push_header(&mut null_stream, 0, &[]);
        push_tuple(
            &mut null_stream,
            &[
                Some(&[0x11; 20]),
                None,
                Some(&0_i64.to_be_bytes()),
                Some(&[0]),
                Some(b"single"),
                None,
                Some(&0_i64.to_be_bytes()),
            ],
        );
        push_trailer(&mut null_stream);
        let mut dec = PgCopyBinaryDecoder::with_expected_fields(7);
        let err = dec
            .feed(&null_stream, |t| {
                decode_torrent_tuple(t)?;
                Ok(())
            })
            .unwrap_err();
        assert!(matches!(err, ImportError::InvalidServerResponse(_)));

        // Unknown files_status -> UnknownFilesStatus.
        let mut unk_stream = Vec::new();
        push_header(&mut unk_stream, 0, &[]);
        push_tuple(
            &mut unk_stream,
            &[
                Some(&[0x11; 20]),
                Some(b"name"),
                Some(&0_i64.to_be_bytes()),
                Some(&[0]),
                Some(b"future_status"),
                None,
                Some(&0_i64.to_be_bytes()),
            ],
        );
        push_trailer(&mut unk_stream);
        let mut dec = PgCopyBinaryDecoder::with_expected_fields(7);
        let err_unk = dec
            .feed(&unk_stream, |t| {
                decode_torrent_tuple(t)?;
                Ok(())
            })
            .unwrap_err();
        assert!(matches!(err_unk, ImportError::UnknownFilesStatus(ref s) if s == "future_status"));

        // Invalid bool byte [2], invalid i32/i64 width, invalid UTF-8.
        assert!(matches!(
            decode_bool(Some(&[2]), "b"),
            Err(ImportError::InvalidServerResponse(_))
        ));
        assert!(matches!(
            decode_i32(Some(&[0, 1]), "i"),
            Err(ImportError::InvalidServerResponse(_))
        ));
        assert!(matches!(
            decode_i64(Some(&[0, 1, 2, 3]), "l"),
            Err(ImportError::InvalidServerResponse(_))
        ));
        assert!(matches!(
            decode_text(Some(&[0xff, 0xfe]), "t"),
            Err(ImportError::InvalidServerResponse(_))
        ));

        // Trailing bytes after -1 trailer.
        let mut trailing = Vec::new();
        push_header(&mut trailing, 0, &[]);
        push_trailer(&mut trailing);
        trailing.push(0x00);
        let mut dec = PgCopyBinaryDecoder::new();
        assert!(matches!(
            dec.feed(&trailing, |_| Ok(())),
            Err(ImportError::InvalidServerResponse(_))
        ));

        // Premature EOF in various states.
        let mut valid = Vec::new();
        push_header(&mut valid, 0, b"ext");
        push_tuple(&mut valid, &[Some(b"abc")]);
        push_trailer(&mut valid);

        for cut in 0..valid.len() {
            let mut dec = PgCopyBinaryDecoder::new();
            dec.feed(&valid[..cut], |_| Ok(())).unwrap();
            assert!(
                matches!(dec.finish(), Err(ImportError::InvalidServerResponse(_))),
                "expected premature EOF at cut={cut}"
            );
        }
        let mut dec_ok = PgCopyBinaryDecoder::new();
        dec_ok.feed(&valid, |_| Ok(())).unwrap();
        dec_ok.finish().unwrap();
    }
}
