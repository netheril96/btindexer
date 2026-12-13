//! Lazy, bounds-safe BEP 9 `ut_metadata` piece assembler.

use std::num::NonZeroUsize;

use bt_protocol::wire::{METADATA_PIECE_SIZE, WireError, expected_piece_len};

use crate::error::AssemblerError;

/// Absolute upper bound on metadata size accepted by [`MetadataAssembler`] (64 MiB).
pub const HARD_MAX_METADATA_SIZE: usize = 64 * 1024 * 1024;

/// Result of inserting a validated metadata piece into [`MetadataAssembler`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AssembleOutcome {
    /// Piece accepted; more pieces are still required to complete the `info` dictionary.
    InProgress {
        /// Number of distinct pieces received so far.
        received: usize,
        /// Total number of pieces expected.
        total: usize,
    },
    /// Piece was already received earlier and was ignored without double-counting.
    DuplicateIgnored,
    /// Final piece accepted; contains the assembled raw `info` dictionary bytes.
    Complete(Vec<u8>),
}

/// Pure, lazy per-piece BEP 9 metadata assembler.
///
/// Allocates each piece buffer only when that piece arrives (`Vec<Option<Vec<u8>>>`) so an
/// untrusted peer advertising a large `metadata_size` cannot force an upfront multi-megabyte
/// allocation before sending piece data.
#[derive(Debug, Clone)]
pub struct MetadataAssembler {
    metadata_size: NonZeroUsize,
    pieces: Vec<Option<Vec<u8>>>,
    received_count: usize,
    completed: bool,
}

impl MetadataAssembler {
    /// Creates a new [`MetadataAssembler`] for `metadata_size` bounded by both
    /// `max_metadata_size` and [`HARD_MAX_METADATA_SIZE`].
    ///
    /// # Errors
    ///
    /// Returns [`AssemblerError::ExceedsMaxSize`] if `metadata_size` exceeds
    /// `max_metadata_size` or [`HARD_MAX_METADATA_SIZE`].
    pub fn new(
        metadata_size: NonZeroUsize,
        max_metadata_size: NonZeroUsize,
    ) -> Result<Self, AssemblerError> {
        let effective_max = max_metadata_size.get().min(HARD_MAX_METADATA_SIZE);
        if metadata_size.get() > effective_max {
            return Err(AssemblerError::ExceedsMaxSize {
                requested: metadata_size.get(),
                max: effective_max,
            });
        }
        let num_pieces = metadata_size.get().div_ceil(METADATA_PIECE_SIZE);
        Ok(Self {
            metadata_size,
            pieces: vec![None; num_pieces],
            received_count: 0,
            completed: false,
        })
    }

    /// Returns the total expected metadata byte length.
    #[must_use]
    pub const fn metadata_size(&self) -> NonZeroUsize {
        self.metadata_size
    }

    /// Returns the total number of BEP 9 pieces expected.
    #[must_use]
    pub const fn num_pieces(&self) -> usize {
        self.metadata_size.get().div_ceil(METADATA_PIECE_SIZE)
    }

    /// Returns the number of distinct pieces received so far.
    #[must_use]
    pub const fn received_count(&self) -> usize {
        self.received_count
    }

    /// Returns `true` if all pieces have been assembled and returned.
    #[must_use]
    pub const fn is_complete(&self) -> bool {
        self.completed
    }

    /// Validates and inserts a piece into the assembler.
    ///
    /// # Errors
    ///
    /// - Returns [`AssemblerError::AlreadyComplete`] if assembly has already completed.
    /// - Returns [`AssemblerError::InvalidPiece`] wrapping [`WireError::PieceOutOfRange`] or
    ///   [`WireError::PieceLengthMismatch`] if `piece` or `data.len()` is invalid for
    ///   `metadata_size`.
    pub fn insert_piece(
        &mut self,
        piece: u32,
        data: &[u8],
    ) -> Result<AssembleOutcome, AssemblerError> {
        if self.completed {
            return Err(AssemblerError::AlreadyComplete);
        }

        let expected_len = expected_piece_len(self.metadata_size, piece)?;
        if data.len() != expected_len {
            return Err(AssemblerError::InvalidPiece(
                WireError::PieceLengthMismatch {
                    expected: expected_len,
                    actual: data.len(),
                },
            ));
        }

        let idx = usize::try_from(piece).map_err(|_| WireError::PieceOutOfRange { piece })?;
        let slot = self
            .pieces
            .get_mut(idx)
            .ok_or(WireError::PieceOutOfRange { piece })?;

        if slot.is_some() {
            return Ok(AssembleOutcome::DuplicateIgnored);
        }

        *slot = Some(data.to_vec());
        self.received_count += 1;

        let total = self.pieces.len();
        if self.received_count == total {
            self.completed = true;
            let mut raw = Vec::with_capacity(self.metadata_size.get());
            for chunk in std::mem::take(&mut self.pieces).into_iter().flatten() {
                raw.extend_from_slice(&chunk);
            }
            return Ok(AssembleOutcome::Complete(raw));
        }

        Ok(AssembleOutcome::InProgress {
            received: self.received_count,
            total,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn nz(n: usize) -> NonZeroUsize {
        NonZeroUsize::new(n).expect("non-zero")
    }

    #[test]
    fn size_boundaries_1b_16384b_16385b_32768b() {
        // 1 B -> 1 piece
        let mut a1 = MetadataAssembler::new(nz(1), nz(1)).expect("1B fits");
        assert_eq!(a1.num_pieces(), 1);
        assert_eq!(
            a1.insert_piece(0, b"x"),
            Ok(AssembleOutcome::Complete(b"x".to_vec()))
        );
        assert!(a1.is_complete());
        assert_eq!(a1.received_count(), 1);
        assert_eq!(
            a1.insert_piece(0, b"x"),
            Err(AssemblerError::AlreadyComplete)
        );

        // 16_384 B -> 1 piece
        let data_16k = vec![0x11; 16_384];
        let mut a16k = MetadataAssembler::new(nz(16_384), nz(32_768)).expect("16KiB fits");
        assert_eq!(a16k.num_pieces(), 1);
        assert_eq!(
            a16k.insert_piece(0, &data_16k),
            Ok(AssembleOutcome::Complete(data_16k))
        );

        // 16_385 B -> 2 pieces (16_384 + 1)
        let mut a16k_plus_1 =
            MetadataAssembler::new(nz(16_385), nz(32_768)).expect("16KiB + 1 fits");
        assert_eq!(a16k_plus_1.num_pieces(), 2);
        let p0 = vec![0xaa; 16_384];
        let p1 = vec![0xbb; 1];
        assert_eq!(
            a16k_plus_1.insert_piece(0, &p0),
            Ok(AssembleOutcome::InProgress {
                received: 1,
                total: 2,
            })
        );
        let expected_16k_plus_1 = [p0.as_slice(), p1.as_slice()].concat();
        assert_eq!(
            a16k_plus_1.insert_piece(1, &p1),
            Ok(AssembleOutcome::Complete(expected_16k_plus_1))
        );

        // 32_768 B -> 2 full pieces
        let mut a32k = MetadataAssembler::new(nz(32_768), nz(32_768)).expect("32KiB exact fits");
        assert_eq!(a32k.num_pieces(), 2);
        let q0 = vec![0x12; 16_384];
        let q1 = vec![0x34; 16_384];
        assert_eq!(
            a32k.insert_piece(0, &q0),
            Ok(AssembleOutcome::InProgress {
                received: 1,
                total: 2,
            })
        );
        let expected_32k = [q0.as_slice(), q1.as_slice()].concat();
        assert_eq!(
            a32k.insert_piece(1, &q1),
            Ok(AssembleOutcome::Complete(expected_32k))
        );
    }

    #[test]
    fn rejects_sizes_exceeding_configured_max_and_hard_64mib_cap() {
        assert_eq!(
            MetadataAssembler::new(nz(1025), nz(1024)).unwrap_err(),
            AssemblerError::ExceedsMaxSize {
                requested: 1025,
                max: 1024,
            }
        );

        let hard = HARD_MAX_METADATA_SIZE;
        assert!(MetadataAssembler::new(nz(hard), nz(hard * 2)).is_ok());
        assert_eq!(
            MetadataAssembler::new(nz(hard + 1), nz(hard * 2)).unwrap_err(),
            AssemblerError::ExceedsMaxSize {
                requested: hard + 1,
                max: hard,
            }
        );
    }

    #[test]
    fn out_of_order_with_short_final_piece_first_and_duplicates_ignored() {
        let total_size = 2 * METADATA_PIECE_SIZE + 123;
        let mut assembler =
            MetadataAssembler::new(nz(total_size), nz(total_size)).expect("valid size");
        assert_eq!(assembler.num_pieces(), 3);

        let p0 = vec![0x10; METADATA_PIECE_SIZE];
        let p1 = vec![0x20; METADATA_PIECE_SIZE];
        let p2 = vec![0x30; 123];

        // Final short piece arrives first.
        assert_eq!(
            assembler.insert_piece(2, &p2),
            Ok(AssembleOutcome::InProgress {
                received: 1,
                total: 3,
            })
        );
        // Duplicate of piece 2 must be ignored without advancing received_count.
        assert_eq!(
            assembler.insert_piece(2, &p2),
            Ok(AssembleOutcome::DuplicateIgnored)
        );
        assert_eq!(assembler.received_count(), 1);
        assert!(!assembler.is_complete());

        // Piece 0 arrives second.
        assert_eq!(
            assembler.insert_piece(0, &p0),
            Ok(AssembleOutcome::InProgress {
                received: 2,
                total: 3,
            })
        );
        assert_eq!(
            assembler.insert_piece(0, &p0),
            Ok(AssembleOutcome::DuplicateIgnored)
        );
        assert_eq!(assembler.received_count(), 2);

        // Piece 1 completes assembly in exact piece order 0..=2.
        let expected = [p0.as_slice(), p1.as_slice(), p2.as_slice()].concat();
        assert_eq!(
            assembler.insert_piece(1, &p1),
            Ok(AssembleOutcome::Complete(expected))
        );
        assert!(assembler.is_complete());
        assert_eq!(assembler.received_count(), 3);
        assert_eq!(
            assembler.insert_piece(1, &p1),
            Err(AssemblerError::AlreadyComplete)
        );
    }

    #[test]
    fn rejects_out_of_bounds_piece_and_wrong_length() {
        let total_size = METADATA_PIECE_SIZE + 7;
        let mut assembler =
            MetadataAssembler::new(nz(total_size), nz(total_size)).expect("valid size");

        // Piece index out of range
        assert_eq!(
            assembler.insert_piece(2, &[0u8; 7]),
            Err(AssemblerError::InvalidPiece(WireError::PieceOutOfRange {
                piece: 2,
            }))
        );
        assert_eq!(
            assembler.insert_piece(u32::MAX, &[]),
            Err(AssemblerError::InvalidPiece(WireError::PieceOutOfRange {
                piece: u32::MAX,
            }))
        );

        // Wrong byte length for piece 0 (expects 16_384)
        assert_eq!(
            assembler.insert_piece(0, &[0u8; 16_383]),
            Err(AssemblerError::InvalidPiece(
                WireError::PieceLengthMismatch {
                    expected: 16_384,
                    actual: 16_383,
                }
            ))
        );

        // Wrong byte length for final piece 1 (expects 7)
        assert_eq!(
            assembler.insert_piece(1, &[0u8; 8]),
            Err(AssemblerError::InvalidPiece(
                WireError::PieceLengthMismatch {
                    expected: 7,
                    actual: 8,
                }
            ))
        );
        assert_eq!(assembler.received_count(), 0);
    }

    #[test]
    fn lazy_allocation_only_allocates_received_piece_slots() {
        let four_mib = 4 * 1024 * 1024;
        let mut assembler = MetadataAssembler::new(nz(four_mib), nz(four_mib)).expect("4 MiB fits");
        assert_eq!(assembler.num_pieces(), 256);
        assert_eq!(assembler.pieces.iter().filter(|s| s.is_some()).count(), 0);

        let piece_zero = vec![0x5a; METADATA_PIECE_SIZE];
        assert_eq!(
            assembler.insert_piece(0, &piece_zero),
            Ok(AssembleOutcome::InProgress {
                received: 1,
                total: 256,
            })
        );
        assert_eq!(assembler.pieces.iter().filter(|s| s.is_some()).count(), 1);
        assert_eq!(assembler.pieces.iter().filter(|s| s.is_none()).count(), 255);
    }
}
