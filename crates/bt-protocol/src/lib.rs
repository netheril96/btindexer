#![forbid(unsafe_code)]
//! Pure, zero-I/O `BitTorrent`, DHT, and BEP 52 protocol primitives.

pub mod bencode;
pub mod bep42;
pub mod id;
pub mod infohash;
pub mod krpc;

pub use id::SliceLengthError;
