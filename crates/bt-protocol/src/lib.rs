#![forbid(unsafe_code)]
//! Pure, zero-I/O `BitTorrent`, DHT, and BEP 52 protocol primitives.

pub mod bencode;
pub mod bep42;
pub mod id;
pub mod infohash;

pub use id::SliceLengthError;
