#![forbid(unsafe_code)]
//! Async bounded-channel `BitTorrent` DHT crawling pipeline primitives.

pub mod batcher;
pub mod error;
pub mod filter;
pub mod ticket;

pub use batcher::{next_batch, next_batch_until_shutdown};
pub use error::CrawlerError;
pub use filter::{FilterOutcome, FilterRejectReason, evaluate_filter};
pub use ticket::InFlightTicket;
