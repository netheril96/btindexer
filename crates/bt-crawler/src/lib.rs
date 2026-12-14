#![forbid(unsafe_code)]
//! Async bounded-channel `BitTorrent` DHT crawling pipeline primitives.

pub mod batcher;
pub mod error;
pub mod filter;
pub mod metrics;
pub mod pipeline;
pub mod ticket;
pub mod traits;

pub use batcher::{next_batch, next_batch_until_shutdown};
pub use error::CrawlerError;
pub use filter::{FilterOutcome, FilterRejectReason, evaluate_filter};
pub use metrics::{CrawlerMetrics, CrawlerMetricsSnapshot};
pub use pipeline::{
    Crawler, CrawlerHandle, CrawlerShutdownReport, DEFAULT_SHUTDOWN_DRAIN_TIMEOUT,
    MAX_CHANNEL_CAPACITY, PassiveInputs,
};
pub use ticket::InFlightTicket;
pub use traits::{
    Clock, CrawlerDht, CrawlerFetcher, CrawlerStore, LiveCrawlerDht, LiveCrawlerFetcher,
    LiveCrawlerStore, SystemClock,
};
