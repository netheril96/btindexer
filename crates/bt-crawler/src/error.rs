//! Error types for `bt-crawler` startup validation and pipeline bounds.

/// Structured error returned when starting or validating the DHT crawler.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum CrawlerError {
    /// No local DHT virtual nodes are configured or active.
    #[error("crawler requires at least one active DHT virtual node")]
    NoVirtualNodes,

    /// Configured stage concurrency exceeds Tokio's semaphore permit bound.
    #[error("invalid concurrency for `{stage}`: requested {requested}, max {max}")]
    InvalidConcurrency {
        /// Name of the pipeline stage whose concurrency failed validation.
        stage: &'static str,
        /// Requested concurrency limit.
        requested: usize,
        /// Maximum supported concurrency limit.
        max: usize,
    },

    /// Configured channel capacity exceeds the maximum allowed bound.
    #[error("invalid channel capacity: requested {requested}, max {max}")]
    InvalidChannelCapacity {
        /// Requested bounded channel capacity.
        requested: usize,
        /// Maximum supported bounded channel capacity.
        max: usize,
    },
}
