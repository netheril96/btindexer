use std::num::{NonZeroU32, NonZeroUsize};
use std::time::Duration;

use crate::error::ConfigError;
use crate::proto;

/// Maximum allowed memory allocation per MiB-configured subsystem (1 TiB = 1,048,576 MiB).
pub const MAX_MEMORY_MB: u32 = 1024 * 1024;

/// Minimum allowed torrent metadata payload size limit (16 KiB = 1 piece).
pub const MIN_METADATA_SIZE_BYTES: usize = 16_384;

/// Maximum allowed torrent metadata payload size limit (64 MiB).
pub const MAX_METADATA_SIZE_BYTES: usize = 67_108_864;

/// Default torrent metadata payload size limit (4 MiB).
pub const DEFAULT_METADATA_SIZE_BYTES: usize = 4_194_304;

pub(super) const MIB_BYTES: u64 = 1024 * 1024;

/// Validated logging verbosity level.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LogLevel {
    Error,
    Warn,
    Info,
    Debug,
    Trace,
}

impl LogLevel {
    pub(super) fn from_proto_i32(raw: i32) -> Result<Self, ConfigError> {
        match proto::logging_config::Level::try_from(raw) {
            Ok(proto::logging_config::Level::Error) => Ok(Self::Error),
            Ok(proto::logging_config::Level::Warn) => Ok(Self::Warn),
            Ok(proto::logging_config::Level::Unspecified | proto::logging_config::Level::Info) => {
                Ok(Self::Info)
            }
            Ok(proto::logging_config::Level::Debug) => Ok(Self::Debug),
            Ok(proto::logging_config::Level::Trace) => Ok(Self::Trace),
            Err(_) => Err(ConfigError::InvalidEnumValue {
                field: "logging.level",
                value: raw,
            }),
        }
    }
}

/// Validated non-zero memory budget in MiB (`1..=1_048_576`, i.e., `<= 1 TiB`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct MemorySizeMb(u32);

impl MemorySizeMb {
    /// Constructs a validated memory size in MiB (`1..=MAX_MEMORY_MB`).
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::InvalidIntegerField`] if `mb == 0` or `mb > MAX_MEMORY_MB`.
    pub fn new(mb: u32, field: &'static str) -> Result<Self, ConfigError> {
        if mb == 0 || mb > MAX_MEMORY_MB {
            return Err(ConfigError::InvalidIntegerField {
                field,
                reason: format!("{mb} MiB must be in [1, {MAX_MEMORY_MB}]"),
            });
        }
        let _bytes = u64::from(mb).checked_mul(MIB_BYTES).ok_or_else(|| {
            ConfigError::InvalidIntegerField {
                field,
                reason: format!("{mb} MiB overflows u64 byte count"),
            }
        })?;
        Ok(Self(mb))
    }

    /// Returns the size in MiB.
    #[must_use]
    pub const fn as_mb(self) -> u32 {
        self.0
    }

    /// Returns the exact size in bytes (`u64::from(mb) * 1024 * 1024`).
    #[must_use]
    pub fn as_bytes(self) -> u64 {
        u64::from(self.0) * MIB_BYTES
    }
}

/// Validated torrent metadata payload limit in `[16_384, 67_108_864]` bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct MetadataSizeLimit(NonZeroUsize);

impl MetadataSizeLimit {
    /// Constructs a validated metadata size limit.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::InvalidIntegerField`] if `bytes` is outside `[16_384, 67_108_864]`.
    pub fn new(bytes: usize) -> Result<Self, ConfigError> {
        if !(MIN_METADATA_SIZE_BYTES..=MAX_METADATA_SIZE_BYTES).contains(&bytes) {
            return Err(ConfigError::InvalidIntegerField {
                field: "metainfo.max_metadata_size_bytes",
                reason: format!(
                    "{bytes} must be in [{MIN_METADATA_SIZE_BYTES}, {MAX_METADATA_SIZE_BYTES}]"
                ),
            });
        }
        let nz = NonZeroUsize::new(bytes).ok_or_else(|| ConfigError::InvalidIntegerField {
            field: "metainfo.max_metadata_size_bytes",
            reason: format!(
                "{bytes} must be in [{MIN_METADATA_SIZE_BYTES}, {MAX_METADATA_SIZE_BYTES}]"
            ),
        })?;
        Ok(Self(nz))
    }

    /// Returns the limit in bytes.
    #[must_use]
    pub const fn get(self) -> usize {
        self.0.get()
    }

    /// Returns the validated non-zero limit in bytes.
    #[must_use]
    pub const fn get_nonzero(self) -> NonZeroUsize {
        self.0
    }

    pub(super) fn as_u32(self) -> u32 {
        // Guaranteed <= 67_108_864, which fits comfortably in u32.
        u32::try_from(self.0.get()).unwrap_or(u32::MAX)
    }
}

/// Strictly positive finite `f64` (`v.is_finite() && v > 0.0`).
#[derive(Debug, Clone, Copy)]
pub struct PositiveF64(f64);

impl PositiveF64 {
    /// Constructs a [`PositiveF64`], rejecting non-finite, zero, or negative values.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::InvalidFloatField`] if `value` is not finite or `<= 0.0`.
    pub fn new(value: f64, field: &'static str) -> Result<Self, ConfigError> {
        if !value.is_finite() || value <= 0.0 {
            return Err(ConfigError::InvalidFloatField {
                field,
                reason: format!("{value} must be finite and > 0.0"),
            });
        }
        Ok(Self(value))
    }

    /// Returns the inner finite positive `f64`.
    #[must_use]
    pub const fn get(self) -> f64 {
        self.0
    }
}

impl PartialEq for PositiveF64 {
    fn eq(&self, other: &Self) -> bool {
        // NaN and -0.0/+0.0 are excluded by construction.
        self.0.to_bits() == other.0.to_bits()
    }
}

impl Eq for PositiveF64 {}

/// Finite backoff multiplier `>= 1.0`.
#[derive(Debug, Clone, Copy)]
pub struct BackoffMultiplier(f64);

impl BackoffMultiplier {
    /// Constructs a [`BackoffMultiplier`], rejecting non-finite values or values `< 1.0`.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::InvalidFloatField`] if `value` is not finite or `< 1.0`.
    pub fn new(value: f64, field: &'static str) -> Result<Self, ConfigError> {
        if !value.is_finite() || value < 1.0 {
            return Err(ConfigError::InvalidFloatField {
                field,
                reason: format!("{value} must be finite and >= 1.0"),
            });
        }
        Ok(Self(value))
    }

    /// Returns the inner finite `f64 >= 1.0`.
    #[must_use]
    pub const fn get(self) -> f64 {
        self.0
    }
}

impl PartialEq for BackoffMultiplier {
    fn eq(&self, other: &Self) -> bool {
        self.0.to_bits() == other.0.to_bits()
    }
}

impl Eq for BackoffMultiplier {}

/// Validated token-bucket rate limiter parameters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RateLimit {
    rps: PositiveF64,
    burst: NonZeroU32,
}

impl RateLimit {
    /// Constructs a [`RateLimit`] from validated `rps` and `burst`.
    #[must_use]
    pub const fn new(rps: PositiveF64, burst: NonZeroU32) -> Self {
        Self { rps, burst }
    }

    /// Returns requests per second.
    #[must_use]
    pub const fn rps(&self) -> PositiveF64 {
        self.rps
    }

    /// Returns token bucket burst capacity.
    #[must_use]
    pub const fn burst(&self) -> NonZeroU32 {
        self.burst
    }
}

/// Validated exponential backoff policy (`0 < initial_delay <= max_delay`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BackoffPolicy {
    initial_delay: Duration,
    max_delay: Duration,
    multiplier: BackoffMultiplier,
    max_retries: NonZeroU32,
}

impl BackoffPolicy {
    /// Constructs a [`BackoffPolicy`], enforcing `initial_delay > 0` and `initial_delay <= max_delay`.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::InvalidConstraint`] if `initial_delay` is zero or exceeds `max_delay`.
    pub fn new(
        initial_delay: Duration,
        max_delay: Duration,
        multiplier: BackoffMultiplier,
        max_retries: NonZeroU32,
    ) -> Result<Self, ConfigError> {
        if initial_delay.is_zero() {
            return Err(ConfigError::InvalidConstraint(
                "crawler.failed_hash_backoff.initial_delay_secs must be > 0".to_owned(),
            ));
        }
        if max_delay < initial_delay {
            return Err(ConfigError::InvalidConstraint(format!(
                "crawler.failed_hash_backoff.max_delay_secs ({}s) must be >= initial_delay_secs ({}s)",
                max_delay.as_secs(),
                initial_delay.as_secs()
            )));
        }
        Ok(Self {
            initial_delay,
            max_delay,
            multiplier,
            max_retries,
        })
    }

    /// Returns the initial retry delay.
    #[must_use]
    pub const fn initial_delay(&self) -> Duration {
        self.initial_delay
    }

    /// Returns the capped maximum retry delay.
    #[must_use]
    pub const fn max_delay(&self) -> Duration {
        self.max_delay
    }

    /// Returns the exponential multiplier (`>= 1.0`).
    #[must_use]
    pub const fn multiplier(&self) -> BackoffMultiplier {
        self.multiplier
    }

    /// Returns the maximum retry count.
    #[must_use]
    pub const fn max_retries(&self) -> NonZeroU32 {
        self.max_retries
    }
}

/// Reason a torrent failed admission-policy evaluation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdmissionRejection {
    /// Torrent sets BEP 27 `private = 1` while `allow_private` is `false`.
    Private,
    /// Trimmed display name has fewer Unicode scalar values than `min_name_length`.
    NameTooShort,
    /// Total byte size is strictly below `min_total_size_bytes`.
    TotalSizeTooSmall,
}

/// Deterministic admission-policy evaluation result for a torrent candidate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdmissionDecision {
    /// Torrent satisfies all configured admission rules.
    Admit,
    /// Torrent violated an admission rule.
    Reject(AdmissionRejection),
}

#[derive(Clone, Copy)]
pub(super) struct RateLimitDefaults {
    pub rps: f64,
    pub burst: u32,
    pub rps_field: &'static str,
    pub burst_field: &'static str,
}

pub(super) fn resolve_rate_limit(
    raw: Option<&proto::RateLimitConfig>,
    defaults: RateLimitDefaults,
) -> Result<RateLimit, ConfigError> {
    let rps = PositiveF64::new(
        raw.and_then(|r| r.rps).unwrap_or(defaults.rps),
        defaults.rps_field,
    )?;
    let burst = nonzero_u32(
        raw.and_then(|r| r.burst).unwrap_or(defaults.burst),
        defaults.burst_field,
    )?;
    Ok(RateLimit::new(rps, burst))
}

#[derive(Clone, Copy)]
pub(super) struct BoundedUsizeSpec {
    pub default: u32,
    pub min: usize,
    pub max: usize,
    pub field: &'static str,
}

pub(super) fn bounded_opt_nonzero_usize(
    raw: Option<u32>,
    spec: BoundedUsizeSpec,
) -> Result<NonZeroUsize, ConfigError> {
    bounded_nonzero_usize(raw.unwrap_or(spec.default), spec.min, spec.max, spec.field)
}

pub(super) fn bounded_u32_range(
    value: u32,
    min: u32,
    max: u32,
    field: &'static str,
) -> Result<u32, ConfigError> {
    if !(min..=max).contains(&value) {
        return Err(ConfigError::InvalidIntegerField {
            field,
            reason: format!("{value} must be in [{min}, {max}]"),
        });
    }
    Ok(value)
}

fn bounded_nonzero_usize(
    raw: u32,
    min: usize,
    max: usize,
    field: &'static str,
) -> Result<NonZeroUsize, ConfigError> {
    let nz = nonzero_usize_from_u32(raw, field)?;
    if !(min..=max).contains(&nz.get()) {
        return Err(ConfigError::InvalidIntegerField {
            field,
            reason: format!("{} must be in [{min}, {max}]", nz.get()),
        });
    }
    Ok(nz)
}

pub(super) fn nonzero_u32(value: u32, field: &'static str) -> Result<NonZeroU32, ConfigError> {
    NonZeroU32::new(value).ok_or_else(|| ConfigError::InvalidIntegerField {
        field,
        reason: "must be > 0".to_owned(),
    })
}

pub(super) fn nonzero_usize_from_u32(
    value: u32,
    field: &'static str,
) -> Result<NonZeroUsize, ConfigError> {
    let as_usize = usize::try_from(value).map_err(|_| ConfigError::InvalidIntegerField {
        field,
        reason: format!("{value} does not fit in usize"),
    })?;
    NonZeroUsize::new(as_usize).ok_or_else(|| ConfigError::InvalidIntegerField {
        field,
        reason: "must be > 0".to_owned(),
    })
}

pub(super) fn duration_from_nonzero_secs(
    secs: u32,
    field: &'static str,
) -> Result<Duration, ConfigError> {
    let nz = nonzero_u32(secs, field)?;
    Ok(Duration::from_secs(u64::from(nz.get())))
}

pub(super) fn duration_from_nonzero_millis(
    millis: u32,
    field: &'static str,
) -> Result<Duration, ConfigError> {
    let nz = nonzero_u32(millis, field)?;
    Ok(Duration::from_millis(u64::from(nz.get())))
}
