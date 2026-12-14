//! Command-line argument definition, algebraic execution plan, and cross-validation.

use std::num::{NonZeroU16, NonZeroU32, NonZeroUsize};
use std::path::PathBuf;

use bt_protocol::infohash::InfoHashV1;
use clap::{Parser, ValueEnum};
use serde::{Deserialize, Serialize};

use crate::error::ImportError;
use crate::partitioned::CopyBuckets;

/// Default PostgreSQL heap page chunk size (`512` pages ≈ 4 MiB).
pub const DEFAULT_PAGE_CHUNK_SIZE: NonZeroU32 = NonZeroU32::new(512).unwrap();

/// Maximum allowed PostgreSQL heap page chunk size (`65_536` pages).
pub const MAX_PAGE_CHUNK_SIZE: u32 = 65_536;

/// Default sub-batch size when hydrating `torrent_files` and `torrents_torrent_sources`.
pub const DEFAULT_FILES_SUB_BATCH_SIZE: NonZeroUsize = NonZeroUsize::new(2_000).unwrap();

/// Maximum allowed sub-batch size for `ANY($1::bytea[])` queries (`10_000`).
pub const MAX_FILES_SUB_BATCH_SIZE: usize = 10_000;

/// Default page size for `keyset` (`info_hash > $1`) pagination.
pub const DEFAULT_KEYSET_PAGE_SIZE: NonZeroUsize = NonZeroUsize::new(2_000).unwrap();

/// Maximum allowed page size for `keyset` pagination (`50_000`).
pub const MAX_KEYSET_PAGE_SIZE: usize = 50_000;

/// Requested PostgreSQL scan strategy from CLI flags.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum StrategyArg {
    /// Use `ctid` physical page chunks on PostgreSQL >= 14, or fall back to `keyset` on older versions.
    Auto,
    /// Force `ctid` physical heap page scanning (requires PostgreSQL >= 14).
    Ctid,
    /// Force deterministic `info_hash` keyset pagination.
    Keyset,
    /// Sequential `COPY (FORMAT binary)` scan partitioned into hash-prefix spill buckets on disk.
    CopyPartitioned,
}

/// Output format for the final import summary report.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReportFormat {
    /// Human-readable plain text report.
    Text,
    /// Structured JSON object report.
    Json,
}

/// Import torrents, files, and source metadata from a bitmagnet PostgreSQL database into `btindexer`.
#[derive(Debug, Clone, PartialEq, Eq, Parser)]
#[command(name = "btindexer-import-bitmagnet", version, about)]
#[allow(clippy::struct_excessive_bools)]
pub struct Cli {
    /// Path to a `btindexer` `.textproto` configuration file (defaults to auto-tuned defaults).
    #[arg(long, value_name = "PATH")]
    pub config: Option<PathBuf>,

    /// PostgreSQL connection DSN (`postgres://...` or libpq key-value string).
    #[arg(long, value_name = "DSN")]
    pub dsn: Option<String>,

    /// PostgreSQL server hostname.
    #[arg(long, value_name = "HOST")]
    pub pg_host: Option<String>,

    /// PostgreSQL server TCP port (`1..=65535`).
    #[arg(long, value_name = "PORT")]
    pub pg_port: Option<NonZeroU16>,

    /// PostgreSQL database name (bitmagnet convention: `POSTGRES_NAME`, default `bitmagnet`).
    #[arg(long, value_name = "NAME")]
    pub pg_name: Option<String>,

    /// PostgreSQL username (default `postgres`).
    #[arg(long, value_name = "USER")]
    pub pg_user: Option<String>,

    /// PostgreSQL SSL mode (`disable`, `prefer`, `require`, `verify-full`).
    #[arg(long, value_name = "MODE")]
    pub pg_ssl_mode: Option<String>,

    /// Path to PEM root CA certificate for PostgreSQL TLS verification.
    #[arg(long, value_name = "PATH")]
    pub pg_ssl_root_cert: Option<PathBuf>,

    /// PostgreSQL scan strategy (`auto`, `ctid`, `keyset`, or `copy-partitioned`).
    #[arg(long, value_enum, default_value_t = StrategyArg::Auto)]
    pub strategy: StrategyArg,

    /// Number of hash-prefix spill buckets for `--strategy copy-partitioned` (power of two in `1..=256`, default `32`).
    #[arg(long, value_name = "BUCKETS")]
    pub copy_buckets: Option<u16>,

    /// Parent directory for temporary spill/spool files (defaults to `<data_dir>/.btindexer-import-tmp`).
    #[arg(long, value_name = "PATH")]
    pub temp_dir: Option<PathBuf>,

    /// Defer Fjall derived-index writes until finalization by spooling sequentially to disk (`bt-store` bulk mode).
    #[arg(long)]
    pub defer_derived: bool,

    /// Resume a `ctid` scan from this 0-based physical heap page (`< 4294967295`).
    #[arg(long, value_name = "PAGE")]
    pub resume_from_page: Option<u32>,

    /// Resume a `keyset` scan strictly after this 40-hex v1 info-hash.
    #[arg(long, value_name = "HEX")]
    pub resume_from_hash: Option<String>,

    /// Number of physical PostgreSQL heap pages scanned per `ctid` chunk (`1..=65536`).
    #[arg(long, default_value_t = DEFAULT_PAGE_CHUNK_SIZE, value_name = "PAGES")]
    pub page_chunk_size: NonZeroU32,

    /// Number of info-hashes per `torrent_files` / `torrents_torrent_sources` sub-batch (`1..=10000`).
    #[arg(long, default_value_t = DEFAULT_FILES_SUB_BATCH_SIZE, value_name = "COUNT")]
    pub files_sub_batch_size: NonZeroUsize,

    /// Number of torrent rows fetched per `keyset` query (`1..=50000`).
    #[arg(long, default_value_t = DEFAULT_KEYSET_PAGE_SIZE, value_name = "COUNT")]
    pub keyset_page_size: NonZeroUsize,

    /// Target `TorrentStore` persistence batch size (defaults to `storage.sqlite.persist_batch_size`).
    #[arg(long, value_name = "COUNT")]
    pub batch_size: Option<NonZeroUsize>,

    /// Import `files_status = 'no_info'` rows as `StoredFilesLayout::Unknown` instead of skipping.
    #[arg(long)]
    pub include_no_info: bool,

    /// Bypass admission policy filters (`allow_private`, `min_name_length`, `min_total_size_bytes`).
    #[arg(long)]
    pub no_filter: bool,

    /// Skip querying `torrents_torrent_sources` (uses `torrents.created_at` and `0` peers).
    #[arg(long)]
    pub skip_sources: bool,

    /// Validate, transform, and count rows without opening or writing `TorrentStore`.
    #[arg(long)]
    pub dry_run: bool,

    /// Stop after scanning at most this many source rows from PostgreSQL (`>= 1`).
    #[arg(long, value_name = "COUNT")]
    pub limit: Option<NonZeroUsize>,

    /// Output format for the final import report (`text` or `json`).
    #[arg(long, value_enum, default_value_t = ReportFormat::Text)]
    pub format: ReportFormat,
}

/// Validated, contradiction-free strategy intent derived from CLI flags.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RequestedStrategy {
    /// Automatic selection based on PostgreSQL server version and resume cursor.
    Auto {
        /// Optional starting heap page (`ctid` only).
        resume_page: Option<u32>,
        /// Optional exclusive lower-bound v1 info-hash (`keyset` only).
        resume_hash: Option<InfoHashV1>,
    },
    /// Explicit `ctid` heap page range scan starting at `start_page`.
    Ctid {
        /// Starting physical heap page (`< u32::MAX`).
        start_page: u32,
    },
    /// Explicit deterministic `info_hash` keyset scan.
    Keyset {
        /// Optional exclusive lower-bound v1 info-hash.
        resume_after: Option<InfoHashV1>,
    },
    /// Sequential `COPY (FORMAT binary)` scan partitioned into `buckets` disk buckets.
    CopyPartitioned {
        /// Optional exclusive lower-bound v1 info-hash.
        resume_after: Option<InfoHashV1>,
        /// Power-of-two bucket count in `1..=256`.
        buckets: CopyBuckets,
    },
}

/// Concrete scan execution plan resolved once server capabilities are known.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExecutionPlan {
    /// Sequential physical heap page scan (`WHERE ctid >= ... AND ctid < ...`).
    Ctid {
        /// Starting 0-based heap page (`< u32::MAX`).
        start_page: u32,
        /// Number of heap pages per chunk.
        page_chunk_size: NonZeroU32,
        /// Sub-batch slice size for `torrent_files` / `torrents_torrent_sources`.
        files_sub_batch_size: NonZeroUsize,
    },
    /// Deterministic `WHERE info_hash > $1 ORDER BY info_hash LIMIT $2` keyset scan.
    Keyset {
        /// Exclusive lower-bound v1 info-hash (`None` on initial scan).
        resume_after: Option<InfoHashV1>,
        /// Number of rows fetched per `torrents` page.
        page_size: NonZeroUsize,
        /// Sub-batch slice size for `torrent_files` / `torrents_torrent_sources`.
        files_sub_batch_size: NonZeroUsize,
    },
    /// Sequential `COPY (FORMAT binary)` scan partitioned into `buckets` disk buckets.
    CopyPartitioned {
        /// Exclusive lower-bound v1 info-hash (`None` on initial scan).
        resume_after: Option<InfoHashV1>,
        /// Power-of-two bucket count in `1..=256`.
        buckets: CopyBuckets,
    },
}

/// Cross-validated CLI arguments guaranteed free of contradictory flags and invalid bounds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValidatedCli {
    cli: Cli,
    requested_strategy: RequestedStrategy,
}

impl ValidatedCli {
    /// Returns the validated underlying CLI configuration.
    #[must_use]
    pub const fn cli(&self) -> &Cli {
        &self.cli
    }

    /// Returns the validated algebraic strategy intent.
    #[must_use]
    pub const fn requested_strategy(&self) -> RequestedStrategy {
        self.requested_strategy
    }

    /// Consumes this wrapper and returns the validated `(Cli, RequestedStrategy)`.
    #[must_use]
    pub fn into_parts(self) -> (Cli, RequestedStrategy) {
        (self.cli, self.requested_strategy)
    }
}

/// Checks whether any individual PostgreSQL connection flag (`--pg-host`, `--pg-port`,
/// `--pg-name`, `--pg-user`) is set alongside `--dsn`.
pub(crate) fn has_individual_pg_cli_flags(cli: &Cli) -> bool {
    cli.pg_host.is_some() || cli.pg_port.is_some() || cli.pg_name.is_some() || cli.pg_user.is_some()
}

impl Cli {
    /// Cross-validates all CLI flags and strategy/cursor invariants ("parse, don't validate").
    ///
    /// # Errors
    ///
    /// Returns [`ImportError::Usage`] or [`ImportError::InvalidResumeHash`] if any flags
    /// contradict each other or exceed allowed bounds.
    pub fn validate(self) -> Result<ValidatedCli, ImportError> {
        if self.resume_from_page.is_some() && self.resume_from_hash.is_some() {
            return Err(ImportError::Usage(
                "--resume-from-page cannot be combined with --resume-from-hash".to_owned(),
            ));
        }

        if let Some(page) = self.resume_from_page
            && page == u32::MAX
        {
            return Err(ImportError::Usage(format!(
                "--resume-from-page must be strictly less than {} (PostgreSQL InvalidBlockNumber)",
                u32::MAX
            )));
        }

        if self.resume_from_page.is_some() && self.strategy == StrategyArg::Keyset {
            return Err(ImportError::Usage(
                "--resume-from-page cannot be combined with --strategy keyset".to_owned(),
            ));
        }

        if self.resume_from_page.is_some() && self.strategy == StrategyArg::CopyPartitioned {
            return Err(ImportError::Usage(
                "--resume-from-page cannot be combined with --strategy copy-partitioned".to_owned(),
            ));
        }

        if self.copy_buckets.is_some() && self.strategy != StrategyArg::CopyPartitioned {
            return Err(ImportError::Usage(
                "--copy-buckets can only be used with --strategy copy-partitioned".to_owned(),
            ));
        }

        if self.temp_dir.is_some()
            && self.strategy != StrategyArg::CopyPartitioned
            && !self.defer_derived
        {
            return Err(ImportError::Usage(
                "--temp-dir can only be used with --strategy copy-partitioned or --defer-derived"
                    .to_owned(),
            ));
        }

        if self.defer_derived && self.dry_run {
            return Err(ImportError::Usage(
                "--defer-derived cannot be combined with --dry-run".to_owned(),
            ));
        }

        let copy_buckets = match self.copy_buckets {
            Some(raw) => CopyBuckets::new(raw)?,
            None => CopyBuckets::default(),
        };

        if self.resume_from_hash.is_some() && self.strategy == StrategyArg::Ctid {
            return Err(ImportError::Usage(
                "--resume-from-hash cannot be combined with --strategy ctid".to_owned(),
            ));
        }

        if self.dsn.is_some() && has_individual_pg_cli_flags(&self) {
            return Err(ImportError::Usage(
                "--dsn cannot be combined with --pg-host, --pg-port, --pg-name, or --pg-user"
                    .to_owned(),
            ));
        }

        if self.page_chunk_size.get() > MAX_PAGE_CHUNK_SIZE {
            return Err(ImportError::Usage(format!(
                "--page-chunk-size {} exceeds maximum {MAX_PAGE_CHUNK_SIZE}",
                self.page_chunk_size
            )));
        }

        if self.files_sub_batch_size.get() > MAX_FILES_SUB_BATCH_SIZE {
            return Err(ImportError::Usage(format!(
                "--files-sub-batch-size {} exceeds maximum {MAX_FILES_SUB_BATCH_SIZE}",
                self.files_sub_batch_size
            )));
        }

        if self.keyset_page_size.get() > MAX_KEYSET_PAGE_SIZE {
            return Err(ImportError::Usage(format!(
                "--keyset-page-size {} exceeds maximum {MAX_KEYSET_PAGE_SIZE}",
                self.keyset_page_size
            )));
        }

        let resume_hash = self
            .resume_from_hash
            .as_deref()
            .map(str::parse::<InfoHashV1>)
            .transpose()?;

        let requested_strategy = match self.strategy {
            StrategyArg::Auto => RequestedStrategy::Auto {
                resume_page: self.resume_from_page,
                resume_hash,
            },
            StrategyArg::Ctid => RequestedStrategy::Ctid {
                start_page: self.resume_from_page.unwrap_or(0),
            },
            StrategyArg::Keyset => RequestedStrategy::Keyset {
                resume_after: resume_hash,
            },
            StrategyArg::CopyPartitioned => RequestedStrategy::CopyPartitioned {
                resume_after: resume_hash,
                buckets: copy_buckets,
            },
        };

        Ok(ValidatedCli {
            cli: self,
            requested_strategy,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(args: &[&str]) -> Result<Cli, clap::Error> {
        let mut cmd_args = vec!["btindexer-import-bitmagnet"];
        cmd_args.extend_from_slice(args);
        Cli::try_parse_from(cmd_args)
    }

    #[test]
    fn defaults_match_plan_specification() {
        let cli = parse(&[]).expect("default flags parse");
        assert_eq!(cli.config, None);
        assert_eq!(cli.dsn, None);
        assert_eq!(cli.pg_host, None);
        assert_eq!(cli.pg_port, None);
        assert_eq!(cli.pg_name, None);
        assert_eq!(cli.pg_user, None);
        assert_eq!(cli.pg_ssl_mode, None);
        assert_eq!(cli.pg_ssl_root_cert, None);
        assert_eq!(cli.strategy, StrategyArg::Auto);
        assert_eq!(cli.copy_buckets, None);
        assert_eq!(cli.temp_dir, None);
        assert!(!cli.defer_derived);
        assert_eq!(cli.resume_from_page, None);
        assert_eq!(cli.resume_from_hash, None);
        assert_eq!(cli.page_chunk_size.get(), 512);
        assert_eq!(cli.files_sub_batch_size.get(), 2_000);
        assert_eq!(cli.keyset_page_size.get(), 2_000);
        assert_eq!(cli.batch_size, None);
        assert!(!cli.include_no_info);
        assert!(!cli.no_filter);
        assert!(!cli.skip_sources);
        assert!(!cli.dry_run);
        assert_eq!(cli.limit, None);
        assert_eq!(cli.format, ReportFormat::Text);

        let validated = cli.validate().expect("default cli validates");
        assert_eq!(
            validated.requested_strategy(),
            RequestedStrategy::Auto {
                resume_page: None,
                resume_hash: None,
            }
        );
    }

    #[test]
    fn rejects_resume_page_and_resume_hash_together() {
        let err = parse(&[
            "--resume-from-page",
            "10",
            "--resume-from-hash",
            "0123456789abcdef0123456789abcdef01234567",
        ])
        .unwrap()
        .validate()
        .unwrap_err();
        assert_eq!(err.exit_code_u8(), 2);
        assert!(matches!(err, ImportError::Usage(_)));
    }

    #[test]
    fn rejects_resume_page_with_keyset_and_resume_hash_with_ctid() {
        let err_page_keyset = parse(&["--strategy", "keyset", "--resume-from-page", "5"])
            .unwrap()
            .validate()
            .unwrap_err();
        assert_eq!(err_page_keyset.exit_code_u8(), 2);

        let err_hash_ctid = parse(&[
            "--strategy",
            "ctid",
            "--resume-from-hash",
            "0123456789abcdef0123456789abcdef01234567",
        ])
        .unwrap()
        .validate()
        .unwrap_err();
        assert_eq!(err_hash_ctid.exit_code_u8(), 2);
    }

    #[test]
    fn rejects_resume_from_page_u32_max_but_accepts_u32_max_minus_1() {
        let max_str = u32::MAX.to_string();
        let err = parse(&["--resume-from-page", &max_str])
            .unwrap()
            .validate()
            .unwrap_err();
        assert_eq!(err.exit_code_u8(), 2);
        assert!(matches!(err, ImportError::Usage(_)));

        let max_minus_1 = (u32::MAX - 1).to_string();
        let ok = parse(&["--strategy", "ctid", "--resume-from-page", &max_minus_1])
            .unwrap()
            .validate()
            .expect("u32::MAX - 1 is valid");
        assert_eq!(
            ok.requested_strategy(),
            RequestedStrategy::Ctid {
                start_page: u32::MAX - 1
            }
        );
    }

    #[test]
    fn rejects_dsn_combined_with_individual_connection_flags() {
        for flag in ["--pg-host", "--pg-port", "--pg-name", "--pg-user"] {
            let val = if flag == "--pg-port" { "5432" } else { "val" };
            let err = parse(&["--dsn", "postgres://localhost/bitmagnet", flag, val])
                .unwrap()
                .validate()
                .unwrap_err();
            assert_eq!(err.exit_code_u8(), 2, "failed for {flag}");
            assert!(matches!(err, ImportError::Usage(_)));
        }

        // SSL flags alongside --dsn are explicitly permitted.
        let ok = parse(&[
            "--dsn",
            "postgres://localhost/bitmagnet",
            "--pg-ssl-mode",
            "verify-full",
            "--pg-ssl-root-cert",
            "/tmp/ca.pem",
        ])
        .unwrap()
        .validate();
        assert!(ok.is_ok());
    }

    #[test]
    fn rejects_zero_values_for_nonzero_flags() {
        for args in [
            ["--pg-port", "0"],
            ["--page-chunk-size", "0"],
            ["--files-sub-batch-size", "0"],
            ["--keyset-page-size", "0"],
            ["--batch-size", "0"],
            ["--limit", "0"],
        ] {
            let err = parse(&args).expect_err("zero value must fail clap parsing");
            assert_eq!(err.exit_code(), 2, "expected exit code 2 for {args:?}");
        }
    }

    #[test]
    fn rejects_oversized_chunk_sub_batch_and_keyset_bounds() {
        let too_big_chunk = (MAX_PAGE_CHUNK_SIZE + 1).to_string();
        assert_eq!(
            parse(&["--page-chunk-size", &too_big_chunk])
                .unwrap()
                .validate()
                .unwrap_err()
                .exit_code_u8(),
            2
        );

        let max_chunk = MAX_PAGE_CHUNK_SIZE.to_string();
        assert!(
            parse(&["--page-chunk-size", &max_chunk])
                .unwrap()
                .validate()
                .is_ok()
        );

        let too_big_sub = (MAX_FILES_SUB_BATCH_SIZE + 1).to_string();
        assert_eq!(
            parse(&["--files-sub-batch-size", &too_big_sub])
                .unwrap()
                .validate()
                .unwrap_err()
                .exit_code_u8(),
            2
        );

        let too_big_keyset = (MAX_KEYSET_PAGE_SIZE + 1).to_string();
        assert_eq!(
            parse(&["--keyset-page-size", &too_big_keyset])
                .unwrap()
                .validate()
                .unwrap_err()
                .exit_code_u8(),
            2
        );
    }

    #[test]
    fn rejects_invalid_resume_hash_and_accepts_valid_case_insensitive_hex() {
        let short = parse(&["--resume-from-hash", "deadbeef"])
            .unwrap()
            .validate()
            .unwrap_err();
        assert_eq!(short.exit_code_u8(), 2);
        assert!(matches!(short, ImportError::InvalidResumeHash(_)));

        let bad_hex = parse(&[
            "--resume-from-hash",
            "zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz",
        ])
        .unwrap()
        .validate()
        .unwrap_err();
        assert_eq!(bad_hex.exit_code_u8(), 2);
        assert!(matches!(bad_hex, ImportError::InvalidResumeHash(_)));

        let valid = parse(&[
            "--strategy",
            "keyset",
            "--resume-from-hash",
            "0123456789ABCDEF0123456789abcdef01234567",
        ])
        .unwrap()
        .validate()
        .expect("valid 40-hex hash");
        assert!(matches!(
            valid.requested_strategy(),
            RequestedStrategy::Keyset {
                resume_after: Some(_)
            }
        ));
    }

    #[test]
    fn copy_partitioned_and_defer_derived_validation_matrix() {
        let valid_hash = "0123456789abcdef0123456789abcdef01234567";

        // Invalid combinations all exit 2 (Usage).
        let invalid_cases: &[&[&str]] = &[
            &["--strategy", "copy-partitioned", "--copy-buckets", "0"],
            &["--strategy", "copy-partitioned", "--copy-buckets", "3"],
            &["--strategy", "copy-partitioned", "--copy-buckets", "17"],
            &["--strategy", "copy-partitioned", "--copy-buckets", "512"],
            &["--copy-buckets", "32"],
            &["--strategy", "keyset", "--copy-buckets", "32"],
            &["--strategy", "ctid", "--copy-buckets", "32"],
            &["--strategy", "copy-partitioned", "--resume-from-page", "10"],
            &["--temp-dir", "/tmp"],
            &["--strategy", "keyset", "--temp-dir", "/tmp"],
            &["--defer-derived", "--dry-run"],
        ];
        for args in invalid_cases {
            let err = parse(args).unwrap().validate().unwrap_err();
            assert_eq!(err.exit_code_u8(), 2, "expected exit 2 for {args:?}");
            assert!(matches!(err, ImportError::Usage(_)));
        }

        // Valid copy-partitioned with default buckets and resume-from-hash.
        let cp_default = parse(&[
            "--strategy",
            "copy-partitioned",
            "--resume-from-hash",
            valid_hash,
        ])
        .unwrap()
        .validate()
        .expect("copy-partitioned defaults validate");
        assert_eq!(
            cp_default.requested_strategy(),
            RequestedStrategy::CopyPartitioned {
                resume_after: Some(valid_hash.parse().unwrap()),
                buckets: CopyBuckets::new(32).unwrap(),
            }
        );

        // Valid copy-partitioned with custom buckets + temp-dir + defer-derived.
        let cp_custom = parse(&[
            "--strategy",
            "copy-partitioned",
            "--copy-buckets",
            "64",
            "--temp-dir",
            "/var/tmp/import",
            "--defer-derived",
        ])
        .unwrap()
        .validate()
        .expect("copy-partitioned custom validates");
        assert_eq!(
            cp_custom.requested_strategy(),
            RequestedStrategy::CopyPartitioned {
                resume_after: None,
                buckets: CopyBuckets::new(64).unwrap(),
            }
        );
        assert!(cp_custom.cli().defer_derived);

        // Valid --temp-dir paired with --defer-derived on keyset strategy.
        let keyset_defer = parse(&[
            "--strategy",
            "keyset",
            "--defer-derived",
            "--temp-dir",
            "/var/tmp/import",
        ])
        .unwrap()
        .validate()
        .expect("keyset + defer-derived + temp-dir validates");
        assert!(keyset_defer.cli().defer_derived);
    }
}
