//! `clap` CLI definition and strict 40/64-hex info-hash parser.

use std::num::NonZeroUsize;
use std::path::PathBuf;

use bt_protocol::infohash::{InfoHashV1, InfoHashV2};
use bt_search::SearchMode;
use clap::{Parser, Subcommand, ValueEnum};

use crate::error::ParseHashError;

/// `BitTorrent` DHT metadata indexer daemon and UDS/offline query CLI.
#[derive(Debug, Clone, PartialEq, Eq, Parser)]
#[command(version, about)]
pub struct Cli {
    /// Path to a `.textproto` configuration file (defaults to hardware auto-tuned defaults).
    #[arg(long, global = true, value_name = "PATH")]
    pub config: Option<PathBuf>,

    /// Subcommand to execute.
    #[command(subcommand)]
    pub command: Command,
}

const SEARCH_AFTER_HELP: &str = r#"Search modes:
  --mode stream  Unranked streaming match over the Tantivy search index (default).
  --mode ranked  BM25-ranked top-K over the Tantivy index (name field boosted).
  --mode linear  Case-insensitive literal substring scan directly over metadata.db.

Query syntax:
  Matching:    Indexed modes (`stream`, `ranked`) normalize Unicode (NFKC_Casefold),
               fold Traditional/Simplified Han, strip Latin diacritics, and tokenize
               scripts (with bigrams for unspaced CJK/Hangul/SE Asian runs). Punctuation
               terms (e.g. "---") or exact literal substrings inside words require
               `--mode linear`.
               Linear mode performs case-insensitive literal substring matching across
               torrent name and stored file paths (no regex or wildcards).
  Terms:       Whitespace separates terms with implicit AND.
  Operators:   Uppercase AND, OR, NOT and (...) grouping.
               Precedence: (...) > name:/files: > ^weight > NOT > AND / space > OR.
               Lowercase and, or, not are matched as literal terms.
  Fields:      name:<expr> and files:<expr> restrict matching to torrent name or file paths
               (e.g. name:ubuntu, files:(mkv OR mp4)). Other colons (e.g. re:zero) and
               uppercase NAME:/FILES: remain literal terms.
  Proximity:   NEAR@N(t1 t2 ...) matches ordered/sloppy terms within slop N in 0..=20
               in indexed modes (`stream`, `ranked`); rejected in `--mode linear`.
  Threshold:   ANY@N(c1 c2 ...) requires at least N of the clauses to match (1 <= N <= 64).
  Boost:       <expr>^weight scales BM25 relevance in `--mode ranked` (0 < weight <= 100);
               ignored in `stream` and `linear`. Quote literals like "a^b".
  Non-negation: Advanced operators (name:, files:, NEAR@N, ANY@N, ^weight) cannot be
               negated with NOT or contain NOT.
  Quotes:      "..." matches adjacent phrases (indexed) or literal strings (linear).
               Must start after start/whitespace/(/field/ANY@/NEAR@ and end before
               end/whitespace/)/^. Only \" and \\ escapes are allowed inside
               quotes; "" is rejected.
  Limits:      ASCII control chars are rejected (except whitespace outside
               quotes). Max query length: 4 KiB; max nesting depth: 32;
               max terms: 64.

Examples:
  btindexer search 'ubuntu 24.04 NOT beta'
  btindexer search --mode ranked 'name:ubuntu^3 files:iso' --limit 20
  btindexer search 'NEAR@2(ubuntu "24.04") ANY@2(mkv mp4 flac)'
  btindexer search --mode linear '"Ubuntu 24.04" (iso OR sha256sums)'
  btindexer search 'dungeons and dragons NOT "a \"sample\""' --limit 20"#;

/// Top-level `btindexer` subcommands.
#[derive(Debug, Clone, PartialEq, Eq, Subcommand)]
pub enum Command {
    /// Run the DHT crawler, storage engine, and HTTP API server.
    Serve {
        /// Serve read-only search/lookup/stats/health HTTP endpoints from existing `metadata.db` and `derived/` without binding DHT/uTP sockets.
        #[arg(long)]
        search_only: bool,
        /// Directory containing prebuilt static web UI assets (`index.html`, `assets/`), overriding `api.web_ui_dir`.
        #[arg(long, value_name = "PATH")]
        web_ui_dir: Option<PathBuf>,
    },
    /// Search indexed torrents (queries the running daemon over UDS by default, or reads `metadata.db` with `--offline`).
    #[command(after_help = SEARCH_AFTER_HELP)]
    Search {
        /// Boolean substring query (implicit/explicit AND, OR, NOT, parentheses, and `"..."` quotes).
        query: String,
        /// Include file listings in each emitted torrent record.
        #[arg(long)]
        include_files: bool,
        /// Maximum number of matching torrents to return (must be >= 1).
        #[arg(long)]
        limit: Option<NonZeroUsize>,
        /// Output format (`text` or `ndjson`).
        #[arg(long, value_enum, default_value_t = SearchFormat::Text)]
        format: SearchFormat,
        /// Search execution mode (`stream`, `ranked`, or `linear`).
        #[arg(long, value_enum, default_value_t = SearchModeArg::Stream)]
        mode: SearchModeArg,
        /// Read `metadata.db` / `search_index/` directly from disk instead of connecting over the Unix domain socket.
        #[arg(long, conflicts_with = "socket")]
        offline: bool,
        /// Override the Unix domain socket path for online mode.
        #[arg(long, value_name = "PATH", conflicts_with = "offline")]
        socket: Option<PathBuf>,
    },
    /// Look up a single torrent by 40-hex v1 or 64-hex v2 info-hash (online UDS by default, or `--offline`).
    Lookup {
        /// 40-character v1 or 64-character v2 hexadecimal info-hash.
        hash: String,
        /// Output format (`text` or `json`).
        #[arg(long, value_enum, default_value_t = OutputFormat::Text)]
        format: OutputFormat,
        /// Read `metadata.db` and `derived/` directly from disk instead of connecting over the Unix domain socket.
        #[arg(long, conflicts_with = "socket")]
        offline: bool,
        /// Override the Unix domain socket path for online mode.
        #[arg(long, value_name = "PATH", conflicts_with = "offline")]
        socket: Option<PathBuf>,
    },
    /// Rebuild the derived Fjall index from permanent `metadata.db`.
    RebuildDerived,
    /// Rebuild (or resume building) the Tantivy search index from permanent `metadata.db`.
    RebuildSearch {
        /// Resume an interrupted rebuild from the existing `search_index/` watermark instead of wiping and starting fresh.
        #[arg(long)]
        resume: bool,
    },
    /// Print server, storage, and index statistics (online UDS by default, or `--offline`).
    Stats {
        /// Output format (`text` or `json`).
        #[arg(long, value_enum, default_value_t = OutputFormat::Text)]
        format: OutputFormat,
        /// Read `metadata.db` and `derived/` directly from disk instead of connecting over the Unix domain socket.
        #[arg(long, conflicts_with = "socket")]
        offline: bool,
        /// Override the Unix domain socket path for online mode.
        #[arg(long, value_name = "PATH", conflicts_with = "offline")]
        socket: Option<PathBuf>,
    },
    /// Configuration inspection commands.
    Config {
        /// Configuration subcommand to execute.
        #[command(subcommand)]
        command: ConfigCommand,
    },
}

/// Configuration subcommands under `btindexer config`.
#[derive(Debug, Clone, PartialEq, Eq, Subcommand)]
pub enum ConfigCommand {
    /// Print the effective hardware-tuned configuration as canonical `.textproto`.
    Dump,
}

/// Output format for `btindexer search`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum SearchFormat {
    /// Human-readable text summary per match.
    Text,
    /// Newline-delimited JSON (`TorrentDto` per line).
    Ndjson,
}

/// Search execution strategy for `btindexer search`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, ValueEnum)]
pub enum SearchModeArg {
    /// Unranked streaming lookup using the Tantivy inverted index (default).
    #[default]
    Stream,
    /// BM25-ranked top-K lookup using the Tantivy inverted index (`name` field boosted).
    Ranked,
    /// Case-insensitive literal substring scan directly over `metadata.db`.
    Linear,
}

impl From<SearchModeArg> for SearchMode {
    fn from(mode: SearchModeArg) -> Self {
        match mode {
            SearchModeArg::Stream => Self::IndexedStream,
            SearchModeArg::Ranked => Self::IndexedRanked,
            SearchModeArg::Linear => Self::LinearScan,
        }
    }
}

/// Output format for single-object commands (`lookup`, `stats`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum OutputFormat {
    /// Human-readable text report.
    Text,
    /// Pretty or compact JSON object.
    Json,
}

/// Parsed 40-hex v1 or 64-hex v2 info-hash for lookup commands and routes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LookupHash {
    /// 160-bit `BitTorrent` v1 info-hash.
    V1(InfoHashV1),
    /// 256-bit `BitTorrent` v2 (BEP 52) info-hash.
    V2(InfoHashV2),
}

/// Parses a case-insensitive info-hash string that must be strictly 40 (v1) or 64 (v2) ASCII hex chars.
///
/// # Errors
///
/// Returns [`ParseHashError::InvalidLength`] if `input.len()` is neither 40 nor 64, or
/// [`ParseHashError::InvalidHex`] if any byte is not an ASCII hexadecimal digit.
pub fn parse_lookup_hash(input: &str) -> Result<LookupHash, ParseHashError> {
    match input.len() {
        40 => input
            .parse::<InfoHashV1>()
            .map(LookupHash::V1)
            .map_err(ParseHashError::from),
        64 => input
            .parse::<InfoHashV2>()
            .map(LookupHash::V2)
            .map_err(ParseHashError::from),
        actual => Err(ParseHashError::InvalidLength { actual }),
    }
}

#[cfg(test)]
mod tests {
    use bt_protocol::id::HexParseError;

    use super::*;

    #[test]
    fn clap_command_debug_assert() {
        <Cli as clap::CommandFactory>::command().debug_assert();
    }

    #[test]
    fn clap_parses_serve_default_and_search_only() {
        let default_cli = Cli::try_parse_from(["btindexer", "serve"]).expect("serve parses");
        assert_eq!(default_cli.config, None);
        assert_eq!(
            default_cli.command,
            Command::Serve {
                search_only: false,
                web_ui_dir: None,
            }
        );

        let search_only_cli =
            Cli::try_parse_from(["btindexer", "serve", "--search-only"]).expect("search-only");
        assert_eq!(
            search_only_cli.command,
            Command::Serve {
                search_only: true,
                web_ui_dir: None,
            }
        );

        let web_ui_cli =
            Cli::try_parse_from(["btindexer", "serve", "--web-ui-dir", "/path/to/webui"])
                .expect("serve --web-ui-dir");
        assert_eq!(
            web_ui_cli.command,
            Command::Serve {
                search_only: false,
                web_ui_dir: Some(PathBuf::from("/path/to/webui")),
            }
        );

        let both_cli = Cli::try_parse_from([
            "btindexer",
            "serve",
            "--search-only",
            "--web-ui-dir",
            "/path with spaces",
        ])
        .expect("serve --search-only --web-ui-dir");
        assert_eq!(
            both_cli.command,
            Command::Serve {
                search_only: true,
                web_ui_dir: Some(PathBuf::from("/path with spaces")),
            }
        );
    }

    #[test]
    fn clap_parses_search_defaults_and_flags() {
        let defaults = Cli::try_parse_from(["btindexer", "search", "ubuntu"]).expect("search");
        assert_eq!(
            defaults.command,
            Command::Search {
                query: "ubuntu".to_owned(),
                include_files: false,
                limit: None,
                format: SearchFormat::Text,
                mode: SearchModeArg::Stream,
                offline: false,
                socket: None,
            }
        );

        let custom = Cli::try_parse_from([
            "btindexer",
            "search",
            "ubuntu NOT beta",
            "--include-files",
            "--limit",
            "25",
            "--format",
            "ndjson",
            "--mode",
            "ranked",
            "--offline",
        ])
        .expect("search with flags");
        assert_eq!(
            custom.command,
            Command::Search {
                query: "ubuntu NOT beta".to_owned(),
                include_files: true,
                limit: Some(NonZeroUsize::new(25).expect("non-zero")),
                format: SearchFormat::Ndjson,
                mode: SearchModeArg::Ranked,
                offline: true,
                socket: None,
            }
        );

        let linear = Cli::try_parse_from(["btindexer", "search", "--mode", "linear", "--", "---"])
            .expect("search --mode linear");
        assert_eq!(
            linear.command,
            Command::Search {
                query: "---".to_owned(),
                include_files: false,
                limit: None,
                format: SearchFormat::Text,
                mode: SearchModeArg::Linear,
                offline: false,
                socket: None,
            }
        );

        let bad_mode = Cli::try_parse_from(["btindexer", "search", "ubuntu", "--mode", "bogus"])
            .expect_err("invalid --mode must be rejected");
        assert_eq!(bad_mode.kind(), clap::error::ErrorKind::InvalidValue);
    }

    #[test]
    fn clap_rejects_search_limit_zero() {
        let err = Cli::try_parse_from(["btindexer", "search", "ubuntu", "--limit", "0"])
            .expect_err("limit 0 must be rejected");
        assert_eq!(err.kind(), clap::error::ErrorKind::ValueValidation);
    }

    #[test]
    fn clap_parses_lookup_stats_rebuild_and_config_dump() {
        let hash = "0123456789abcdef0123456789abcdef01234567";
        let lookup_default =
            Cli::try_parse_from(["btindexer", "lookup", hash]).expect("lookup default");
        assert_eq!(
            lookup_default.command,
            Command::Lookup {
                hash: hash.to_owned(),
                format: OutputFormat::Text,
                offline: false,
                socket: None,
            }
        );

        let lookup_json = Cli::try_parse_from([
            "btindexer",
            "lookup",
            hash,
            "--format",
            "json",
            "--socket",
            "/tmp/a.sock",
        ])
        .expect("lookup json");
        assert_eq!(
            lookup_json.command,
            Command::Lookup {
                hash: hash.to_owned(),
                format: OutputFormat::Json,
                offline: false,
                socket: Some(PathBuf::from("/tmp/a.sock")),
            }
        );

        let rebuild = Cli::try_parse_from(["btindexer", "rebuild-derived"]).expect("rebuild");
        assert_eq!(rebuild.command, Command::RebuildDerived);

        let rebuild_search =
            Cli::try_parse_from(["btindexer", "rebuild-search"]).expect("rebuild-search");
        assert_eq!(
            rebuild_search.command,
            Command::RebuildSearch { resume: false }
        );

        let rebuild_search_resume =
            Cli::try_parse_from(["btindexer", "rebuild-search", "--resume"])
                .expect("rebuild-search --resume");
        assert_eq!(
            rebuild_search_resume.command,
            Command::RebuildSearch { resume: true }
        );

        let stats_default = Cli::try_parse_from(["btindexer", "stats"]).expect("stats default");
        assert_eq!(
            stats_default.command,
            Command::Stats {
                format: OutputFormat::Text,
                offline: false,
                socket: None,
            }
        );

        let stats_json =
            Cli::try_parse_from(["btindexer", "stats", "--format", "json", "--offline"])
                .expect("stats json");
        assert_eq!(
            stats_json.command,
            Command::Stats {
                format: OutputFormat::Json,
                offline: true,
                socket: None,
            }
        );

        let config_dump =
            Cli::try_parse_from(["btindexer", "config", "dump"]).expect("config dump");
        assert_eq!(
            config_dump.command,
            Command::Config {
                command: ConfigCommand::Dump,
            }
        );
    }

    #[test]
    fn clap_global_config_works_before_and_after_subcommand() {
        let before = Cli::try_parse_from(["btindexer", "--config", "/etc/bt.textproto", "stats"])
            .expect("global --config before subcommand");
        assert_eq!(before.config, Some(PathBuf::from("/etc/bt.textproto")));
        assert_eq!(
            before.command,
            Command::Stats {
                format: OutputFormat::Text,
                offline: false,
                socket: None,
            }
        );

        let after = Cli::try_parse_from([
            "btindexer",
            "config",
            "dump",
            "--config",
            "/tmp/my config.textproto",
        ])
        .expect("global --config after subcommand");
        assert_eq!(
            after.config,
            Some(PathBuf::from("/tmp/my config.textproto"))
        );
        assert_eq!(
            after.command,
            Command::Config {
                command: ConfigCommand::Dump,
            }
        );
    }

    #[test]
    fn parse_lookup_hash_accepts_40_and_64_case_insensitive_hex() {
        let lower_v1 = "0123456789abcdef0123456789abcdef01234567";
        let mixed_v1 = "0123456789AbCdEf0123456789aBcDeF01234567";
        let parsed_lower_v1 = parse_lookup_hash(lower_v1).expect("40-hex v1");
        let parsed_mixed_v1 = parse_lookup_hash(mixed_v1).expect("mixed-case v1");
        assert_eq!(parsed_lower_v1, parsed_mixed_v1);
        assert!(matches!(parsed_lower_v1, LookupHash::V1(_)));

        let lower_v2 = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
        let upper_v2 = "0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF";
        let parsed_lower_v2 = parse_lookup_hash(lower_v2).expect("64-hex v2");
        let parsed_upper_v2 = parse_lookup_hash(upper_v2).expect("upper 64-hex v2");
        assert_eq!(parsed_lower_v2, parsed_upper_v2);
        assert!(matches!(parsed_lower_v2, LookupHash::V2(_)));
    }

    #[test]
    fn parse_lookup_hash_rejects_invalid_lengths_and_non_hex() {
        for bad_len in [0, 39, 41, 63, 65] {
            let input = "a".repeat(bad_len);
            let err = parse_lookup_hash(&input).expect_err("invalid length must fail");
            assert_eq!(err, ParseHashError::InvalidLength { actual: bad_len });
        }

        let bad_v1 = "0123456789abcdef0123456789abcdef0123456g";
        assert!(matches!(
            parse_lookup_hash(bad_v1).expect_err("non-hex v1"),
            ParseHashError::InvalidHex(HexParseError::InvalidHexChar {
                index: 39,
                byte: b'g'
            })
        ));

        let bad_v2 = " 123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
        assert!(matches!(
            parse_lookup_hash(bad_v2).expect_err("leading space v2"),
            ParseHashError::InvalidHex(HexParseError::InvalidHexChar {
                index: 0,
                byte: b' '
            })
        ));

        // 20 2-byte UTF-8 chars == 40 bytes, must still be rejected as non-hex.
        let utf8_40_bytes = "é".repeat(20);
        assert_eq!(utf8_40_bytes.len(), 40);
        assert!(matches!(
            parse_lookup_hash(&utf8_40_bytes).expect_err("utf8 40 bytes"),
            ParseHashError::InvalidHex(HexParseError::InvalidHexChar { index: 0, .. })
        ));
    }

    fn split_posix_single_quoted(line: &str) -> Vec<String> {
        let mut args = Vec::new();
        let mut current = String::new();
        let mut in_token = false;
        let mut in_single_quote = false;

        for ch in line.chars() {
            if in_single_quote {
                if ch == '\'' {
                    in_single_quote = false;
                } else {
                    current.push(ch);
                }
            } else if ch == '\'' {
                in_single_quote = true;
                in_token = true;
            } else if ch.is_whitespace() {
                if in_token {
                    args.push(std::mem::take(&mut current));
                    in_token = false;
                }
            } else {
                current.push(ch);
                in_token = true;
            }
        }
        assert!(!in_single_quote, "unclosed single quote in {line:?}");
        if in_token {
            args.push(current);
        }
        args
    }

    fn expected_search_cmd(
        query: &str,
        limit: Option<usize>,
        mode: SearchModeArg,
    ) -> Command {
        Command::Search {
            query: query.to_owned(),
            include_files: false,
            limit: limit.map(|n| NonZeroUsize::new(n).expect("non-zero")),
            format: SearchFormat::Text,
            mode,
            offline: false,
            socket: None,
        }
    }

    #[test]
    fn clap_search_help_renders_query_syntax_and_valid_examples() {
        let err = Cli::try_parse_from(["btindexer", "search", "--help"])
            .expect_err("search --help displays help");
        assert_eq!(err.kind(), clap::error::ErrorKind::DisplayHelp);

        let help = err.to_string();
        for expected in [
            "Search modes:",
            "--mode stream",
            "--mode ranked",
            "--mode linear",
            "Query syntax:",
            "NFKC_Casefold",
            "case-insensitive literal substring matching",
            "stored file paths",
            "implicit AND",
            "Uppercase AND, OR, NOT",
            "(...) > name:/files: > ^weight > NOT > AND / space > OR",
            "Lowercase and, or, not",
            "name:<expr> and files:<expr>",
            "NEAR@N(t1 t2 ...)",
            "ANY@N(c1 c2 ...)",
            "<expr>^weight scales BM25 relevance",
            "Non-negation:",
            "Must start after start/whitespace/(/field/ANY@/NEAR@ and end before",
            "end/whitespace/)/^.",
            r#"\" and \\"#,
            r#""" is rejected"#,
            "ASCII control chars are rejected (except whitespace outside",
            "4 KiB",
            "max nesting depth: 32",
            "max terms: 64",
            "Examples:",
            "btindexer search 'ubuntu 24.04 NOT beta'",
            "btindexer search --mode ranked 'name:ubuntu^3 files:iso' --limit 20",
            r#"btindexer search 'NEAR@2(ubuntu "24.04") ANY@2(mkv mp4 flac)'"#,
            r#"btindexer search --mode linear '"Ubuntu 24.04" (iso OR sha256sums)'"#,
            r#"btindexer search 'dungeons and dragons NOT "a \"sample\""' --limit 20"#,
        ] {
            assert!(help.contains(expected), "missing {expected:?} in:\n{help}");
        }

        let example_lines: Vec<&str> = SEARCH_AFTER_HELP
            .lines()
            .map(str::trim)
            .filter(|line| line.starts_with("btindexer search "))
            .collect();
        assert_eq!(example_lines.len(), 5);

        let expected_commands = [
            expected_search_cmd("ubuntu 24.04 NOT beta", None, SearchModeArg::Stream),
            expected_search_cmd("name:ubuntu^3 files:iso", Some(20), SearchModeArg::Ranked),
            expected_search_cmd(
                r#"NEAR@2(ubuntu "24.04") ANY@2(mkv mp4 flac)"#,
                None,
                SearchModeArg::Stream,
            ),
            expected_search_cmd(
                r#""Ubuntu 24.04" (iso OR sha256sums)"#,
                None,
                SearchModeArg::Linear,
            ),
            expected_search_cmd(
                r#"dungeons and dragons NOT "a \"sample\"""#,
                Some(20),
                SearchModeArg::Stream,
            ),
        ];

        for (line, expected_cmd) in example_lines.iter().zip(expected_commands) {
            let argv = split_posix_single_quoted(line);
            let parsed_cli = Cli::try_parse_from(&argv)
                .unwrap_or_else(|e| panic!("example {line:?} failed clap parse: {e}"));
            assert_eq!(parsed_cli.config, None);
            assert_eq!(parsed_cli.command, expected_cmd);

            if let Command::Search { query, .. } = parsed_cli.command {
                bt_search::ParsedQuery::parse(&query).unwrap_or_else(|e| {
                    panic!("example query {query:?} failed bt-search parse: {e}")
                });
            }
        }
    }

    #[test]
    fn clap_offline_and_socket_flags_parse_and_conflict_on_search_stats_lookup() {
        let hash = "0123456789abcdef0123456789abcdef01234567";

        // `--socket` accepted cleanly for search, stats, lookup.
        assert_eq!(
            Cli::try_parse_from(["btindexer", "search", "ubuntu", "--socket", "/tmp/a.sock"])
                .expect("search --socket")
                .command,
            Command::Search {
                query: "ubuntu".to_owned(),
                include_files: false,
                limit: None,
                format: SearchFormat::Text,
                mode: SearchModeArg::Stream,
                offline: false,
                socket: Some(PathBuf::from("/tmp/a.sock")),
            }
        );
        assert_eq!(
            Cli::try_parse_from(["btindexer", "stats", "--socket", "/tmp/a.sock"])
                .expect("stats --socket")
                .command,
            Command::Stats {
                format: OutputFormat::Text,
                offline: false,
                socket: Some(PathBuf::from("/tmp/a.sock")),
            }
        );
        assert_eq!(
            Cli::try_parse_from(["btindexer", "lookup", hash, "--offline"])
                .expect("lookup --offline")
                .command,
            Command::Lookup {
                hash: hash.to_owned(),
                format: OutputFormat::Text,
                offline: true,
                socket: None,
            }
        );

        // `--offline` + `--socket` rejected as argument conflict across all three commands.
        for args in [
            vec![
                "btindexer",
                "search",
                "ubuntu",
                "--offline",
                "--socket",
                "/tmp/a.sock",
            ],
            vec!["btindexer", "stats", "--offline", "--socket", "/tmp/a.sock"],
            vec![
                "btindexer",
                "lookup",
                hash,
                "--offline",
                "--socket",
                "/tmp/a.sock",
            ],
        ] {
            let err = Cli::try_parse_from(args).expect_err("offline + socket must conflict");
            assert_eq!(err.kind(), clap::error::ErrorKind::ArgumentConflict);
        }
    }
}
