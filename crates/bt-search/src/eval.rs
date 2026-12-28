//! Kleene 3-valued pre-evaluator and full torrent file-list evaluator.

use bt_protocol::metainfo::TorrentFile;

use crate::error::SearchError;
use crate::query::{Haystack, ParsedQuery, QueryExpr, QueryField};

/// Kleene 3-valued logic outcome for name-only pre-evaluation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Tribool {
    /// Torrent is guaranteed to match regardless of any stored file list.
    True,
    /// Torrent is guaranteed not to match regardless of any stored file list.
    False,
    /// File list must be inspected to resolve the query.
    Unknown,
}

/// Whether the torrent row has a compressed file list available for inspection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileListPresence {
    /// A stored file list exists and could supply additional term matches.
    Present,
    /// No file list exists (single-file, unknown, or truncated to zero files).
    Absent,
}

/// Validated capability token proving a [`ParsedQuery`] contains no operators
/// unsupported by linear scan (such as `NEAR@N`).
#[derive(Debug, Clone, Copy)]
pub struct LinearQuery<'a>(&'a QueryExpr);

impl ParsedQuery {
    /// Validates that this query is supported by linear scan and returns a
    /// [`LinearQuery`] capability token for evaluation.
    ///
    /// # Errors
    ///
    /// Returns [`SearchError::UnsupportedInLinearMode`] if the query contains `NEAR@N(...)`.
    pub fn prepare_linear(&self) -> Result<LinearQuery<'_>, SearchError> {
        if self.contains_near() {
            return Err(SearchError::UnsupportedInLinearMode { feature: "NEAR@N" });
        }
        Ok(LinearQuery(&self.root))
    }
}

impl LinearQuery<'_> {
    /// Evaluates the query against the torrent `name` alone using Kleene 3-valued logic.
    ///
    /// When [`FileListPresence::Absent`] is passed, every leaf term resolves to
    /// [`Tribool::True`] or [`Tribool::False`] (never [`Tribool::Unknown`]).
    #[must_use]
    pub fn eval_name_only(&self, name: &str, files_presence: FileListPresence) -> Tribool {
        let name_haystack = Haystack::new(name);
        eval_expr_name_only(self.0, &name_haystack, files_presence, None)
    }

    /// Evaluates the query against the torrent `name` and its decompressed `files` slice.
    #[must_use]
    pub fn eval_with_files(&self, name: &str, files: &[TorrentFile]) -> bool {
        let name_haystack = Haystack::new(name);
        let mut file_haystacks = Vec::with_capacity(files.len());
        file_haystacks.resize_with(files.len(), || None);
        eval_expr_with_files(self.0, &name_haystack, files, &mut file_haystacks, None)
    }
}

fn eval_expr_name_only(
    expr: &QueryExpr,
    name_haystack: &Haystack<'_>,
    files_presence: FileListPresence,
    active_field: Option<QueryField>,
) -> Tribool {
    match expr {
        QueryExpr::Term(term) => match active_field {
            None => {
                if term.matches(name_haystack) {
                    Tribool::True
                } else {
                    match files_presence {
                        FileListPresence::Absent => Tribool::False,
                        FileListPresence::Present => Tribool::Unknown,
                    }
                }
            }
            Some(QueryField::Name) => {
                if term.matches(name_haystack) {
                    Tribool::True
                } else {
                    Tribool::False
                }
            }
            Some(QueryField::Files) => match files_presence {
                FileListPresence::Absent => Tribool::False,
                FileListPresence::Present => Tribool::Unknown,
            },
        },
        QueryExpr::Field { field, child } => {
            eval_expr_name_only(child, name_haystack, files_presence, Some(*field))
        }
        QueryExpr::Boost { child, .. } => {
            eval_expr_name_only(child, name_haystack, files_presence, active_field)
        }
        QueryExpr::Not(inner) => {
            match eval_expr_name_only(inner, name_haystack, files_presence, active_field) {
                Tribool::True => Tribool::False,
                Tribool::False => Tribool::True,
                Tribool::Unknown => Tribool::Unknown,
            }
        }
        QueryExpr::And(children) => {
            let mut all_true = true;
            for child in children {
                match eval_expr_name_only(child, name_haystack, files_presence, active_field) {
                    Tribool::False => return Tribool::False,
                    Tribool::Unknown => all_true = false,
                    Tribool::True => {}
                }
            }
            if all_true {
                Tribool::True
            } else {
                Tribool::Unknown
            }
        }
        QueryExpr::Or(children) => {
            let mut all_false = true;
            for child in children {
                match eval_expr_name_only(child, name_haystack, files_presence, active_field) {
                    Tribool::True => return Tribool::True,
                    Tribool::Unknown => all_false = false,
                    Tribool::False => {}
                }
            }
            if all_false {
                Tribool::False
            } else {
                Tribool::Unknown
            }
        }
        QueryExpr::Any {
            min_match,
            children,
        } => {
            let mut true_count = 0usize;
            let mut false_count = 0usize;
            let total = children.len();
            for child in children {
                match eval_expr_name_only(child, name_haystack, files_presence, active_field) {
                    Tribool::True => {
                        true_count += 1;
                        if true_count >= *min_match {
                            return Tribool::True;
                        }
                    }
                    Tribool::False => {
                        false_count += 1;
                        if total.saturating_sub(false_count) < *min_match {
                            return Tribool::False;
                        }
                    }
                    Tribool::Unknown => {}
                }
            }
            Tribool::Unknown
        }
        QueryExpr::Near { .. } => unreachable!("LinearQuery::prepare_linear rejects NEAR@N"),
    }
}

fn term_matches_any_file<'a>(
    term: &crate::query::CompiledTerm,
    files: &'a [TorrentFile],
    file_haystacks: &mut [Option<Haystack<'a>>],
) -> bool {
    for (idx, file) in files.iter().enumerate() {
        let haystack = file_haystacks[idx].get_or_insert_with(|| Haystack::new(&file.path));
        if term.matches(haystack) {
            return true;
        }
    }
    false
}

fn eval_expr_with_files<'a>(
    expr: &QueryExpr,
    name_haystack: &Haystack<'a>,
    files: &'a [TorrentFile],
    file_haystacks: &mut [Option<Haystack<'a>>],
    active_field: Option<QueryField>,
) -> bool {
    match expr {
        QueryExpr::Term(term) => match active_field {
            None => {
                term.matches(name_haystack) || term_matches_any_file(term, files, file_haystacks)
            }
            Some(QueryField::Name) => term.matches(name_haystack),
            Some(QueryField::Files) => term_matches_any_file(term, files, file_haystacks),
        },
        QueryExpr::Field { field, child } => {
            eval_expr_with_files(child, name_haystack, files, file_haystacks, Some(*field))
        }
        QueryExpr::Boost { child, .. } => {
            eval_expr_with_files(child, name_haystack, files, file_haystacks, active_field)
        }
        QueryExpr::Not(inner) => {
            !eval_expr_with_files(inner, name_haystack, files, file_haystacks, active_field)
        }
        QueryExpr::And(children) => children.iter().all(|child| {
            eval_expr_with_files(child, name_haystack, files, file_haystacks, active_field)
        }),
        QueryExpr::Or(children) => children.iter().any(|child| {
            eval_expr_with_files(child, name_haystack, files, file_haystacks, active_field)
        }),
        QueryExpr::Any {
            min_match,
            children,
        } => {
            let mut true_count = 0usize;
            let total = children.len();
            for (idx, child) in children.iter().enumerate() {
                if eval_expr_with_files(child, name_haystack, files, file_haystacks, active_field) {
                    true_count += 1;
                    if true_count >= *min_match {
                        return true;
                    }
                } else {
                    let remaining = total - idx - 1;
                    if true_count + remaining < *min_match {
                        return false;
                    }
                }
            }
            false
        }
        QueryExpr::Near { .. } => unreachable!("LinearQuery::prepare_linear rejects NEAR@N"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tf(path: &str) -> TorrentFile {
        TorrentFile {
            path: path.to_owned(),
            size: 1024,
        }
    }

    #[test]
    fn kleene_truth_tables_and_short_circuits() {
        // A OR B where A matches name -> True even when files are present.
        let or_parsed = ParsedQuery::parse("ubuntu OR debian").unwrap();
        let or_q = or_parsed.prepare_linear().unwrap();
        assert_eq!(
            or_q.eval_name_only("Ubuntu 24.04", FileListPresence::Present),
            Tribool::True
        );
        // Neither matches name with files present -> Unknown.
        assert_eq!(
            or_q.eval_name_only("Fedora 40", FileListPresence::Present),
            Tribool::Unknown
        );
        // Neither matches name with files absent -> False.
        assert_eq!(
            or_q.eval_name_only("Fedora 40", FileListPresence::Absent),
            Tribool::False
        );

        // NOT A AND B: if A matches name -> NOT True == False -> entire AND is False!
        let not_and_parsed = ParsedQuery::parse("NOT cam AND 1080p").unwrap();
        let not_and_q = not_and_parsed.prepare_linear().unwrap();
        assert_eq!(
            not_and_q.eval_name_only("Movie.CAM.2026", FileListPresence::Present),
            Tribool::False
        );
        // If A doesn't match name and B matches name with files present -> Unknown (A could be in files).
        assert_eq!(
            not_and_q.eval_name_only("Movie.1080p", FileListPresence::Present),
            Tribool::Unknown
        );
        // Same name with files absent -> True.
        assert_eq!(
            not_and_q.eval_name_only("Movie.1080p", FileListPresence::Absent),
            Tribool::True
        );
    }

    #[test]
    fn eval_with_files_matches_across_name_and_paths() {
        let parsed = ParsedQuery::parse("ubuntu AND iso NOT checksum").unwrap();
        let q = parsed.prepare_linear().unwrap();
        let files = vec![tf("ubuntu-24.04.iso"), tf("README.txt")];
        assert!(q.eval_with_files("Ubuntu Release", &files));

        let files_with_excluded = vec![tf("ubuntu-24.04.iso"), tf("SHA256.checksum")];
        assert!(!q.eval_with_files("Ubuntu Release", &files_with_excluded));

        // Unicode CJK / Kelvin sign across files.
        let uni_parsed = ParsedQuery::parse("\u{212A}elvin 東京").unwrap();
        let uni_q = uni_parsed.prepare_linear().unwrap();
        let uni_files = vec![tf("sub/\u{212A}ELVIN.mkv"), tf("sub/東京.srt")];
        assert!(uni_q.eval_with_files("Collection", &uni_files));
    }

    #[test]
    fn field_scoped_kleene_and_with_files_semantics() {
        // `name:` never returns Unknown, even when files are present.
        let name_parsed = ParsedQuery::parse("name:ubuntu").unwrap();
        let name_q = name_parsed.prepare_linear().unwrap();
        assert_eq!(
            name_q.eval_name_only("Ubuntu 24.04", FileListPresence::Present),
            Tribool::True
        );
        assert_eq!(
            name_q.eval_name_only("Fedora 40", FileListPresence::Present),
            Tribool::False
        );
        assert_eq!(
            name_q.eval_name_only("Fedora 40", FileListPresence::Absent),
            Tribool::False
        );
        // `name:` ignores file paths.
        assert!(!name_q.eval_with_files("Fedora 40", &[tf("ubuntu-24.04.iso")]));
        assert!(name_q.eval_with_files("Ubuntu 24.04", &[tf("data.bin")]));

        // `files:` returns Unknown when Present and False when Absent, even if name matches.
        let files_parsed = ParsedQuery::parse("files:ubuntu").unwrap();
        let files_q = files_parsed.prepare_linear().unwrap();
        assert_eq!(
            files_q.eval_name_only("Ubuntu 24.04", FileListPresence::Present),
            Tribool::Unknown
        );
        assert_eq!(
            files_q.eval_name_only("Ubuntu 24.04", FileListPresence::Absent),
            Tribool::False
        );
        // `files:` ignores torrent name.
        assert!(!files_q.eval_with_files("Ubuntu 24.04", &[tf("data.bin")]));
        assert!(files_q.eval_with_files("Fedora 40", &[tf("ubuntu-24.04.iso")]));

        // `name:x AND files:y` resolves False without inspecting files when name:x misses.
        let combo_parsed = ParsedQuery::parse("name:ubuntu AND files:iso").unwrap();
        let combo = combo_parsed.prepare_linear().unwrap();
        assert_eq!(
            combo.eval_name_only("Fedora 40", FileListPresence::Present),
            Tribool::False
        );
        assert_eq!(
            combo.eval_name_only("Ubuntu 24.04", FileListPresence::Present),
            Tribool::Unknown
        );
        assert_eq!(
            combo.eval_name_only("Ubuntu 24.04", FileListPresence::Absent),
            Tribool::False
        );
        assert!(combo.eval_with_files("Ubuntu 24.04", &[tf("disk.iso")]));
        assert!(!combo.eval_with_files("Fedora 40", &[tf("ubuntu.iso")]));

        // Grouped boolean expressions inside field scopes.
        let grouped_parsed =
            ParsedQuery::parse("name:(ubuntu OR debian) files:(mkv 1080p)").unwrap();
        let grouped = grouped_parsed.prepare_linear().unwrap();
        assert_eq!(
            grouped.eval_name_only("Arch Linux", FileListPresence::Present),
            Tribool::False
        );
        assert!(grouped.eval_with_files("Debian", &[tf("clip.1080p.mkv")]));
        assert!(!grouped.eval_with_files("Debian 1080p", &[tf("clip.mkv")]));
    }

    #[test]
    fn any_k_of_n_kleene_short_circuit_and_with_files_semantics() {
        // Unscoped ANY@2(a b c):
        let q_parsed = ParsedQuery::parse("ANY@2(ubuntu debian arch)").unwrap();
        let q = q_parsed.prepare_linear().unwrap();
        // 2 match in name -> True immediately.
        assert_eq!(
            q.eval_name_only("Ubuntu Debian", FileListPresence::Present),
            Tribool::True
        );
        // 1 matches in name, files present -> Unknown (could match 1 more in files).
        assert_eq!(
            q.eval_name_only("Ubuntu", FileListPresence::Present),
            Tribool::Unknown
        );
        // 1 matches in name, files absent -> False (only 1 of 2 possible).
        assert_eq!(
            q.eval_name_only("Ubuntu", FileListPresence::Absent),
            Tribool::False
        );
        // Eval with files.
        assert!(q.eval_with_files("Ubuntu", &[tf("arch.iso")]));
        assert!(!q.eval_with_files("Ubuntu", &[tf("fedora.iso")]));

        // `name:ANY@2(...)` never returns Unknown, even when files are present.
        let name_any_parsed = ParsedQuery::parse("name:ANY@2(ubuntu debian arch)").unwrap();
        let name_any = name_any_parsed.prepare_linear().unwrap();
        assert_eq!(
            name_any.eval_name_only("Ubuntu", FileListPresence::Present),
            Tribool::False
        );
        assert_eq!(
            name_any.eval_name_only("Ubuntu Arch", FileListPresence::Present),
            Tribool::True
        );
        assert!(!name_any.eval_with_files("Ubuntu", &[tf("debian.iso"), tf("arch.iso")]));

        // `files:ANY@2(...)` returns Unknown when Present, False when Absent.
        let files_any_parsed = ParsedQuery::parse("files:ANY@2(ubuntu debian arch)").unwrap();
        let files_any = files_any_parsed.prepare_linear().unwrap();
        assert_eq!(
            files_any.eval_name_only("Ubuntu Debian Arch", FileListPresence::Present),
            Tribool::Unknown
        );
        assert_eq!(
            files_any.eval_name_only("Ubuntu Debian Arch", FileListPresence::Absent),
            Tribool::False
        );
        assert!(!files_any.eval_with_files("Ubuntu Debian", &[tf("arch.iso")]));
        assert!(files_any.eval_with_files("Pack", &[tf("ubuntu.iso"), tf("arch.iso")]));

        // Mixed `ANY@2(name:a files:b files:c)`: if `name:a` misses and files are absent -> False;
        // if `name:a` misses and files are present -> Unknown (both files:b and files:c could match).
        let mixed_parsed = ParsedQuery::parse("ANY@2(name:ubuntu files:iso files:mkv)").unwrap();
        let mixed = mixed_parsed.prepare_linear().unwrap();
        assert_eq!(
            mixed.eval_name_only("Fedora", FileListPresence::Absent),
            Tribool::False
        );
        assert_eq!(
            mixed.eval_name_only("Fedora", FileListPresence::Present),
            Tribool::Unknown
        );
        // If `name:ubuntu` matches and `files:iso` is Present -> Unknown; if Absent -> False (only 1 of 2).
        assert_eq!(
            mixed.eval_name_only("Ubuntu", FileListPresence::Absent),
            Tribool::False
        );
        assert_eq!(
            mixed.eval_name_only("Ubuntu", FileListPresence::Present),
            Tribool::Unknown
        );
        assert!(mixed.eval_with_files("Fedora", &[tf("a.iso"), tf("b.mkv")]));
        assert!(!mixed.eval_with_files("Fedora", &[tf("a.iso")]));
    }

    #[test]
    fn boost_is_ignored_in_kleene_and_with_files_eval() {
        let cases = [
            ("ubuntu^10", "ubuntu"),
            ("name:ubuntu^5", "name:ubuntu"),
            ("files:iso^0.1", "files:iso"),
            ("(ubuntu NOT cam)^2", "ubuntu NOT cam"),
            (
                "ANY@2(ubuntu^3 debian^0.5 arch)^4",
                "ANY@2(ubuntu debian arch)",
            ),
        ];

        for (boosted_raw, plain_raw) in cases {
            let boosted_parsed = ParsedQuery::parse(boosted_raw).unwrap();
            let plain_parsed = ParsedQuery::parse(plain_raw).unwrap();
            let boosted = boosted_parsed.prepare_linear().unwrap();
            let plain = plain_parsed.prepare_linear().unwrap();
            for (name, files) in [
                ("Ubuntu 24.04", vec![tf("debian.iso")]),
                ("Ubuntu CAM", vec![tf("arch.iso")]),
                ("Pack", vec![tf("ubuntu.iso"), tf("debian.iso")]),
                ("Empty", vec![]),
            ] {
                let presence = if files.is_empty() {
                    FileListPresence::Absent
                } else {
                    FileListPresence::Present
                };
                assert_eq!(
                    boosted.eval_name_only(name, presence),
                    plain.eval_name_only(name, presence),
                    "boost altered eval_name_only for {boosted_raw}"
                );
                assert_eq!(
                    boosted.eval_with_files(name, &files),
                    plain.eval_with_files(name, &files),
                    "boost altered eval_with_files for {boosted_raw}"
                );
            }
        }
    }

    #[test]
    fn prepare_linear_rejects_near_queries() {
        for raw in [
            "NEAR@0(a b)",
            "NEAR@2(a b)",
            "ubuntu AND NEAR@2(a b)",
            "name:NEAR@2(a b)^3",
            "ANY@2(NEAR@1(a b) c)",
        ] {
            let parsed = ParsedQuery::parse(raw).unwrap();
            assert!(matches!(
                parsed.prepare_linear(),
                Err(SearchError::UnsupportedInLinearMode { feature: "NEAR@N" })
            ));
        }
    }

    struct SplitMix64(u64);

    impl SplitMix64 {
        fn next_u64(&mut self) -> u64 {
            self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = self.0;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            z ^ (z >> 31)
        }

        fn gen_range(&mut self, upper: usize) -> usize {
            usize::try_from(self.next_u64() % (upper as u64)).expect("fits in usize")
        }
    }

    #[derive(Clone)]
    enum RefExpr {
        Term(String),
        Field(QueryField, Box<RefExpr>),
        Any(usize, Vec<RefExpr>),
        Boost(&'static str, Box<RefExpr>),
        Not(Box<RefExpr>),
        And(Vec<RefExpr>),
        Or(Vec<RefExpr>),
    }

    impl RefExpr {
        fn to_query_string(&self) -> String {
            match self {
                Self::Term(t) => t.clone(),
                Self::Field(field, inner) => {
                    let prefix = match field {
                        QueryField::Name => "name",
                        QueryField::Files => "files",
                    };
                    format!("{prefix}:({})", inner.to_query_string())
                }
                Self::Any(min_match, children) => {
                    let parts: Vec<String> = children
                        .iter()
                        .map(|c| match c {
                            Self::And(_) | Self::Or(_) => format!("({})", c.to_query_string()),
                            _ => c.to_query_string(),
                        })
                        .collect();
                    format!("ANY@{min_match}({})", parts.join(" "))
                }
                Self::Boost(weight, inner) => format!("({})^{weight}", inner.to_query_string()),
                Self::Not(inner) => format!("NOT ({})", inner.to_query_string()),
                Self::And(children) => {
                    let parts: Vec<String> = children
                        .iter()
                        .map(|c| format!("({})", c.to_query_string()))
                        .collect();
                    parts.join(" AND ")
                }
                Self::Or(children) => {
                    let parts: Vec<String> = children
                        .iter()
                        .map(|c| format!("({})", c.to_query_string()))
                        .collect();
                    parts.join(" OR ")
                }
            }
        }

        fn emits_all_query(&self) -> bool {
            match self {
                Self::Term(_) => false,
                Self::Not(_) => true,
                Self::And(children) => {
                    children.iter().all(|c| matches!(c, Self::Not(_)))
                        || children.iter().any(|c| match c {
                            Self::Not(inner) => inner.emits_all_query(),
                            other => other.emits_all_query(),
                        })
                }
                Self::Or(children) | Self::Any(_, children) => {
                    children.iter().any(Self::emits_all_query)
                }
                Self::Field(_, inner) | Self::Boost(_, inner) => inner.emits_all_query(),
            }
        }

        fn brute_force_eval(
            &self,
            name: &str,
            files: &[TorrentFile],
            active_field: Option<QueryField>,
        ) -> bool {
            match self {
                Self::Term(t) => {
                    let needle = t.to_lowercase();
                    match active_field {
                        None => {
                            name.to_lowercase().contains(&needle)
                                || files
                                    .iter()
                                    .any(|f| f.path.to_lowercase().contains(&needle))
                        }
                        Some(QueryField::Name) => name.to_lowercase().contains(&needle),
                        Some(QueryField::Files) => files
                            .iter()
                            .any(|f| f.path.to_lowercase().contains(&needle)),
                    }
                }
                Self::Field(field, inner) => inner.brute_force_eval(name, files, Some(*field)),
                Self::Boost(_, inner) => inner.brute_force_eval(name, files, active_field),
                Self::Any(min_match, children) => {
                    children
                        .iter()
                        .filter(|c| c.brute_force_eval(name, files, active_field))
                        .count()
                        >= *min_match
                }
                Self::Not(inner) => !inner.brute_force_eval(name, files, active_field),
                Self::And(children) => children
                    .iter()
                    .all(|c| c.brute_force_eval(name, files, active_field)),
                Self::Or(children) => children
                    .iter()
                    .any(|c| c.brute_force_eval(name, files, active_field)),
            }
        }

        fn has_field(&self, target: QueryField) -> bool {
            match self {
                Self::Term(_) => false,
                Self::Field(field, inner) => *field == target || inner.has_field(target),
                Self::Boost(_, inner) | Self::Not(inner) => inner.has_field(target),
                Self::Any(_, children) | Self::And(children) | Self::Or(children) => {
                    children.iter().any(|c| c.has_field(target))
                }
            }
        }

        fn has_any(&self) -> bool {
            match self {
                Self::Term(_) => false,
                Self::Any(_, _) => true,
                Self::Field(_, inner) | Self::Boost(_, inner) | Self::Not(inner) => inner.has_any(),
                Self::And(children) | Self::Or(children) => children.iter().any(Self::has_any),
            }
        }

        fn has_boost(&self) -> bool {
            match self {
                Self::Term(_) => false,
                Self::Boost(_, _) => true,
                Self::Field(_, inner) | Self::Not(inner) => inner.has_boost(),
                Self::Any(_, children) | Self::And(children) | Self::Or(children) => {
                    children.iter().any(Self::has_boost)
                }
            }
        }
    }

    fn gen_expr(
        rng: &mut SplitMix64,
        depth: usize,
        terms_left: &mut usize,
        in_not: bool,
        forbid_not: bool,
        active_field: Option<QueryField>,
    ) -> RefExpr {
        const VOCAB: &[&str] = &[
            "ubuntu",
            "debian",
            "1080p",
            "4k",
            "x265",
            "flac",
            "iso",
            "mkv",
            "東京",
            "\u{212A}elvin",
        ];
        const WEIGHTS: &[&str] = &["0.5", "1.5", "2", "10"];

        if depth >= 4 || *terms_left <= 2 || rng.gen_range(4) == 0 {
            *terms_left = terms_left.saturating_sub(1);
            return RefExpr::Term(VOCAB[rng.gen_range(VOCAB.len())].to_owned());
        }

        let allow_field = !in_not && active_field.is_none();
        let allow_any = !in_not;
        let allow_not = !forbid_not && active_field.is_none();
        let choice = rng.gen_range(7);

        if choice == 0 && allow_not {
            return RefExpr::Not(Box::new(gen_expr(
                rng,
                depth + 1,
                terms_left,
                true,
                forbid_not,
                active_field,
            )));
        }
        if choice == 1 && allow_field {
            let field = if rng.gen_range(2) == 0 {
                QueryField::Name
            } else {
                QueryField::Files
            };
            return RefExpr::Field(
                field,
                Box::new(gen_expr(
                    rng,
                    depth + 1,
                    terms_left,
                    in_not,
                    true,
                    Some(field),
                )),
            );
        }
        if choice == 2 && allow_any {
            let count = 2 + rng.gen_range(3);
            let min_match = 1 + rng.gen_range(count);
            let mut children = Vec::with_capacity(count);
            for _ in 0..count {
                children.push(gen_expr(
                    rng,
                    depth + 1,
                    terms_left,
                    in_not,
                    true,
                    active_field,
                ));
            }
            return RefExpr::Any(min_match, children);
        }
        if choice == 3 && !in_not {
            let inner = gen_expr(rng, depth + 1, terms_left, in_not, forbid_not, active_field);
            if !inner.emits_all_query() {
                let w = WEIGHTS[rng.gen_range(WEIGHTS.len())];
                return RefExpr::Boost(w, Box::new(inner));
            }
            return inner;
        }

        let count = 2 + rng.gen_range(2);
        let mut children = Vec::with_capacity(count);
        for _ in 0..count {
            children.push(gen_expr(
                rng,
                depth + 1,
                terms_left,
                in_not,
                forbid_not,
                active_field,
            ));
        }
        if choice.is_multiple_of(2) {
            RefExpr::And(children)
        } else {
            RefExpr::Or(children)
        }
    }

    fn gen_text(rng: &mut SplitMix64) -> String {
        const TOKENS: &[&str] = &[
            "Ubuntu", "DEBIAN", "1080P", "4K", "X265", "Flac", "ISO", "MKV", "東京", "kelvin",
            "misc", "sample", "pack",
        ];
        let count = rng.gen_range(5);
        let mut parts = Vec::with_capacity(count);
        for _ in 0..count {
            parts.push(TOKENS[rng.gen_range(TOKENS.len())]);
        }
        parts.join(".")
    }

    #[derive(Default)]
    struct DiffStats {
        true_count: usize,
        false_count: usize,
        unknown_count: usize,
        multi_true: usize,
        multi_false: usize,
        multi_unknown: usize,
        name_field: usize,
        files_field: usize,
        any_expr: usize,
        boost_expr: usize,
    }

    #[test]
    fn kleene_1000_case_seeded_differential_proof() {
        let mut rng = SplitMix64(0xD1FF_E2E4_71A1_0001);
        let mut stats = DiffStats::default();

        for case_idx in 0..1_000 {
            let mut terms_left = 12usize;
            let ref_expr = gen_expr(&mut rng, 0, &mut terms_left, false, false, None);
            stats.name_field += usize::from(ref_expr.has_field(QueryField::Name));
            stats.files_field += usize::from(ref_expr.has_field(QueryField::Files));
            stats.any_expr += usize::from(ref_expr.has_any());
            stats.boost_expr += usize::from(ref_expr.has_boost());
            let query_str = ref_expr.to_query_string();
            let parsed = ParsedQuery::parse(&query_str).expect("generated query must parse");
            let linear_q = parsed
                .prepare_linear()
                .expect("generated query supports linear");

            let name = gen_text(&mut rng);
            let is_multi = rng.gen_range(3) != 0;
            let files: Vec<TorrentFile> = if is_multi {
                let file_count = 1 + rng.gen_range(4);
                (0..file_count).map(|_| tf(&gen_text(&mut rng))).collect()
            } else {
                Vec::new()
            };

            let presence = if files.is_empty() {
                FileListPresence::Absent
            } else {
                FileListPresence::Present
            };

            let tri = linear_q.eval_name_only(&name, presence);
            let full = linear_q.eval_with_files(&name, &files);
            let reference = ref_expr.brute_force_eval(&name, &files, None);

            assert_eq!(
                full, reference,
                "eval_with_files diverged at case {case_idx} ({query_str})"
            );

            match tri {
                Tribool::True => {
                    stats.true_count += 1;
                    stats.multi_true += usize::from(is_multi);
                    assert!(full, "True vs false at case {case_idx} ({query_str})");
                }
                Tribool::False => {
                    stats.false_count += 1;
                    stats.multi_false += usize::from(is_multi);
                    assert!(!full, "False vs true at case {case_idx} ({query_str})");
                }
                Tribool::Unknown => {
                    stats.unknown_count += 1;
                    assert!(is_multi, "Unknown when Absent at case {case_idx}");
                    stats.multi_unknown += 1;
                }
            }
        }

        assert!(stats.true_count > 0 && stats.false_count > 0 && stats.unknown_count > 0);
        assert!(stats.multi_true > 0 && stats.multi_false > 0 && stats.multi_unknown > 0);
        assert!(stats.name_field > 0 && stats.files_field > 0 && stats.any_expr > 0);
        assert!(stats.boost_expr > 0);
    }
}
