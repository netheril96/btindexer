//! Kleene 3-valued pre-evaluator and full torrent file-list evaluator.

use bt_protocol::metainfo::TorrentFile;

use crate::query::{Haystack, ParsedQuery, QueryExpr};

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

impl ParsedQuery {
    /// Evaluates the query against the torrent `name` alone using Kleene 3-valued logic.
    ///
    /// When [`FileListPresence::Absent`] is passed, every leaf term resolves to
    /// [`Tribool::True`] or [`Tribool::False`] (never [`Tribool::Unknown`]).
    #[must_use]
    pub fn eval_name_only(&self, name: &str, files_presence: FileListPresence) -> Tribool {
        let name_haystack = Haystack::new(name);
        eval_expr_name_only(&self.root, &name_haystack, files_presence)
    }

    /// Evaluates the query against the torrent `name` and its decompressed `files` slice.
    #[must_use]
    pub fn eval_with_files(&self, name: &str, files: &[TorrentFile]) -> bool {
        let name_haystack = Haystack::new(name);
        let mut file_haystacks = Vec::with_capacity(files.len());
        file_haystacks.resize_with(files.len(), || None);
        eval_expr_with_files(&self.root, &name_haystack, files, &mut file_haystacks)
    }
}

fn eval_expr_name_only(
    expr: &QueryExpr,
    name_haystack: &Haystack<'_>,
    files_presence: FileListPresence,
) -> Tribool {
    match expr {
        QueryExpr::Term(term) => {
            if term.matches(name_haystack) {
                Tribool::True
            } else {
                match files_presence {
                    FileListPresence::Absent => Tribool::False,
                    FileListPresence::Present => Tribool::Unknown,
                }
            }
        }
        QueryExpr::Not(inner) => match eval_expr_name_only(inner, name_haystack, files_presence) {
            Tribool::True => Tribool::False,
            Tribool::False => Tribool::True,
            Tribool::Unknown => Tribool::Unknown,
        },
        QueryExpr::And(children) => {
            let mut all_true = true;
            for child in children {
                match eval_expr_name_only(child, name_haystack, files_presence) {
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
                match eval_expr_name_only(child, name_haystack, files_presence) {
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
    }
}

fn eval_expr_with_files<'a>(
    expr: &QueryExpr,
    name_haystack: &Haystack<'a>,
    files: &'a [TorrentFile],
    file_haystacks: &mut [Option<Haystack<'a>>],
) -> bool {
    match expr {
        QueryExpr::Term(term) => {
            if term.matches(name_haystack) {
                return true;
            }
            for (idx, file) in files.iter().enumerate() {
                let haystack = file_haystacks[idx].get_or_insert_with(|| Haystack::new(&file.path));
                if term.matches(haystack) {
                    return true;
                }
            }
            false
        }
        QueryExpr::Not(inner) => !eval_expr_with_files(inner, name_haystack, files, file_haystacks),
        QueryExpr::And(children) => children
            .iter()
            .all(|child| eval_expr_with_files(child, name_haystack, files, file_haystacks)),
        QueryExpr::Or(children) => children
            .iter()
            .any(|child| eval_expr_with_files(child, name_haystack, files, file_haystacks)),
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
        let or_q = ParsedQuery::parse("ubuntu OR debian").unwrap();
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
        let not_and_q = ParsedQuery::parse("NOT cam AND 1080p").unwrap();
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
        let q = ParsedQuery::parse("ubuntu AND iso NOT checksum").unwrap();
        let files = vec![tf("ubuntu-24.04.iso"), tf("README.txt")];
        assert!(q.eval_with_files("Ubuntu Release", &files));

        let files_with_excluded = vec![tf("ubuntu-24.04.iso"), tf("SHA256.checksum")];
        assert!(!q.eval_with_files("Ubuntu Release", &files_with_excluded));

        // Unicode CJK / Kelvin sign across files.
        let uni_q = ParsedQuery::parse("\u{212A}elvin 東京").unwrap();
        let uni_files = vec![tf("sub/\u{212A}ELVIN.mkv"), tf("sub/東京.srt")];
        assert!(uni_q.eval_with_files("Collection", &uni_files));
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
        Not(Box<RefExpr>),
        And(Vec<RefExpr>),
        Or(Vec<RefExpr>),
    }

    impl RefExpr {
        fn to_query_string(&self) -> String {
            match self {
                Self::Term(t) => t.clone(),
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

        fn brute_force_eval(&self, name: &str, files: &[TorrentFile]) -> bool {
            match self {
                Self::Term(t) => {
                    let needle = t.to_lowercase();
                    name.to_lowercase().contains(&needle)
                        || files
                            .iter()
                            .any(|f| f.path.to_lowercase().contains(&needle))
                }
                Self::Not(inner) => !inner.brute_force_eval(name, files),
                Self::And(children) => children.iter().all(|c| c.brute_force_eval(name, files)),
                Self::Or(children) => children.iter().any(|c| c.brute_force_eval(name, files)),
            }
        }
    }

    fn gen_expr(rng: &mut SplitMix64, depth: usize, terms_left: &mut usize) -> RefExpr {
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

        if depth >= 4 || *terms_left <= 2 || rng.gen_range(4) == 0 {
            *terms_left = terms_left.saturating_sub(1);
            return RefExpr::Term(VOCAB[rng.gen_range(VOCAB.len())].to_owned());
        }

        match rng.gen_range(3) {
            0 => RefExpr::Not(Box::new(gen_expr(rng, depth + 1, terms_left))),
            1 => {
                let count = 2 + rng.gen_range(2);
                let mut children = Vec::with_capacity(count);
                for _ in 0..count {
                    children.push(gen_expr(rng, depth + 1, terms_left));
                }
                RefExpr::And(children)
            }
            _ => {
                let count = 2 + rng.gen_range(2);
                let mut children = Vec::with_capacity(count);
                for _ in 0..count {
                    children.push(gen_expr(rng, depth + 1, terms_left));
                }
                RefExpr::Or(children)
            }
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

    #[test]
    fn kleene_1000_case_seeded_differential_proof() {
        let mut rng = SplitMix64(0xD1FF_E2E4_71A1_0001);
        let mut seen_true = 0usize;
        let mut seen_false = 0usize;
        let mut seen_unknown = 0usize;
        let mut seen_multi_true = 0usize;
        let mut seen_multi_false = 0usize;
        let mut seen_multi_unknown = 0usize;

        for case_idx in 0..1_000 {
            let mut terms_left = 12usize;
            let ref_expr = gen_expr(&mut rng, 0, &mut terms_left);
            let query_str = ref_expr.to_query_string();
            let parsed = ParsedQuery::parse(&query_str).expect("generated query must parse");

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

            let tri = parsed.eval_name_only(&name, presence);
            let full = parsed.eval_with_files(&name, &files);
            let reference = ref_expr.brute_force_eval(&name, &files);

            assert_eq!(
                full, reference,
                "eval_with_files diverged from brute-force reference at case {case_idx} ({query_str})"
            );

            match tri {
                Tribool::True => {
                    seen_true += 1;
                    if is_multi {
                        seen_multi_true += 1;
                    }
                    assert!(
                        full,
                        "Kleene returned True but full eval returned false at case {case_idx} ({query_str})"
                    );
                }
                Tribool::False => {
                    seen_false += 1;
                    if is_multi {
                        seen_multi_false += 1;
                    }
                    assert!(
                        !full,
                        "Kleene returned False but full eval returned true at case {case_idx} ({query_str})"
                    );
                }
                Tribool::Unknown => {
                    seen_unknown += 1;
                    assert!(
                        is_multi,
                        "Kleene returned Unknown for FileListPresence::Absent at case {case_idx}"
                    );
                    seen_multi_unknown += 1;
                }
            }
        }

        assert!(seen_true > 0, "expected Tribool::True cases");
        assert!(seen_false > 0, "expected Tribool::False cases");
        assert!(seen_unknown > 0, "expected Tribool::Unknown cases");
        assert!(
            seen_multi_true > 0,
            "expected multi-file Tribool::True cases"
        );
        assert!(
            seen_multi_false > 0,
            "expected multi-file Tribool::False cases"
        );
        assert!(
            seen_multi_unknown > 0,
            "expected multi-file Tribool::Unknown cases"
        );
    }
}
