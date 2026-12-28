//! Compiles validated [`ParsedQuery`] boolean ASTs into Tantivy [`Query`] trees.

use tantivy::Term;
use tantivy::query::{AllQuery, BooleanQuery, BoostQuery, Occur, PhraseQuery, Query, TermQuery};
use tantivy::schema::{Field, IndexRecordOption};

use crate::error::SearchError;
use crate::query::{CompiledTerm, MAX_EFFECTIVE_BOOST, ParsedQuery, QueryExpr, QueryField};
use crate::tokenizer::{EmittedToken, TokenizerConfig, tokenize_query_term};

/// Hard cap on total Tantivy posting-list clauses emitted across `name` and `files`
/// by a single compiled query (closing phrase-expansion `DoS` vectors).
pub const MAX_COMPILED_CLAUSES: usize = 1_024;

/// Tantivy schema field handles shared by index construction, query compilation, and search.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SearchFields {
    /// Indexed `name` text field (`WithFreqsAndPositions`).
    pub name: Field,
    /// Indexed `files` text field (`WithFreqsAndPositions`).
    pub files: Field,
    /// Fast `u64` `torrent_id` field (`FAST`).
    pub torrent_id: Field,
}

/// Collapses arbitrary `NOT NOT ...` chains to `(negated, inner)`.
#[must_use]
pub(crate) fn peel_nots(mut expr: &QueryExpr) -> (bool, &QueryExpr) {
    let mut negated = false;
    while let QueryExpr::Not(inner) = expr {
        negated = !negated;
        expr = inner;
    }
    (negated, expr)
}

/// Compiles a validated [`ParsedQuery`] into a Tantivy [`Query`] over `fields.name` and
/// `fields.files`, enforcing [`MAX_COMPILED_CLAUSES`] and fail-fast unindexable term checks.
///
/// When `name_boost` is `Some(boost)` (`IndexedRanked` mode), `fields.name` subqueries are wrapped
/// in [`BoostQuery`] and [`TermQuery`] requests [`IndexRecordOption::WithFreqs`] for BM25 scoring.
/// When `name_boost` is `None` (`IndexedStream` mode), [`TermQuery`] uses
/// [`IndexRecordOption::Basic`].
///
/// # Errors
///
/// Returns [`SearchError::UnindexableQueryTerm`] if any leaf term produces zero tokens or
/// contains an oversized token, or [`SearchError::QueryTooComplex`] if total emitted posting-list
/// clauses across both fields exceed [`MAX_COMPILED_CLAUSES`].
pub fn compile_query(
    parsed: &ParsedQuery,
    fields: &SearchFields,
    tokenizer_cfg: &TokenizerConfig,
    name_boost: Option<f32>,
) -> Result<Box<dyn Query>, SearchError> {
    let mut ctx = CompileCtx {
        fields,
        tokenizer_cfg,
        name_boost,
        compiled_clauses: 0,
    };
    ctx.compile_expr(parsed.root(), 1.0, None)
}

struct CompileCtx<'a> {
    fields: &'a SearchFields,
    tokenizer_cfg: &'a TokenizerConfig,
    name_boost: Option<f32>,
    compiled_clauses: usize,
}

impl CompileCtx<'_> {
    fn compile_expr(
        &mut self,
        expr: &QueryExpr,
        effective_boost: f32,
        active_field: Option<QueryField>,
    ) -> Result<Box<dyn Query>, SearchError> {
        match expr {
            QueryExpr::Term(term) => self.compile_term(term.raw(), effective_boost, active_field),
            QueryExpr::Field { field, child } => {
                self.compile_expr(child, effective_boost, Some(*field))
            }
            QueryExpr::Boost { weight, child } => {
                let next_boost = if self.name_boost.is_some() {
                    (effective_boost * weight.get()).clamp(f32::MIN_POSITIVE, MAX_EFFECTIVE_BOOST)
                } else {
                    effective_boost
                };
                self.compile_expr(child, next_boost, active_field)
            }
            QueryExpr::Not(_) => {
                let (negated, inner) = peel_nots(expr);
                let inner_boost = if negated { 1.0 } else { effective_boost };
                let inner_q = self.compile_expr(inner, inner_boost, active_field)?;
                if negated {
                    Ok(Box::new(BooleanQuery::new(vec![
                        (Occur::Must, Box::new(AllQuery)),
                        (Occur::MustNot, inner_q),
                    ])))
                } else {
                    Ok(inner_q)
                }
            }
            QueryExpr::And(children) => self.compile_and(children, effective_boost, active_field),
            QueryExpr::Or(children) => {
                let bq = self.compile_should_boolean(children, effective_boost, active_field)?;
                Ok(Box::new(bq))
            }
            QueryExpr::Any {
                min_match,
                children,
            } => {
                let mut bq =
                    self.compile_should_boolean(children, effective_boost, active_field)?;
                bq.set_minimum_number_should_match(*min_match);
                Ok(Box::new(bq))
            }
            QueryExpr::Near { slop, terms } => {
                self.compile_near(*slop, terms, effective_boost, active_field)
            }
        }
    }

    fn compile_and(
        &mut self,
        children: &[QueryExpr],
        effective_boost: f32,
        active_field: Option<QueryField>,
    ) -> Result<Box<dyn Query>, SearchError> {
        let mut subqueries = Vec::with_capacity(children.len() + 1);
        let mut has_must = false;
        for child in children {
            let (negated, inner) = peel_nots(child);
            let child_boost = if negated { 1.0 } else { effective_boost };
            let sub = self.compile_expr(inner, child_boost, active_field)?;
            if negated {
                subqueries.push((Occur::MustNot, sub));
            } else {
                has_must = true;
                subqueries.push((Occur::Must, sub));
            }
        }
        if !has_must {
            subqueries.insert(0, (Occur::Must, Box::new(AllQuery)));
        }
        Ok(Box::new(BooleanQuery::new(subqueries)))
    }

    fn compile_should_boolean(
        &mut self,
        children: &[QueryExpr],
        effective_boost: f32,
        active_field: Option<QueryField>,
    ) -> Result<BooleanQuery, SearchError> {
        let mut subqueries = Vec::with_capacity(children.len());
        for child in children {
            let sub = self.compile_expr(child, effective_boost, active_field)?;
            subqueries.push((Occur::Should, sub));
        }
        Ok(BooleanQuery::new(subqueries))
    }

    fn record_clauses(
        &mut self,
        token_count: usize,
        active_field: Option<QueryField>,
    ) -> Result<(), SearchError> {
        let field_multiplier = match active_field {
            None => 2,
            Some(QueryField::Name | QueryField::Files) => 1,
        };
        let added = token_count.saturating_mul(field_multiplier);
        self.compiled_clauses = self.compiled_clauses.saturating_add(added);
        if self.compiled_clauses > MAX_COMPILED_CLAUSES {
            return Err(SearchError::QueryTooComplex {
                clauses: self.compiled_clauses,
                max: MAX_COMPILED_CLAUSES,
            });
        }
        Ok(())
    }

    fn emit_scoped_field_queries(
        &self,
        effective_boost: f32,
        active_field: Option<QueryField>,
        build_for_field: impl Fn(Field) -> Box<dyn Query>,
    ) -> Box<dyn Query> {
        match active_field {
            None => {
                let name_q = maybe_wrap_boost(
                    build_for_field(self.fields.name),
                    self.name_boost.map(|nb| effective_boost * nb),
                );
                let files_q = maybe_wrap_boost(
                    build_for_field(self.fields.files),
                    self.name_boost.map(|_| effective_boost),
                );
                Box::new(BooleanQuery::union(vec![name_q, files_q]))
            }
            Some(QueryField::Name) => maybe_wrap_boost(
                build_for_field(self.fields.name),
                self.name_boost.map(|nb| effective_boost * nb),
            ),
            Some(QueryField::Files) => maybe_wrap_boost(
                build_for_field(self.fields.files),
                self.name_boost.map(|_| effective_boost),
            ),
        }
    }

    fn compile_term(
        &mut self,
        raw: &str,
        effective_boost: f32,
        active_field: Option<QueryField>,
    ) -> Result<Box<dyn Query>, SearchError> {
        let tokens = tokenize_query_term(raw, self.tokenizer_cfg)?;
        self.record_clauses(tokens.len(), active_field)?;

        let term_record_option = if self.name_boost.is_some() {
            IndexRecordOption::WithFreqs
        } else {
            IndexRecordOption::Basic
        };

        Ok(
            self.emit_scoped_field_queries(effective_boost, active_field, |field| {
                build_field_query(field, &tokens, term_record_option)
            }),
        )
    }

    fn compile_near(
        &mut self,
        slop: u32,
        terms: &[CompiledTerm],
        effective_boost: f32,
        active_field: Option<QueryField>,
    ) -> Result<Box<dyn Query>, SearchError> {
        let mut combined: Vec<(usize, String)> = Vec::new();
        let mut base_pos = 0_usize;

        for term in terms {
            let tokens = tokenize_query_term(term.raw(), self.tokenizer_cfg)?;
            let first = tokens[0].position;
            let last = tokens[tokens.len() - 1].position;
            for tok in tokens {
                combined.push((base_pos + (tok.position - first), tok.text));
            }
            base_pos = base_pos.saturating_add((last - first) + 1);
        }

        self.record_clauses(combined.len(), active_field)?;

        Ok(
            self.emit_scoped_field_queries(effective_boost, active_field, |field| {
                let field_terms = combined
                    .iter()
                    .map(|(pos, text)| (*pos, Term::from_field_text(field, text)))
                    .collect();
                let mut pq = PhraseQuery::new_with_offset(field_terms);
                pq.set_slop(slop);
                Box::new(pq)
            }),
        )
    }
}

fn maybe_wrap_boost(raw_q: Box<dyn Query>, boost: Option<f32>) -> Box<dyn Query> {
    let Some(weight) = boost else {
        return raw_q;
    };
    let clamped = weight.clamp(f32::MIN_POSITIVE, MAX_EFFECTIVE_BOOST);
    if (clamped - 1.0).abs() > f32::EPSILON {
        Box::new(BoostQuery::new(raw_q, clamped))
    } else {
        raw_q
    }
}

fn build_field_query(
    field: Field,
    tokens: &[EmittedToken],
    term_record_option: IndexRecordOption,
) -> Box<dyn Query> {
    if tokens.len() == 1 {
        return Box::new(TermQuery::new(
            Term::from_field_text(field, &tokens[0].text),
            term_record_option,
        ));
    }

    let first_pos = tokens[0].position;
    let terms = tokens
        .iter()
        .map(|tok| {
            (
                tok.position.saturating_sub(first_pos),
                Term::from_field_text(field, &tok.text),
            )
        })
        .collect();
    Box::new(PhraseQuery::new_with_offset(terms))
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;

    use bt_protocol::metainfo::TorrentFile;
    use tantivy::collector::TopDocs;
    use tantivy::schema::{FAST, IndexRecordOption, Schema, TextFieldIndexing, TextOptions};
    use tantivy::{Index, TantivyDocument};

    use super::*;
    use crate::tokenizer::{build_pre_tokenized_files, build_pre_tokenized_name};

    struct TestCorpus {
        index: Index,
        fields: SearchFields,
        cfg: TokenizerConfig,
    }

    impl TestCorpus {
        fn build(docs: &[(u64, &str, &[&str])]) -> Self {
            let cfg = TokenizerConfig {
                max_name_tokens: NonZeroUsize::new(256).unwrap(),
                max_file_tokens: NonZeroUsize::new(2_048).unwrap(),
                max_token_bytes: NonZeroUsize::new(64).unwrap(),
            };
            let mut builder = Schema::builder();
            let text_opts = TextOptions::default().set_indexing_options(
                TextFieldIndexing::default()
                    .set_index_option(IndexRecordOption::WithFreqsAndPositions),
            );
            let name = builder.add_text_field("name", text_opts.clone());
            let files = builder.add_text_field("files", text_opts);
            let torrent_id = builder.add_u64_field("torrent_id", FAST);
            let schema = builder.build();
            let fields = SearchFields {
                name,
                files,
                torrent_id,
            };

            let index = Index::create_in_ram(schema);
            let mut writer = index
                .writer_with_num_threads(1, 20_000_000)
                .expect("writer");
            for &(id, doc_name, file_paths) in docs {
                let torrent_files: Vec<TorrentFile> = file_paths
                    .iter()
                    .enumerate()
                    .map(|(i, p)| TorrentFile {
                        path: (*p).to_owned(),
                        size: 1_000 - u64::try_from(i).unwrap_or(0),
                    })
                    .collect();
                let mut doc = TantivyDocument::new();
                doc.add_pre_tokenized_text(name, build_pre_tokenized_name(doc_name, &cfg));
                doc.add_pre_tokenized_text(files, build_pre_tokenized_files(&torrent_files, &cfg));
                doc.add_u64(torrent_id, id);
                writer.add_document(doc).expect("add doc");
            }
            writer.commit().expect("commit");

            Self { index, fields, cfg }
        }

        fn search_ids(&self, raw_query: &str) -> Vec<u64> {
            let parsed = ParsedQuery::parse(raw_query).expect("parse query");
            let query =
                compile_query(&parsed, &self.fields, &self.cfg, None).expect("compile query");
            let reader = self.index.reader().expect("reader");
            let searcher = reader.searcher();
            let top = searcher
                .search(&query, &TopDocs::with_limit(50).order_by_score())
                .expect("search");
            let mut ids: Vec<u64> = top
                .into_iter()
                .map(|(_, addr)| {
                    let seg = searcher.segment_reader(addr.segment_ord);
                    seg.fast_fields()
                        .u64("torrent_id")
                        .expect("u64 fast field")
                        .first(addr.doc_id)
                        .expect("id present")
                })
                .collect();
            ids.sort_unstable();
            ids
        }

        fn search_ranked(&self, raw_query: &str, name_boost: f32) -> Vec<(f32, u64)> {
            let parsed = ParsedQuery::parse(raw_query).expect("parse query");
            let query = compile_query(&parsed, &self.fields, &self.cfg, Some(name_boost))
                .expect("compile query");
            let reader = self.index.reader().expect("reader");
            let searcher = reader.searcher();
            let top = searcher
                .search(&query, &TopDocs::with_limit(50).order_by_score())
                .expect("search");
            top.into_iter()
                .map(|(score, addr)| {
                    let seg = searcher.segment_reader(addr.segment_ord);
                    let id = seg
                        .fast_fields()
                        .u64("torrent_id")
                        .expect("u64 fast field")
                        .first(addr.doc_id)
                        .expect("id present");
                    (score, id)
                })
                .collect()
        }
    }

    #[test]
    fn boolean_operators_double_negation_and_cross_field_semantics() {
        let corpus = TestCorpus::build(&[
            (1, "ubuntu 24.04 desktop", &["ubuntu-24.04.iso"]),
            (2, "debian live", &["debian.iso", "SHA256SUMS"]),
            (3, "arch linux", &["arch.iso", "checksum.txt"]),
            (4, "fedora workstation", &["fedora.iso"]),
        ]);

        // Cross-field AND: "linux" in name, "checksum" in files -> doc 3.
        assert_eq!(corpus.search_ids("linux AND checksum"), vec![3]);
        assert_eq!(corpus.search_ids("ubuntu AND iso"), vec![1]);

        // OR
        assert_eq!(corpus.search_ids("ubuntu OR fedora"), vec![1, 4]);

        // NOT, NOT NOT, standalone NOT, and a OR NOT b
        assert_eq!(corpus.search_ids("NOT checksum"), vec![1, 2, 4]);
        assert_eq!(corpus.search_ids("NOT NOT ubuntu"), vec![1]);
        assert_eq!(corpus.search_ids("arch AND NOT NOT checksum"), vec![3]);
        assert_eq!(corpus.search_ids("NOT (ubuntu OR fedora)"), vec![2, 3]);
        assert_eq!(corpus.search_ids("NOT (arch AND checksum)"), vec![1, 2, 4]);
        assert_eq!(corpus.search_ids("fedora OR NOT ubuntu"), vec![2, 3, 4]);

        // All-negated AND exercises the `!has_must` AllQuery branch.
        assert_eq!(corpus.search_ids("NOT ubuntu AND NOT fedora"), vec![2, 3]);
        assert_eq!(corpus.search_ids("NOT ubuntu AND NOT NOT arch"), vec![3]);

        // Empty corpus handles positive and standalone negated queries cleanly.
        let empty = TestCorpus::build(&[]);
        assert_eq!(empty.search_ids("ubuntu"), Vec::<u64>::new());
        assert_eq!(empty.search_ids("NOT ubuntu"), Vec::<u64>::new());
    }

    #[test]
    fn strided_cjk_phrases_punctuation_splitting_diacritics_and_file_gaps() {
        let corpus = TestCorpus::build(&[
            (1, "進撃の巨人 1080p", &["ep01/進撃の巨人.mkv"]),
            (2, "影.2018.1080p", &["影.mkv"]),
            (3, "影子.2018.1080p", &["影子.mkv"]),
            (4, "甲乙 丙丁", &["dir1/甲乙", "dir2/丙丁"]),
            (5, "甲乙丙丁", &["甲乙丙丁.mkv"]),
            (6, "甲乙丙 丁戊", &["甲乙丙.mkv"]),
            (7, "甲乙丙丁戊", &["甲乙丙丁戊.mkv"]),
            (8, "ubuntu-24.04", &["24/04/readme.txt"]),
            (9, "ubuntu 24 04", &["ubuntu.iso"]),
            (10, "ubuntu 24 foo 04", &["ubuntu.iso"]),
            (11, "Re:Zero kara", &["re/zero.mkv"]),
            (12, "re foo zero", &["other.mkv"]),
            (13, "Pokémon İstanbul 論壇", &["社區/test.mkv"]),
            (14, "unrelated pack", &["24/04/readme.txt", "re/zero.mkv"]),
        ]);

        // Strided CJK and Trad <-> Simp equivalence
        assert_eq!(corpus.search_ids("進撃の巨人"), vec![1]);
        assert_eq!(corpus.search_ids("进击の巨人"), vec![1]);
        assert_eq!(corpus.search_ids("\"進撃の巨人 1080p\""), vec![1]);

        // Single-char CJK precision
        assert_eq!(corpus.search_ids("影"), vec![2]);
        assert_eq!(corpus.search_ids("影子"), vec![3]);

        // Mode-A position spacing prevents false phrase matches across whitespace or dirs
        assert_eq!(corpus.search_ids("甲乙丙丁"), vec![5, 7]);
        assert_eq!(corpus.search_ids("\"甲乙 丙丁\""), vec![4]);
        assert_eq!(corpus.search_ids("甲乙丙丁戊"), vec![7]);
        assert_eq!(corpus.search_ids("\"甲乙丙 丁戊\""), vec![6]);

        // Single-term punctuation splits into adjacent phrase (matches 24.04 and "24 04",
        // rejects "24 foo 04" and cross-directory "24/04")
        assert_eq!(corpus.search_ids("24.04"), vec![8, 9]);
        assert_eq!(corpus.search_ids("re:zero"), vec![11]);

        // Latin diacritics & Trad->Simp across name + files
        assert_eq!(
            corpus.search_ids("pokemon AND istanbul AND 论坛 AND 社区"),
            vec![13]
        );

        // Cross-file-component phrase does NOT match across FILE_COMPONENT_POSITION_GAP
        // (Doc 14 has "24/04/readme.txt" and "re/zero.mkv" without matching name).
        assert_eq!(corpus.search_ids("\"re zero\""), vec![11]);
        assert_eq!(corpus.search_ids("\"dir1 dir2\""), Vec::<u64>::new());
        assert_eq!(corpus.search_ids("\"dir1 甲乙\""), Vec::<u64>::new());
        assert!(!corpus.search_ids("24.04").contains(&14));
        assert!(!corpus.search_ids("re:zero").contains(&14));
    }

    #[test]
    fn name_boost_outranks_identical_files_match() {
        let corpus = TestCorpus::build(&[
            (1, "random pack", &["ubuntu/ubuntu_file.iso"]),
            (2, "ubuntu", &["data.bin"]),
        ]);
        let ranked = corpus.search_ranked("ubuntu", 2.5);
        assert_eq!(ranked.len(), 2);
        assert_eq!(ranked[0].1, 2);
        assert_eq!(ranked[1].1, 1);
        assert!(ranked[0].0 > ranked[1].0);
    }

    #[test]
    fn fail_fast_unindexable_terms_and_clause_limit_boundaries() {
        let corpus = TestCorpus::build(&[(1, "alpha", &["beta"])]);

        // Zero-token punctuation terms fail fast.
        for bad in ["\"---\"", "\".\"", "\"   \"", "alpha AND \"...\""] {
            let parsed = ParsedQuery::parse(bad).expect("parses lexically");
            assert!(
                matches!(
                    compile_query(&parsed, &corpus.fields, &corpus.cfg, None),
                    Err(SearchError::UnindexableQueryTerm { .. })
                ),
                "expected UnindexableQueryTerm for {bad}"
            );
        }

        // Oversized token fails fast.
        let oversized = "a".repeat(65);
        let parsed_over = ParsedQuery::parse(&oversized).unwrap();
        assert!(matches!(
            compile_query(&parsed_over, &corpus.fields, &corpus.cfg, None),
            Err(SearchError::UnindexableQueryTerm { .. })
        ));

        // Exact MAX_COMPILED_CLAUSES boundary (1024 passes, 1026 fails):
        // 1) Multi-term: 16 quoted terms * 32 words * 2 fields = 1024 clauses.
        let words_32 = (0..32)
            .map(|i| format!("w{i}"))
            .collect::<Vec<_>>()
            .join(" ");
        let exact_multi = (0..16)
            .map(|_| format!("\"{words_32}\""))
            .collect::<Vec<_>>()
            .join(" OR ");
        let parsed_exact_multi = ParsedQuery::parse(&exact_multi).unwrap();
        assert!(compile_query(&parsed_exact_multi, &corpus.fields, &corpus.cfg, None).is_ok());

        let over_multi = format!("{exact_multi} OR extra");
        let parsed_over_multi = ParsedQuery::parse(&over_multi).unwrap();
        assert!(matches!(
            compile_query(&parsed_over_multi, &corpus.fields, &corpus.cfg, None),
            Err(SearchError::QueryTooComplex {
                clauses: 1_026,
                max: MAX_COMPILED_CLAUSES
            })
        ));

        // 2) Single huge CJK phrase DoS: L=1024 -> 512 strided bigrams * 2 = 1024 (passes);
        // L=1026 -> 513 strided bigrams * 2 = 1026 (fails).
        let exact_cjk = "影".repeat(1_024);
        let parsed_exact_cjk = ParsedQuery::parse(&exact_cjk).unwrap();
        assert!(compile_query(&parsed_exact_cjk, &corpus.fields, &corpus.cfg, None).is_ok());

        let over_cjk = "影".repeat(1_026);
        let parsed_over_cjk = ParsedQuery::parse(&over_cjk).unwrap();
        assert!(matches!(
            compile_query(&parsed_over_cjk, &corpus.fields, &corpus.cfg, None),
            Err(SearchError::QueryTooComplex {
                clauses: 1_026,
                max: MAX_COMPILED_CLAUSES
            })
        ));
    }

    #[test]
    fn peel_nots_collapses_nested_nots() {
        let q1 = ParsedQuery::parse("NOT NOT a").unwrap();
        assert!(!peel_nots(q1.root()).0);

        let q2 = ParsedQuery::parse("NOT NOT NOT a").unwrap();
        assert!(peel_nots(q2.root()).0);
    }

    #[test]
    fn field_scoped_queries_and_clause_budget() {
        let corpus = TestCorpus::build(&[
            (1, "ubuntu 24.04", &["readme.txt", "data.bin"]),
            (2, "random pack", &["ubuntu/ubuntu_file.iso", "notes.txt"]),
            (3, "alpha beta", &["gamma/delta.mkv"]),
            (4, "gamma delta", &["alpha/beta.mkv"]),
        ]);

        // Field isolation: `name:` matches only name, `files:` matches only files.
        assert_eq!(corpus.search_ids("name:ubuntu"), vec![1]);
        assert_eq!(corpus.search_ids("files:ubuntu"), vec![2]);
        assert_eq!(corpus.search_ids("name:(alpha AND beta)"), vec![3]);
        assert_eq!(corpus.search_ids("files:(gamma AND delta)"), vec![3]);
        assert_eq!(corpus.search_ids("name:alpha AND files:delta"), vec![3]);
        assert_eq!(corpus.search_ids("name:gamma OR files:beta"), vec![4]);

        // Ranked name_boost applies to `name:` and not `files:`.
        let ranked = corpus.search_ranked("name:ubuntu OR files:ubuntu", 2.5);
        assert_eq!(ranked.len(), 2);
        assert_eq!(ranked[0].1, 1);
        assert_eq!(ranked[1].1, 2);
        assert!(ranked[0].0 > ranked[1].0);

        // Explicitly verify `files:` score invariance and `name:` score scaling with `name_boost`.
        let files_boost_1 = corpus.search_ranked("files:ubuntu", 1.0);
        let files_boost_4 = corpus.search_ranked("files:ubuntu", 4.0);
        assert_eq!(files_boost_1.len(), 1);
        assert_eq!(files_boost_4.len(), 1);
        assert!((files_boost_1[0].0 - files_boost_4[0].0).abs() <= f32::EPSILON);

        let name_boost_1 = corpus.search_ranked("name:ubuntu", 1.0);
        let name_boost_4 = corpus.search_ranked("name:ubuntu", 4.0);
        assert_eq!(name_boost_1.len(), 1);
        assert_eq!(name_boost_4.len(), 1);
        assert!(name_boost_4[0].0 > name_boost_1[0].0);

        // Clause budget is halved for field-scoped queries:
        // L=1026 CJK produces 513 strided bigrams -> 1026 clauses unscoped (fails),
        // 513 clauses under `name:` or `files:` (succeeds).
        let cjk_513 = "影".repeat(1_026);
        let unscoped = ParsedQuery::parse(&cjk_513).unwrap();
        assert!(matches!(
            compile_query(&unscoped, &corpus.fields, &corpus.cfg, None),
            Err(SearchError::QueryTooComplex {
                clauses: 1_026,
                max: MAX_COMPILED_CLAUSES
            })
        ));
        let name_scoped = ParsedQuery::parse(&format!("name:{cjk_513}")).unwrap();
        assert!(compile_query(&name_scoped, &corpus.fields, &corpus.cfg, None).is_ok());
        let files_scoped = ParsedQuery::parse(&format!("files:{cjk_513}")).unwrap();
        assert!(compile_query(&files_scoped, &corpus.fields, &corpus.cfg, None).is_ok());

        // Single-field exact boundary: 1024 clauses passes, 1025 fails.
        let words_32 = (0..32)
            .map(|i| format!("w{i}"))
            .collect::<Vec<_>>()
            .join(" ");
        let clauses_1024 = (0..32)
            .map(|_| format!("\"{words_32}\""))
            .collect::<Vec<_>>()
            .join(" OR ");
        let exact_single_field = ParsedQuery::parse(&format!("name:({clauses_1024})")).unwrap();
        assert!(compile_query(&exact_single_field, &corpus.fields, &corpus.cfg, None).is_ok());

        let over_single_field =
            ParsedQuery::parse(&format!("name:({clauses_1024} OR extra)")).unwrap();
        assert!(matches!(
            compile_query(&over_single_field, &corpus.fields, &corpus.cfg, None),
            Err(SearchError::QueryTooComplex {
                clauses: 1_025,
                max: MAX_COMPILED_CLAUSES
            })
        ));
    }

    #[test]
    fn any_k_of_n_queries_and_clause_budget() {
        let corpus = TestCorpus::build(&[
            (1, "ubuntu debian", &["arch.iso"]),
            (2, "ubuntu", &["fedora.iso"]),
            (3, "ubuntu debian arch", &["fedora.iso"]),
            (4, "random", &["ubuntu.iso", "debian.iso", "arch.iso"]),
            (5, "ubuntu", &["debian.iso"]),
        ]);

        // Thresholds 1, 2, 3 across 3 clauses.
        assert_eq!(
            corpus.search_ids("ANY@1(ubuntu debian arch)"),
            vec![1, 2, 3, 4, 5]
        );
        assert_eq!(
            corpus.search_ids("ANY@2(ubuntu debian arch)"),
            vec![1, 3, 4, 5]
        );
        assert_eq!(
            corpus.search_ids("ANY@3(ubuntu debian arch)"),
            vec![1, 3, 4]
        );

        // Field-scoped ANY@2.
        assert_eq!(
            corpus.search_ids("name:ANY@2(ubuntu debian arch)"),
            vec![1, 3]
        );
        assert_eq!(
            corpus.search_ids("files:ANY@2(ubuntu debian arch)"),
            vec![4]
        );
        assert_eq!(
            corpus.search_ids("ANY@2(name:ubuntu files:debian files:fedora)"),
            vec![2, 3, 5]
        );

        // Clause budget enforcement inside ANY@N(...).
        let words_32 = (0..32)
            .map(|i| format!("w{i}"))
            .collect::<Vec<_>>()
            .join(" ");
        let clauses_16 = (0..16)
            .map(|_| format!("\"{words_32}\""))
            .collect::<Vec<_>>()
            .join(" ");
        let ok_any = ParsedQuery::parse(&format!("ANY@2({clauses_16})")).unwrap();
        assert!(compile_query(&ok_any, &corpus.fields, &corpus.cfg, None).is_ok());

        let over_any = ParsedQuery::parse(&format!("ANY@2({clauses_16} extra)")).unwrap();
        assert!(matches!(
            compile_query(&over_any, &corpus.fields, &corpus.cfg, None),
            Err(SearchError::QueryTooComplex {
                clauses: 1_026,
                max: MAX_COMPILED_CLAUSES
            })
        ));
    }

    #[test]
    fn boost_ranked_ordering_stream_invariance_and_clamping() {
        let corpus = TestCorpus::build(&[
            (1, "ubuntu release", &["data.bin"]),
            (2, "debian release", &["data.bin"]),
            (3, "pack", &["ubuntu.iso"]),
        ]);

        // Boost flips ranked ordering cleanly.
        let r1 = corpus.search_ranked("ubuntu^10 OR debian^0.1", 2.0);
        assert_eq!(
            r1.iter().map(|&(_, id)| id).collect::<Vec<_>>(),
            vec![1, 3, 2]
        );
        let r2 = corpus.search_ranked("ubuntu^0.1 OR debian^10", 2.0);
        assert_eq!(
            r2.iter().map(|&(_, id)| id).collect::<Vec<_>>(),
            vec![2, 1, 3]
        );

        // Field-scoped boost: `files:ubuntu^10` boosts files match; `name:ubuntu^3` scales name score.
        let r3 = corpus.search_ranked("name:ubuntu^0.1 OR files:ubuntu^100", 2.0);
        assert_eq!(r3.iter().map(|&(_, id)| id).collect::<Vec<_>>(), vec![3, 1]);
        let name_b1 = corpus.search_ranked("name:ubuntu", 2.0);
        let name_b3 = corpus.search_ranked("name:ubuntu^3", 2.0);
        assert!(name_b3[0].0 > name_b1[0].0);

        // IndexedStream ignores boosts (identical query set and no BoostQuery overhead).
        assert_eq!(corpus.search_ids("ubuntu^10 OR debian^0.1"), vec![1, 2, 3]);
        assert_eq!(
            corpus.search_ids("ANY@2(ubuntu^5 release^0.2 debian^10)"),
            vec![1, 2]
        );

        // 20-deep nested `^100` clamps to MAX_EFFECTIVE_BOOST = 10_000.0 (no INFINITY/NaN BM25).
        let nested_20 = format!("{}ubuntu{}", "(".repeat(20), ")^100".repeat(20));
        let ranked_20 = corpus.search_ranked(&nested_20, 2.0);
        assert_eq!(ranked_20.len(), 2);
        for (score, _) in ranked_20 {
            assert!(score.is_finite(), "expected finite BM25 score, got {score}");
            assert!(score > 0.0, "expected positive BM25 score, got {score}");
        }
    }

    #[test]
    fn near_compilation_clause_budgets_and_unindexable_terms() {
        let corpus = TestCorpus::build(&[
            (1, "a x b x c", &["alpha beta"]),
            (2, "a x b c", &["dir1/alpha", "dir2/beta"]),
            (3, "b a", &["data.bin"]),
            (4, "進撃の巨人", &["data.bin"]),
        ]);

        // Unindexable inner term fails fast.
        let unindexable = ParsedQuery::parse(r#"NEAR@2(ubuntu "!!!")"#).unwrap();
        assert!(matches!(
            compile_query(&unindexable, &corpus.fields, &corpus.cfg, None),
            Err(SearchError::UnindexableQueryTerm { .. })
        ));

        // Exact clause budget under `name:NEAR@2(...)`: 1024 ok, 1025 fails.
        let phrase_32 = format!("\"{}\"", vec!["a"; 32].join(" "));
        let terms_32 = vec![phrase_32.as_str(); 32].join(" ");
        let exact_near = ParsedQuery::parse(&format!("name:NEAR@2({terms_32})")).unwrap();
        assert!(compile_query(&exact_near, &corpus.fields, &corpus.cfg, None).is_ok());

        let over_near = ParsedQuery::parse(&format!("name:NEAR@2({terms_32} extra)")).unwrap();
        assert!(matches!(
            compile_query(&over_near, &corpus.fields, &corpus.cfg, None),
            Err(SearchError::QueryTooComplex {
                clauses: 1_025,
                max: MAX_COMPILED_CLAUSES
            })
        ));

        // Unscoped `NEAR@2(...)` doubles clause count (513 * 2 = 1026 fails).
        let terms_16 = vec![phrase_32.as_str(); 16].join(" ");
        let over_unscoped = ParsedQuery::parse(&format!("NEAR@2({terms_16} extra)")).unwrap();
        assert!(matches!(
            compile_query(&over_unscoped, &corpus.fields, &corpus.cfg, None),
            Err(SearchError::QueryTooComplex {
                clauses: 1_026,
                max: MAX_COMPILED_CLAUSES
            })
        ));

        // Ranked mode matches expected docs for basic NEAR queries.
        let ranked_abc = corpus.search_ranked("NEAR@1(a b c)", 2.0);
        assert_eq!(
            ranked_abc.iter().map(|&(_, id)| id).collect::<Vec<_>>(),
            vec![2]
        );
        let ranked_swap_1 = corpus.search_ranked("NEAR@1(a b)", 2.0);
        let mut ids_swap_1: Vec<u64> = ranked_swap_1.iter().map(|&(_, id)| id).collect();
        ids_swap_1.sort_unstable();
        assert_eq!(ids_swap_1, vec![1, 2]);
        let ranked_swap_2 = corpus.search_ranked("NEAR@2(a b)", 2.0);
        let mut ids_swap_2: Vec<u64> = ranked_swap_2.iter().map(|&(_, id)| id).collect();
        ids_swap_2.sort_unstable();
        assert_eq!(ids_swap_2, vec![1, 2, 3]);
        assert_eq!(corpus.search_ranked("NEAR@2(進撃 巨人)", 2.0)[0].1, 4);
        assert_eq!(
            corpus
                .search_ranked("files:NEAR@20(alpha beta)", 2.0)
                .into_iter()
                .map(|(_, id)| id)
                .collect::<Vec<_>>(),
            vec![1]
        );
    }
}
