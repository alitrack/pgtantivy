//! Internal experiment: explicit-corpus scoring and predicate-backed AM ordering.
//! Excluded unless `rank_probe` is enabled. Single terms use the native BM25
//! weight directly; complex scalar queries retain the one-row RAM reference.
use pgrx::prelude::*;
use tantivy::collector::DocSetCollector;
use tantivy::fieldnorm::FieldNormReader;
use tantivy::query::{Bm25Weight, EnableScoring, Query, QueryParser, TermQuery};
use tantivy::schema::{FieldType, IndexRecordOption, Value};
use tantivy::tokenizer::{TokenStream, MAX_TOKEN_LEN};
use tantivy::{doc, DocSet, Index, TERMINATED};

/// Negative corpus BM25; zero for NULL or nonmatching body text.
///
/// Single body terms use Tantivy's corpus BM25 weight and norm codec directly.
/// Complex query weights use a one-document RAM segment with the same schema
/// and tokenizers. Neither path needs the original text to be STORED.
///
/// Not a public API: complex queries still index one RAM document per row;
/// statement-wide searcher pinning and privilege design are not implemented.
#[pg_extern]
fn pgtantivy_rank_probe(
    index_name: String,
    body: Option<String>,
    query: String,
    conjunctive: default!(bool, "false"),
) -> Result<f64, Box<dyn std::error::Error>> {
    score_body(&index_name, body, &query, conjunctive, false)
}

/// Strict test entry: a non-TermQuery cannot silently take the RAM reference.
#[pg_extern]
fn pgtantivy_rank_fast_probe(
    index_name: String,
    body: Option<String>,
    query: String,
    conjunctive: default!(bool, "false"),
) -> Result<f64, Box<dyn std::error::Error>> {
    score_body(&index_name, body, &query, conjunctive, true)
}

fn score_body(
    index_name: &str,
    body: Option<String>,
    query: &str,
    conjunctive: bool,
    require_fast: bool,
) -> Result<f64, Box<dyn std::error::Error>> {
    let idx = crate::lookup(index_name)?;
    let Some(body) = body else {
        return Ok(0.0);
    };
    let body = crate::nfc(&body);
    let searcher = idx.reader.searcher();
    if searcher.num_docs() == 0 {
        return Ok(0.0);
    }
    let mut parser = QueryParser::for_index(&idx.index, vec![idx.body]);
    if conjunctive {
        parser.set_conjunction_by_default();
    }
    let parsed = parser.parse_query(&crate::sanitize(&crate::nfc(query)))?;
    if let Some(score) = direct_term_score(&idx, &searcher, &body, parsed.as_ref())? {
        return Ok(score);
    }
    if require_fast {
        return Err("ranking fast probe requires one analyzed body term with fieldnorms and frequency postings".into());
    }
    // Corpus df / average length are fixed in this weight, rather than taking
    // the meaningless statistics of the one-row RAM index below.
    let weight = parsed.weight(EnableScoring::enabled_from_searcher(&searcher))?;
    let scratch = Index::builder()
        .schema(idx.index.schema())
        .tokenizers(idx.index.tokenizers().clone())
        .create_in_ram()?;
    let mut writer = scratch.writer_with_num_threads(1, 16 * 1024 * 1024)?;
    writer.add_document(doc!(idx.body => body))?;
    writer.commit()?;
    drop(writer);
    let reader = scratch.reader()?;
    let row_searcher = reader.searcher();
    for segment in row_searcher.segment_readers() {
        let mut scorer = weight.scorer(segment, 1.0)?;
        if scorer.doc() != TERMINATED {
            return Ok(-(scorer.score() as f64));
        }
    }
    Ok(0.0)
}

/// Score a single body term with Tantivy's own corpus weight and norm codec.
/// Other query shapes deliberately retain the RAM-segment reference path.
fn direct_term_score(
    idx: &crate::PgIndex,
    searcher: &tantivy::Searcher,
    body: &str,
    parsed: &dyn Query,
) -> Result<Option<f64>, Box<dyn std::error::Error>> {
    let Some(term_query) = parsed.downcast_ref::<TermQuery>() else {
        return Ok(None);
    };
    let term = term_query.term();
    let value = term.value();
    let Some(term_text) = value.as_str() else {
        return Ok(None);
    };
    let schema = idx.index.schema();
    let field = schema.get_field_entry(idx.body);
    let FieldType::Str(options) = field.field_type() else {
        return Ok(None);
    };
    let frequencies = options.get_indexing_options().is_some_and(|options| {
        matches!(options.index_option(), IndexRecordOption::WithFreqs | IndexRecordOption::WithFreqsAndPositions)
    });
    if term.field() != idx.body || !field.has_fieldnorms() || !frequencies {
        return Ok(None);
    }
    let mut analyzer = idx.index.tokenizer_for_field(idx.body)?;
    let mut tokens = analyzer.token_stream(body);
    let mut count: u32 = 0;
    let mut frequency: u32 = 0;
    while tokens.advance() {
        let token = tokens.token();
        // Tantivy drops oversized tokens when indexing. Do not silently
        // truncate input in the new direct scorer: this case fails explicitly.
        if token.text.len() > MAX_TOKEN_LEN {
            return Err(format!("ranking input token exceeds Tantivy MAX_TOKEN_LEN ({MAX_TOKEN_LEN} bytes)").into());
        }
        count = count.checked_add(1).ok_or("ranking token count exceeds u32")?;
        if token.text == term_text {
            frequency = frequency.checked_add(1).ok_or("ranking term frequency exceeds u32")?;
        }
    }
    if frequency == 0 {
        return Ok(Some(0.0));
    }
    let weight = Bm25Weight::for_terms(searcher, std::slice::from_ref(term))?;
    let norm = FieldNormReader::fieldnorm_to_id(count);
    Ok(Some(-(weight.score(norm, frequency) as f64)))
}

/// Experimental ordered AM candidates. The first predicate supplies a superset
/// of rows for all pushed predicates; PG rechecks the entire qual on the heap.
/// All candidates are collected from ONE searcher before returning any TID.
/// No top-k truncation happens before heap visibility or additional filters.
/// Ordering query semantics are OR (matching the scalar probe's default).
pub(crate) fn candidates(
    relname: &str,
    predicate: &str,
    ordering: Option<&str>,
) -> Result<Vec<(u64, f64)>, Box<dyn std::error::Error>> {
    if predicate.is_empty() {
        return Ok(Vec::new());
    }
    let idx = crate::ensure_loaded_index(relname)
        .ok_or_else(|| format!("pgtantivy: could not load index '{relname}'"))?;
    let searcher = idx.reader.searcher();
    let mut parser = QueryParser::for_index(&idx.index, vec![idx.body]);
    parser.set_conjunction_by_default();
    let query = parser.parse_query(&crate::sanitize(&crate::nfc(predicate)))?;
    let set = searcher.search(&query, &DocSetCollector)?;
    let cap = crate::max_scan_rows();
    if cap > 0 && set.len() > cap as usize {
        return Err(format!(
            "pgtantivy: scan matched {} rows, more than pgtantivy.max_scan_rows = {}; narrow the query or raise the setting (0 = unlimited)",
            set.len(), cap
        ).into());
    }
    let ctid_field = idx.index.schema().get_field("ctid")?;
    let mut addresses: Vec<_> = set.into_iter().collect();
    addresses.sort_by_key(|a| (a.segment_ord, a.doc_id));
    let mut rows = Vec::with_capacity(addresses.len());
    let rank_query = ordering.map(|q| {
        QueryParser::for_index(&idx.index, vec![idx.body])
            .parse_query(&crate::sanitize(&crate::nfc(q)))
    }).transpose()?;
    let weight = rank_query.as_ref().map(|q| {
        q.weight(EnableScoring::enabled_from_searcher(&searcher))
    }).transpose()?;
    for (ordinal, segment) in searcher.segment_readers().iter().enumerate() {
        let mut scorer = weight.as_ref().map(|w| w.scorer(segment, 1.0)).transpose()?;
        for address in addresses.iter().filter(|a| a.segment_ord as usize == ordinal) {
            let score = match scorer.as_mut() {
                Some(s) => {
                    // Sparse rank postings may already be ahead of this
                    // predicate candidate. DocSet::seek requires a forward
                    // target; do not seek backwards or on an equal position.
                    if s.doc() < address.doc_id {
                        s.seek(address.doc_id);
                    }
                    if s.doc() == address.doc_id {
                        -(s.score() as f64)
                    } else {
                        0.0
                    }
                }
                None => 0.0,
            };
            let doc: tantivy::TantivyDocument = searcher.doc(*address)?;
            let ctid = doc.get_first(ctid_field).and_then(|v| v.as_u64())
                .ok_or("pgtantivy: ranked candidate has no stored ctid")?;
            rows.push((ctid, score));
        }
    }
    rows.sort_by(|a, b| a.1.total_cmp(&b.1).then(a.0.cmp(&b.0)));
    Ok(rows)
}
