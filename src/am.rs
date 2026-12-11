//! P3: index access method — `USING pgtantivy` on a real PG index.
//!
//! MVP scope (clean-room, no pg_search code):
//! - ambuild: full-table scan of the indexed relation, building a tantivy
//!   sidecar index named after the index relation (via relname), with
//!   reloptions text_column / id_column / language.
//! - aminsert: buffers the row and writes it at PRE_COMMIT (ABORT discards), so
//!   a table-backed index keeps up with its table without a trigger.
//! - ambulkdelete: asks VACUUM's callback which ctids are dead and removes
//!   them; amvacuumcleanup stays a no-op.
//! - scan callbacks: minimal, error if used (planner integration is the next
//!   phase; searches go through pgtantivy_load + pgtantivy_search).
//!
//! Storage remains the v0.2 sidecar layout under $PGDATA/pgtantivy/<name>/.
//! WAL/recovery contract unchanged (documented: REINDEX after crash).

use crate::{
    analyzer, index_root, lookup, nfc, now_millis, registry, sanitize,
    write_build_meta, BuildAnchor, PgIndex, JIEBA_TOKENIZER,
};
use pgrx::prelude::*;
use tantivy::collector::DocSetCollector;
use tantivy::query::QueryParser;
use tantivy::schema::{
    IndexRecordOption, TextFieldIndexing, TextOptions, Value, FAST, INDEXED, STORED,
};

// ── handler ──────────────────────────────────────────────────────────────

/// Minimal cost model: query-agnostic constant — BM25 top-N on a tantivy
/// sidecar is sub-ms regardless of table size (mmap + inverted index).
unsafe extern "C-unwind" fn amcostestimate(
    _root: *mut pg_sys::PlannerInfo,
    path: *mut pg_sys::IndexPath,
    _loop_count: f64,
    index_startup_cost: *mut pg_sys::Cost,
    index_total_cost: *mut pg_sys::Cost,
    index_selectivity: *mut pg_sys::Selectivity,
    index_correlation: *mut f64,
    index_pages: *mut f64,
) {
    // Pit #9: a constant cheap cost makes the planner pick this AM even for
    // scans with NO index clauses (e.g. SELECT count(*) FROM t) — the scan
    // then runs with no query key and returns nothing. An AM without usable
    // clauses must price itself out.
    let nclauses = if path.is_null() {
        0
    } else {
        let l = (*path).indexclauses;
        if l.is_null() {
            0
        } else {
            (*l).length
        }
    };
    if nclauses <= 0 {
        *index_startup_cost = f64::MAX / 2.0;
        *index_total_cost = f64::MAX / 2.0;
        *index_selectivity = 1.0;
        *index_correlation = 0.0;
        *index_pages = 0.0;
        return;
    }
    // FTS path is a single in-memory BM25 pass (sub-millisecond, measured 0.2ms
    // on the 100k bench) and returns a small TID set — it should beat a seq
    // scan that runs a per-row substring filter, even at modest selectivity.
    // The earlier 1.0 total_cost was too high: the planner priced the bitmap
    // path above SeqScan+Filter and defaulted to seqscan (cost=0.00..4018),
    // silently routing @@@ to the substring fallback. Price it cheap so a
    // `@@@` query takes the BM25 bitmap path by default.
    *index_startup_cost = 0.01;
    *index_total_cost = 0.5;
    *index_selectivity = 0.01;
    *index_correlation = 0.0;
    *index_pages = 1.0;
}

/// The @@@ operator implementation. Used as (a) the index condition seed that
/// routes `body @@@ 'q'` to our bitmap scan, and (b) the seqscan filter when
/// no index applies (the planner prefers seqscan for `LIMIT` plans). (b) must
/// therefore be a *correct* membership test, not just a cheap seed — the old
/// `l.contains(&r)` treated the whole query as one literal, so a multi-word
/// query like '量子 计算' never matched '…量子…计算…' and `WHERE @@@ … LIMIT n`
/// silently returned 0 rows (measured on the 100k bench).
#[pg_extern]
fn pgtantivy_match(left: String, right: String) -> bool {
    // The heap recheck for `@@@` (see amgetbitmap): a row passes if *any*
    // tokenization the index might have used is fully present in its NFC +
    // lowercased text. Each strategy in `match_token_sets` is implied by a hit
    // under one of the analyzers in `crate::analyzer`, so this can never drop a
    // row the index legitimately returned — while a recycled ctid whose row
    // holds unrelated text fails all of them.
    let l = crate::nfc(&left).to_lowercase();
    let sets = crate::match_token_sets(&crate::nfc(&right));
    // Any one tokenization strategy that the index could have used. Each is
    // implied by a hit under that analyzer; an unrelated row fails all of them.
    sets.iter().any(|tokens| {
        !tokens.is_empty() && tokens.iter().all(|t| l.contains(&t.to_lowercase()))
    })
}

#[pg_extern(sql = "
CREATE FUNCTION pgtantivy_am_handler(internal) RETURNS index_am_handler
PARALLEL SAFE IMMUTABLE STRICT COST 0.0001 LANGUAGE c
AS 'MODULE_PATHNAME', '@FUNCTION_NAME@';
CREATE ACCESS METHOD pgtantivy TYPE INDEX HANDLER pgtantivy_am_handler;

CREATE OPERATOR FAMILY pgtantivy_ops USING pgtantivy;
CREATE OPERATOR @@@ (LEFTARG = text, RIGHTARG = text, PROCEDURE = pgtantivy_match);
CREATE OPERATOR CLASS pgtantivy_ops DEFAULT FOR TYPE text USING pgtantivy FAMILY pgtantivy_ops AS
  OPERATOR 1 @@@ (text, text);
")]
fn pgtantivy_am_handler(_fcinfo: pg_sys::FunctionCallInfo) -> PgBox<pg_sys::IndexAmRoutine> {
    // PG17-: heap-allocated IndexAmRoutine was tolerated. PG19+: core requires
    // index AMs to allocate these structs statically ("the core code never
    // copies nor frees them" — src/include/access/amapi.h), so the routine must
    // live in a process-lifetime static, initialized once. PgBox::from_pg does
    // not free on drop, so wrapping the static pointer is safe.
    static AMROUTINE: std::sync::OnceLock<pg_sys::IndexAmRoutine> = std::sync::OnceLock::new();
    let amroutine = AMROUTINE.get_or_init(|| {
        let mut n: pg_sys::IndexAmRoutine = unsafe { std::mem::zeroed() };
        n.type_ = pg_sys::NodeTag::T_IndexAmRoutine;
        // Strategy 1 = `@@@` (declared in the pgtantivy_ops operator family via
        // the pgrx-embedded SQL). amstrategies must cover it or the planner can
        // never form an index path — with 0, `body @@@ 'q'` degenerates to a seq
        // scan running the naive substring fallback per row (pit #10: measured
        // 91ms/q + 4/9 recall on the 100k bench vs 0.2ms/9/9 for the BM25 path).
        n.amstrategies = if cfg!(feature = "rank_probe") { 2 } else { 1 };
        // Experimental ordering requires a predicate: sidecars omit NULL bodies.
        // A pure ORDER BY must keep its complete seqscan/sort fallback.
        n.amcanorderbyop = cfg!(feature = "rank_probe");
        n.amsupport = 0;
        n.amcanmulticol = false;
        n.amoptionalkey = !cfg!(feature = "rank_probe");
        n.amcanparallel = false;
        n.amkeytype = pg_sys::InvalidOid;

        n.amvalidate = Some(validate as _);
        n.amoptions = Some(amoptions as _);
        n.amcostestimate = Some(amcostestimate as _);
        n.ambuild = Some(ambuild as _);
        n.ambuildempty = Some(ambuildempty as _);
        n.aminsert = Some(aminsert as _);
        n.ambulkdelete = Some(ambulkdelete as _);
        n.amvacuumcleanup = Some(amvacuumcleanup as _);
        n.ambeginscan = Some(ambeginscan as _);
        n.amrescan = Some(amrescan as _);
        n.amendscan = Some(amendscan as _);
        n.amgettuple = None; // bitmap-only in default builds
        #[cfg(feature = "rank_probe")]
        {
            n.amgettuple = Some(amgettuple as _);
        }
        n.amgetbitmap = Some(amgetbitmap as _);
        n
    });

    // PG17 and PG18: core expects a palloc'd IndexAmRoutine and pfrees it during
    // DefineIndex ("must be stored in a single palloc'd chunk" — amapi.h, both
    // versions). Handing back a process-lifetime static would crash AllocSetFree
    // (SIGSEGV freeing a non-palloc chunk), so copy the static into a fresh
    // palloc'd chunk.
    #[cfg(any(feature = "pg17", feature = "pg18"))]
    {
        let dst = unsafe {
            pg_sys::palloc0(std::mem::size_of::<pg_sys::IndexAmRoutine>())
                as *mut pg_sys::IndexAmRoutine
        };
        unsafe {
            std::ptr::copy_nonoverlapping(
                amroutine as *const pg_sys::IndexAmRoutine,
                dst,
                1,
            );
            PgBox::from_pg(dst)
        }
    }
    // PG19: core never copies nor frees these structs (amapi.h: "the core code
    // never copies nor frees them"; GetIndexAmRoutine returns const IndexAmRoutine*),
    // so the process-lifetime static is required and safe.
    #[cfg(feature = "pg19")]
    unsafe {
        PgBox::from_pg(std::ptr::from_ref(amroutine) as *mut pg_sys::IndexAmRoutine)
    }
}

// ── amvalidate ───────────────────────────────────────────────────────────

/// No operator classes defined for this AM in the MVP: the index is driven by
/// reloptions, not by operators, so any opclass is accepted (PG requires
/// amvalidate to exist; CREATE INDEX ... USING pgtantivy (col) will still pass
/// a default opclass through).
unsafe extern "C-unwind" fn validate(_opclassoid: pg_sys::Oid) -> bool {
    true
}

// ── reloptions parsing ───────────────────────────────────────────────────

/// Options struct mirrored by the relopt_parse_elt table below.
#[repr(C)]
struct PgtantivyOpts {
    vl_len_: i32,
    text_column_off: i32,
    id_column_off: i32,
    language_off: i32,
}

static mut PGT_KIND: pg_sys::relopt_kind::Type = 0;

/// relname -> tantivy ctid field handle (populated at ambuild).
static CTID_FIELDS: std::sync::OnceLock<
    std::sync::Mutex<std::collections::HashMap<String, tantivy::schema::Field>>,
> = std::sync::OnceLock::new();

fn ctid_fields(
) -> &'static std::sync::Mutex<std::collections::HashMap<String, tantivy::schema::Field>> {
    CTID_FIELDS.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
}

/// Register our reloption kind. MUST run inside _PG_init (allocations land
/// in TopMemoryContext); registering mid-query leaves dangling relopt_gen
/// pointers that SEGV build_reloptions later.
pub unsafe fn init_reloptions() {
    unsafe {
        ensure_relopt_kind(&raw mut PGT_KIND);
    }
}

unsafe fn ensure_relopt_kind(pgt_kind: *mut pg_sys::relopt_kind::Type) {
    if *pgt_kind == 0 {
        let kind = pg_sys::add_reloption_kind();
        for (name, desc, dflt) in [
            ("text_column", "text column to index", "body"),
            ("id_column", "id column", "id"),
            ("language", "tokenizer language", "chinese"),
        ] {
            let mut cname = name.as_bytes().to_vec();
            cname.push(0);
            let mut cdesc = desc.as_bytes().to_vec();
            cdesc.push(0);
            let mut cdflt = dflt.as_bytes().to_vec();
            cdflt.push(0);
            pg_sys::add_string_reloption(
                kind,
                cname.as_ptr() as *const std::ffi::c_char,
                cdesc.as_ptr() as *const std::ffi::c_char,
                cdflt.as_ptr() as *const std::ffi::c_char,
                None,
                pg_sys::ShareUpdateExclusiveLock as pg_sys::LOCKMODE,
            );
        }
        *pgt_kind = kind;
    }
}

// PG17 and PG19: relopt_parse_elt has { optname, opttype, offset }.
// PG18 additionally has `isset_offset` (optional; only consulted when > 0).
// Our string options use out-of-range defaults (0 = unset, per
// GET_STRING_RELOPTION) so `isset_offset` stays 0 = "not used". The field is
// spelled out explicitly rather than via `..Default::default()` because the
// generated Default for these C structs is backed by MaybeUninit::uninit().
#[cfg(not(feature = "pg18"))]
fn relopt_table() -> [pg_sys::relopt_parse_elt; 3] {
    [
        pg_sys::relopt_parse_elt {
            optname: c"text_column".as_ptr(),
            opttype: pg_sys::relopt_type::RELOPT_TYPE_STRING,
            offset: std::mem::offset_of!(PgtantivyOpts, text_column_off) as i32,
        },
        pg_sys::relopt_parse_elt {
            optname: c"id_column".as_ptr(),
            opttype: pg_sys::relopt_type::RELOPT_TYPE_STRING,
            offset: std::mem::offset_of!(PgtantivyOpts, id_column_off) as i32,
        },
        pg_sys::relopt_parse_elt {
            optname: c"language".as_ptr(),
            opttype: pg_sys::relopt_type::RELOPT_TYPE_STRING,
            offset: std::mem::offset_of!(PgtantivyOpts, language_off) as i32,
        },
    ]
}
#[cfg(feature = "pg18")]
fn relopt_table() -> [pg_sys::relopt_parse_elt; 3] {
    [
        pg_sys::relopt_parse_elt {
            optname: c"text_column".as_ptr(),
            opttype: pg_sys::relopt_type::RELOPT_TYPE_STRING,
            offset: std::mem::offset_of!(PgtantivyOpts, text_column_off) as i32,
            isset_offset: 0,
        },
        pg_sys::relopt_parse_elt {
            optname: c"id_column".as_ptr(),
            opttype: pg_sys::relopt_type::RELOPT_TYPE_STRING,
            offset: std::mem::offset_of!(PgtantivyOpts, id_column_off) as i32,
            isset_offset: 0,
        },
        pg_sys::relopt_parse_elt {
            optname: c"language".as_ptr(),
            opttype: pg_sys::relopt_type::RELOPT_TYPE_STRING,
            offset: std::mem::offset_of!(PgtantivyOpts, language_off) as i32,
            isset_offset: 0,
        },
    ]
}

/// Read already-parsed options off the relation (rd_options is our PgtantivyOpts bytea).
unsafe fn read_reloptions(index_rel: pg_sys::Relation) -> (Option<String>, Option<String>, String) {
    let rd_opts = (*index_rel).rd_options as *mut PgtantivyOpts;
    if rd_opts.is_null() {
        return (None, None, "chinese".into());
    }
    // String relopt fields store OFFSETS into the struct, not pointers
    // (GET_STRING_RELOPTION semantics).
    let base = rd_opts as *mut u8;
    let take = |off: i32| -> Option<String> {
        if off == 0 {
            return None;
        }
        let p = base.offset(off as isize) as *const std::ffi::c_char;
        if p.is_null() {
            None
        } else {
            Some(std::ffi::CStr::from_ptr(p).to_string_lossy().into_owned())
        }
    };
    (
        take((*rd_opts).text_column_off),
        take((*rd_opts).id_column_off),
        take((*rd_opts).language_off).unwrap_or_else(|| "chinese".into()),
    )
}

/// amoptions: parse/validate WITH (...) into our options struct (as bytea).
unsafe extern "C-unwind" fn amoptions(reloptions: pg_sys::Datum, validate: bool) -> *mut pg_sys::bytea {
    let tbl = relopt_table();
    let r = pg_sys::build_reloptions(
        reloptions,
        validate,
        PGT_KIND,
        std::mem::size_of::<PgtantivyOpts>(),
        tbl.as_ptr(),
        tbl.len() as i32,
    ) as *mut pg_sys::bytea;
    r
}

// ── ambuild ──────────────────────────────────────────────────────────────

struct BuildState {
    n_docs: i64,
}

/// Fetch the i-th attribute descriptor from a TupleDesc.
///
/// PG18+ moved the per-attribute array out of `TupleDescData` (which now holds a
/// `compact_attrs` flexible array plus the FormData_pg_attribute array reached
/// only through `TupleDescAttr()`), so the field access used on PG17 no longer
/// compiles. pgrx 0.20 exposes `TupleDescAttr` as a C-shim binding for PG18 and
/// PG19; PG17 still reads the inline `attrs` array directly.
#[inline]
unsafe fn tupdesc_attr(tupdesc: pg_sys::TupleDesc, i: i32) -> pg_sys::FormData_pg_attribute {
    #[cfg(any(feature = "pg18", feature = "pg19"))]
    {
        *pg_sys::TupleDescAttr(tupdesc, i)
    }
    #[cfg(feature = "pg17")]
    {
        (*tupdesc).attrs.as_slice((*tupdesc).natts as usize)[i as usize]
    }
}

unsafe extern "C-unwind" fn ambuild(
    heap: pg_sys::Relation,
    index_rel: pg_sys::Relation,
    index_info: *mut pg_sys::IndexInfo,
) -> *mut pg_sys::IndexBuildResult {
    let relname = std::ffi::CStr::from_ptr((*(*index_rel).rd_rel).relname.data.as_ptr())
        .to_string_lossy()
        .into_owned();
    let (text_col, id_col, lang) = read_reloptions(index_rel);
    let text_col = text_col.unwrap_or_else(|| "body".into());
    let id_col = id_col.unwrap_or_else(|| "id".into());

    // Resolve column attnums by name on the heap tuple descriptor.
    let tupdesc = (*heap).rd_att;
    let natts = (*tupdesc).natts as i32;
    let mut text_attn = -1i32;
    let mut id_attn = -1i32;
    for i in 0..natts {
        let attr = tupdesc_attr(tupdesc, i);
        let name = std::ffi::CStr::from_ptr(attr.attname.data.as_ptr())
            .to_string_lossy()
            .into_owned();
        if name == text_col {
            text_attn = i + 1;
        }
        if name == id_col {
            id_attn = i + 1;
        }
    }
    if text_attn < 0 || id_attn < 0 {
        error!(
            "pgtantivy: reloptions must name existing columns: text_column={}, id_column={}",
            text_col, id_col
        );
    }

    // Build the tantivy sidecar (same layout as pgtantivy_create).
    let mut sb = tantivy::schema::Schema::builder();
    let id_field = sb.add_i64_field("id", INDEXED | STORED | FAST);
    let ctid_field = sb.add_u64_field("ctid", INDEXED | FAST | STORED);
    let indexing = TextFieldIndexing::default()
        .set_tokenizer(JIEBA_TOKENIZER)
        .set_index_option(IndexRecordOption::WithFreqsAndPositions);
    let body_field = sb.add_text_field(
        "body",
        TextOptions::default().set_indexing_options(indexing),
    );
    let schema = sb.build();

    let dir_path = std::path::Path::new(&index_root()).join(&relname);
    let _ = std::fs::remove_dir_all(&dir_path);
    std::fs::create_dir_all(&dir_path).unwrap_or_else(|e| error!("pgtantivy: mkdir failed: {e}"));
    let dir = tantivy::directory::MmapDirectory::open(&dir_path)
        .unwrap_or_else(|e| error!("pgtantivy: open dir failed: {e}"));
    let tindex = tantivy::Index::open_or_create(dir, schema)
        .unwrap_or_else(|e| error!("pgtantivy: create index failed: {e}"));
    tindex
        .tokenizers()
        .register(JIEBA_TOKENIZER, analyzer(&lang));
    let _ = std::fs::write(
        dir_path.join("pgtantivy_meta.json"),
        serde_json::json!({"lang": lang}).to_string(),
    );
    let mut writer = tindex
        .writer(32 * 1024 * 1024)
        .unwrap_or_else(|e| error!("pgtantivy: writer failed: {e}"));

    // Full table scan via heap_getnext (HeapTuple path — avoids slot ops pitfalls).
    let mut state = BuildState { n_docs: 0 };
    let scan = pg_sys::table_beginscan_catalog(heap, 0, std::ptr::null_mut());
    loop {
        let tup = pg_sys::heap_getnext(scan, pg_sys::ScanDirection::ForwardScanDirection);
        if tup.is_null() {
            break;
        }
        if pg_sys::heap_attisnull(tup, id_attn, tupdesc) {
            continue; // NULL id: skip
        }
        let id_datum = pg_sys::nocachegetattr(tup, id_attn, tupdesc);
        if pg_sys::heap_attisnull(tup, text_attn, tupdesc) {
            continue; // NULL text: skip doc
        }
        let text_datum = pg_sys::nocachegetattr(tup, text_attn, tupdesc);
        let id = id_datum.value() as i64;
        let tid = (*tup).t_self;
        let ctid_val = ((tid.ip_blkid.bi_hi as u64) << 48)
            | ((tid.ip_blkid.bi_lo as u64) << 32)
            | (tid.ip_posid as u64);
        let cstr = pg_sys::text_to_cstring(text_datum.cast_mut_ptr::<pg_sys::text>());
        let text = std::ffi::CStr::from_ptr(cstr)
            .to_string_lossy()
            .into_owned();
        let text_nfc = nfc(&text);
        writer
            .add_document(tantivy::doc!(id_field => id, ctid_field => ctid_val, body_field => text_nfc.as_str()))
            .unwrap_or_else(|e| error!("pgtantivy: add_document failed: {e}"));
        state.n_docs += 1;
    }
    pg_sys::heap_endscan(scan);
    writer
        .commit()
        .unwrap_or_else(|e| error!("pgtantivy: commit failed: {e}"));
    let _ = index_info;

    // Drift anchor: record the build-time LSN so pgtantivy_drift_check can
    // flag the snapshot as stale once the WAL advances past it.
    let anchor = BuildAnchor {
        built_lsn: crate::current_insertion_lsn(),
        built_at: now_millis(),
        n_docs: state.n_docs as u64,
    };
    let _ = write_build_meta(&dir_path, &anchor);

    // Register in the in-process registry under the index relname.
    let reader = tindex
        .reader()
        .unwrap_or_else(|e| error!("pgtantivy: reader failed: {e}"));
    ctid_fields()
        .lock()
        .map(|mut m| m.insert(relname.clone(), ctid_field))
        .ok();
    if let Ok(mut reg) = registry().lock() {
        reg.insert(
            relname.clone(),
            std::sync::Arc::new(PgIndex {
                index: tindex,
                reader,
                body: body_field,
                id: id_field,
                path: Some(dir_path.to_string_lossy().into_owned()),
                s3: None,
            }),
        );
    }

    // Build result: PG wants an IndexBuildResult (heap tuples count etc).
    let result = pg_sys::palloc0(std::mem::size_of::<pg_sys::IndexBuildResult>())
        as *mut pg_sys::IndexBuildResult;
    (*result).heap_tuples = state.n_docs as f64;
    (*result).index_tuples = state.n_docs as f64;
    result
}

/// Pack a heap TID into the u64 stored in the sidecar (same layout as ambuild:
/// block hi/lo in the high 32 bits, offset in the low 16).
fn ctid_pack(tid: pg_sys::ItemPointerData) -> u64 {
    ((tid.ip_blkid.bi_hi as u64) << 48)
        | ((tid.ip_blkid.bi_lo as u64) << 32)
        | (tid.ip_posid as u64)
}

fn ctid_unpack(v: u64) -> pg_sys::ItemPointerData {
    pg_sys::ItemPointerData {
        ip_blkid: pg_sys::BlockIdData {
            bi_hi: ((v >> 48) & 0xffff) as u16,
            bi_lo: ((v >> 32) & 0xffff) as u16,
        },
        ip_posid: (v & 0xffff) as u16,
    }
}

/// Resolve a column name to an attnum on this relation (1-based), or None.
unsafe fn attnum_of(rel: pg_sys::Relation, name: &str) -> Option<i32> {
    let tupdesc = (*rel).rd_att;
    let natts = (*tupdesc).natts as i32;
    for i in 0..natts {
        let attr = tupdesc_attr(tupdesc, i);
        let this = std::ffi::CStr::from_ptr(attr.attname.data.as_ptr())
            .to_string_lossy()
            .into_owned();
        if this == name {
            return Some(i + 1);
        }
    }
    None
}

/// Read (id, text) for a heap row by TID. The indexed text is *not* taken from
/// `values[]`: ambuild builds the sidecar from the reloption columns, so taking
/// the text from the index key list would make incremental docs disagree with
/// build-time docs if the two ever differ.
unsafe fn read_row(
    heap_rel: pg_sys::Relation,
    index_rel: pg_sys::Relation,
    tid: &pg_sys::ItemPointerData,
) -> Option<(Option<i64>, String)> {
    let (text_col, id_col, _) = read_reloptions(index_rel);
    let text_attn = attnum_of(heap_rel, &text_col.unwrap_or_else(|| "body".into()))?;
    let id_attn = attnum_of(heap_rel, &id_col.unwrap_or_else(|| "id".into()));
    let slot = pg_sys::table_slot_create(heap_rel, std::ptr::null_mut());
    if slot.is_null() {
        return None;
    }
    let mut t = *tid;
    // SnapshotSelf, not the active/latest snapshot: during `INSERT ... SELECT`
    // the tuple was inserted by *this very command*, and MVCC snapshots never
    // see a row whose cmin equals their curcid — the read would fail and the
    // row would silently never be indexed. SnapshotSelf is defined to see the
    // current command's own insertions, which is exactly the case here.
    let self_snap: pg_sys::Snapshot = std::ptr::addr_of_mut!(pg_sys::SnapshotSelfData);
    let ok = pg_sys::table_tuple_fetch_row_version(heap_rel, &mut t, self_snap, slot);
    let out = if ok {
        let mut text_null = false;
        let d_text = pg_sys::slot_getattr(slot, text_attn, &mut text_null);
        if text_null {
            None
        } else {
            let mut id_null = true;
            let id = match id_attn {
                Some(a) => {
                    let d = pg_sys::slot_getattr(slot, a, &mut id_null);
                    if id_null {
                        None
                    } else {
                        Some(d.value() as i64)
                    }
                }
                None => None,
            };
            let cstr = pg_sys::text_to_cstring(d_text.cast_mut_ptr::<pg_sys::text>());
            Some((
                id,
                std::ffi::CStr::from_ptr(cstr)
                    .to_string_lossy()
                    .into_owned(),
            ))
        }
    } else {
        None
    };
    pg_sys::ExecDropSingleTupleTableSlot(slot);
    out
}

/// A row was inserted (or updated: PG calls aminsert for the new version).
///
/// The doc goes into the transaction's pending buffer and is written at
/// PRE_COMMIT — one tantivy commit per transaction, and an ABORT discards the
/// buffer so a rolled-back row never reaches the sidecar. Within the inserting
/// transaction the row is *not* yet searchable via `@@@` (the flush happens at
/// commit), which matches the trigger path; a later transaction sees it.
#[pg_guard]
unsafe extern "C-unwind" fn aminsert(
    index_rel: pg_sys::Relation,
    _values: *mut pg_sys::Datum,
    _isnull: *mut bool,
    heap_tuple: pg_sys::ItemPointer,
    heap_rel: pg_sys::Relation,
    _check_unique: pg_sys::IndexUniqueCheck::Type,
    _index_unchanged: bool,
    _index_info: *mut pg_sys::IndexInfo,
) -> bool {
    if heap_tuple.is_null() || heap_rel.is_null() || index_rel.is_null() {
        return false;
    }
    let relname = std::ffi::CStr::from_ptr((*(*index_rel).rd_rel).relname.data.as_ptr())
        .to_string_lossy()
        .into_owned();
    let tid = *heap_tuple;
    // The heap read supplies both reloption columns. If it fails we still index
    // the key value PG handed us: dropping the row would be a silent omission,
    // which is worse than an incremental doc without its id.
    let (id, text) = match read_row(heap_rel, index_rel, &tid) {
        Some((id, text)) => (id, text),
        None => {
            if _values.is_null() || _isnull.is_null() || *_isnull {
                return false; // NULL key value: nothing to index
            }
            let d = *_values;
            if d.is_null() {
                return false;
            }
            let cstr = pg_sys::text_to_cstring(d.cast_mut_ptr::<pg_sys::text>());
            (
                None,
                std::ffi::CStr::from_ptr(cstr).to_string_lossy().into_owned(),
            )
        }
    };
    crate::queue_am_insert(&relname, ctid_pack(tid), id, &text);
    false
}

unsafe extern "C-unwind" fn ambuildempty(_index_rel: pg_sys::Relation) {
    // CREATE INDEX on an empty table: create an empty sidecar dir.
    let relname = std::ffi::CStr::from_ptr((*(*_index_rel).rd_rel).relname.data.as_ptr())
        .to_string_lossy()
        .into_owned();
    let dir_path = std::path::Path::new(&index_root()).join(&relname);
    let _ = std::fs::remove_dir_all(&dir_path);
    let _ = std::fs::create_dir_all(&dir_path);
}

// ── vacuum (no-op; sidecar managed by create/merge lifecycle) ───────────

/// How many dead ctids to apply before committing the sidecar mid-vacuum.
/// VACUUM of a large purge can report millions of them; queueing them all
/// first (the old behaviour) held every ctid plus its index name in memory
/// until the vacuum's transaction ended.
const VACUUM_DELETE_CHUNK: usize = 8192;

/// VACUUM hands us a callback that answers "is this heap row dead?"; ask it
/// about every ctid the sidecar still holds and delete the dead ones.
///
/// Deletes are applied *during* the vacuum, not queued for PRE_COMMIT: a ctid
/// the callback reports is dead to every running transaction, so removing its
/// document can never hide a live row, and committing every
/// `VACUUM_DELETE_CHUNK` keeps memory flat on a large purge. (Inserts are still
/// deferred to PRE_COMMIT — those must roll back with their transaction.)
#[pg_guard]
unsafe extern "C-unwind" fn ambulkdelete(
    info: *mut pg_sys::IndexVacuumInfo,
    _stats: *mut pg_sys::IndexBulkDeleteResult,
    callback: pg_sys::IndexBulkDeleteCallback,
    callback_state: *mut std::ffi::c_void,
) -> *mut pg_sys::IndexBulkDeleteResult {
    if info.is_null() || callback.is_none() {
        return std::ptr::null_mut();
    }
    let relname = std::ffi::CStr::from_ptr((*(*(*info).index).rd_rel).relname.data.as_ptr())
        .to_string_lossy()
        .into_owned();
    let Some(ctids) = run_all_ctids(&relname) else {
        return std::ptr::null_mut();
    };
    let Some(idx) = crate::ensure_loaded_index(&relname) else {
        return std::ptr::null_mut();
    };
    let Some(ctid_field) = idx.index.schema().get_field("ctid").ok() else {
        return std::ptr::null_mut();
    };
    let cb = callback.unwrap();
    let mut removed = 0i64;
    let mut writer = match idx.index.writer::<tantivy::TantivyDocument>(32 * 1024 * 1024) {
        Ok(w) => w,
        Err(e) => {
            pgrx::warning!("pgtantivy vacuum: writer for '{relname}' failed: {e}");
            return std::ptr::null_mut();
        }
    };
    let mut pending = 0usize;
    for c in ctids {
        let mut tid = ctid_unpack(c);
        if cb(&mut tid, callback_state) {
            let _ = writer.delete_term(tantivy::Term::from_field_u64(ctid_field, c));
            removed += 1;
            pending += 1;
            if pending >= VACUUM_DELETE_CHUNK {
                // Only reset the counter on success: a writer that keeps failing
                // must not let its own buffer grow without bound, so stop here
                // and let the next VACUUM retry (a tantivy commit is atomic, so
                // a failure cannot corrupt what is already committed).
                match writer.commit() {
                    Ok(_) => pending = 0,
                    Err(e) => {
                        pgrx::warning!("pgtantivy vacuum: commit for '{relname}' failed: {e}");
                        break;
                    }
                }
            }
        }
    }
    if pending > 0 {
        if let Err(e) = writer.commit() {
            pgrx::warning!("pgtantivy vacuum: commit for '{relname}' failed: {e}");
        }
    }
    drop(writer);
    let _ = idx.reader.reload();
    let stats = pg_sys::palloc0(std::mem::size_of::<pg_sys::IndexBulkDeleteResult>())
        as *mut pg_sys::IndexBulkDeleteResult;
    (*stats).tuples_removed = removed as f64;
    (*stats).num_index_tuples = idx.reader.searcher().num_docs() as f64;
    // `num_docs()` is exact, so this is not an estimate — and VACUUM only
    // writes `pg_class.reltuples` for a non-estimated count.
    (*stats).estimated_count = false;
    stats
}

/// Report the index's size to VACUUM so `pg_class.reltuples` (and therefore the
/// planner) sees the real document count instead of a stale zero.
unsafe extern "C-unwind" fn amvacuumcleanup(
    info: *mut pg_sys::IndexVacuumInfo,
    stats: *mut pg_sys::IndexBulkDeleteResult,
) -> *mut pg_sys::IndexBulkDeleteResult {
    let out = if stats.is_null() {
        pg_sys::palloc0(std::mem::size_of::<pg_sys::IndexBulkDeleteResult>())
            as *mut pg_sys::IndexBulkDeleteResult
    } else {
        stats
    };
    if info.is_null() {
        return out;
    }
    let relname = std::ffi::CStr::from_ptr((*(*(*info).index).rd_rel).relname.data.as_ptr())
        .to_string_lossy()
        .into_owned();
    if let Some(idx) = crate::ensure_loaded_index(&relname) {
        (*out).num_index_tuples = idx.reader.searcher().num_docs() as f64;
        (*out).estimated_count = false;
    }
    out
}
// ── scan callbacks (bitmap path) ─────────────────────────────────────────

/// Scan-private state. Default builds only retain the bitmap predicate.
/// Experimental tuple scans additionally materialize an ordered candidate cursor.
struct AmScanState {
    /// Relation whose sidecar answers this scan.
    relname: String,
    /// Sanitized query text; empty means "nothing to fetch".
    query: String,
    #[cfg(feature = "rank_probe")]
    ordering: Option<String>,
    #[cfg(feature = "rank_probe")]
    rows: Option<Vec<(u64, f64)>>,
    #[cfg(feature = "rank_probe")]
    cursor: usize,
}


/// Extract the @@@ query string from the first scan key.
unsafe fn query_from_scankeys(scan: pg_sys::IndexScanDesc) -> Option<String> {
    let sd = &mut *scan;
    if sd.numberOfKeys < 1 {
        return None;
    }
    text_from_scankey(sd.keyData)
}

unsafe fn text_from_scankey(key: *const pg_sys::ScanKeyData) -> Option<String> {
    if key.is_null() || (*key).sk_argument.value() == 0 {
        return None;
    }
    let cstr = pg_sys::text_to_cstring((*key).sk_argument.cast_mut_ptr::<pg_sys::text>());
    if cstr.is_null() {
        return None;
    }
    let s = std::ffi::CStr::from_ptr(cstr)
        .to_string_lossy()
        .into_owned();
    pg_sys::pfree(cstr.cast());
    Some(s)
}

unsafe extern "C-unwind" fn ambeginscan(
    index_rel: pg_sys::Relation,
    nkeys: i32,
    norderbys: i32,
) -> pg_sys::IndexScanDesc {
    let r = pg_sys::RelationGetIndexScan(index_rel, nkeys, norderbys);
    #[cfg(feature = "rank_probe")]
    {
        // RelationGetIndexScan uses palloc, not palloc0: these AM-owned
        // pointers are otherwise indeterminate for scans without ORDER BY.
        (*r).xs_orderbyvals = std::ptr::null_mut();
        (*r).xs_orderbynulls = std::ptr::null_mut();
        if norderbys > 0 {
            (*r).xs_orderbyvals = pg_sys::palloc0(
                norderbys as usize * std::mem::size_of::<pg_sys::Datum>(),
            ).cast();
            (*r).xs_orderbynulls = pg_sys::palloc0(
                norderbys as usize * std::mem::size_of::<bool>(),
            ).cast();
        }
    }
    r
}

unsafe extern "C-unwind" fn amrescan(
    scan: pg_sys::IndexScanDesc,
    keys: pg_sys::ScanKey,
    nkeys: i32,
    orderbys: pg_sys::ScanKey,
    norderbys: i32,
) {
    let sd = &mut *scan;
    // Keep the descriptor's own allocations; runtime key arrays belong to core.
    if !keys.is_null() && nkeys > 0 {
        std::ptr::copy(keys, sd.keyData, nkeys as usize);
    }
    if !orderbys.is_null() && norderbys > 0 {
        std::ptr::copy(orderbys, sd.orderByData, norderbys as usize);
    }
    if !sd.opaque.is_null() {
        drop(Box::from_raw(sd.opaque as *mut AmScanState));
        sd.opaque = std::ptr::null_mut();
    }
    let relname =
        std::ffi::CStr::from_ptr((*(*sd.indexRelation).rd_rel).relname.data.as_ptr())
            .to_string_lossy()
            .into_owned();
    // Materialize in amgetbitmap: the predicate path must see *every* match,
    // so nothing is fetched or capped here.
    let query = query_from_scankeys(scan).unwrap_or_default();
    sd.opaque = Box::into_raw(Box::new(AmScanState {
        relname,
        query,
        #[cfg(feature = "rank_probe")]
        ordering: if sd.numberOfOrderBys > 0 { text_from_scankey(sd.orderByData) } else { None },
        #[cfg(feature = "rank_probe")]
        rows: None,
        #[cfg(feature = "rank_probe")]
        cursor: 0,
    })) as *mut _;
    // `xs_recheck` only matters to `amgettuple`; the bitmap path decides per
    // batch in `tbm_add_tuples` (see amgetbitmap). Keep both in step anyway.
    sd.xs_recheck = crate::recheck_enabled();
}

unsafe extern "C-unwind" fn amendscan(scan: pg_sys::IndexScanDesc) {
    let sd = &mut *scan;
    if !sd.opaque.is_null() {
        drop(Box::from_raw(sd.opaque as *mut AmScanState));
        sd.opaque = std::ptr::null_mut();
    }
    #[cfg(feature = "rank_probe")]
    {
        if !sd.xs_orderbyvals.is_null() {
            pg_sys::pfree(sd.xs_orderbyvals.cast());
            sd.xs_orderbyvals = std::ptr::null_mut();
        }
        if !sd.xs_orderbynulls.is_null() {
            pg_sys::pfree(sd.xs_orderbynulls.cast());
            sd.xs_orderbynulls = std::ptr::null_mut();
        }
    }
}

#[cfg(feature = "rank_probe")]
#[pg_guard]
unsafe extern "C-unwind" fn amgettuple(
    scan: pg_sys::IndexScanDesc,
    direction: pg_sys::ScanDirection::Type,
) -> bool {
    if direction != pg_sys::ScanDirection::ForwardScanDirection {
        panic!("pgtantivy rank probe: only forward scans are supported");
    }
    let sd = &mut *scan;
    if sd.numberOfOrderBys > 1 {
        panic!("pgtantivy rank probe: multiple ordering expressions are not supported");
    }
    if sd.opaque.is_null() {
        return false;
    }
    let state = &mut *(sd.opaque as *mut AmScanState);
    if state.rows.is_none() {
        state.rows = Some(crate::rank_probe::candidates(
            &state.relname, &state.query, state.ordering.as_deref(),
        ).unwrap_or_else(|e| panic!("{e}")));
    }
    let rows = state.rows.as_ref().unwrap();
    let Some(&(ctid, score)) = rows.get(state.cursor) else {
        return false;
    };
    state.cursor += 1;
    sd.xs_heaptid = pg_sys::ItemPointerData {
        ip_blkid: pg_sys::BlockIdData {
            bi_hi: ((ctid >> 48) & 0xffff) as u16,
            bi_lo: ((ctid >> 32) & 0xffff) as u16,
        },
        ip_posid: (ctid & 0xffff) as u16,
    };
    // Core checks the whole qual, including additional pushed predicates.
    sd.xs_recheck = true;
    sd.xs_recheckorderby = false;
    if sd.numberOfOrderBys == 1 {
        *sd.xs_orderbyvals = score.into_datum().unwrap();
        *sd.xs_orderbynulls = false;
    }
    true
}

#[pg_guard]
unsafe extern "C-unwind" fn amgetbitmap(scan: pg_sys::IndexScanDesc, tbm: *mut pg_sys::TIDBitmap) -> i64 {
    let sd = &mut *scan;
    if sd.opaque.is_null() {
        return 0;
    }
    let state = &mut *(sd.opaque as *mut AmScanState);
    if state.query.is_empty() {
        return 0;
    }
    // A predicate scan must answer with *every* match, so ask for the exact
    // match set instead of a ranked top-k. The set is materialized whole
    // (~8 bytes per matching TID, the same order as the bitmap it feeds);
    // pgtantivy.max_scan_rows is the explicit bound when that is too much. Offset paging over a ranked list is
    // not stable when scores tie at a page edge: two calls with different
    // limits can disagree about which tied doc belongs to the top-N, which
    // shows up as a missing row or a repeated TID.
    let ctids = match run_query_all(&state.relname, &state.query) {
        Some(v) => v,
        None => panic!(
            "pgtantivy: scan on \"{}\" failed to read its index; the query returned no usable results",
            state.relname
        ),
    };
    if ctids.is_empty() {
        return 0;
    }
    // A GUC bound turns "too many matches" into an explicit error instead of
    // silently dropping rows from the predicate result.
    let cap = crate::max_scan_rows();
    if cap > 0 && ctids.len() > cap as usize {
        panic!(
            "pgtantivy: scan matched {} rows, more than pgtantivy.max_scan_rows = {}; narrow the query or raise the setting (0 = unlimited)",
            ctids.len(),
            cap
        );
    }
    // Hand the bitmap a bounded array at a time; the bitmap itself holds every TID.
    const CHUNK: usize = 8_192;
    let mut total: i64 = 0;
    let mut tids: Vec<pg_sys::ItemPointerData> = Vec::with_capacity(CHUNK.min(ctids.len()));
    for ctid in &ctids {
        tids.push(pg_sys::ItemPointerData {
            ip_blkid: pg_sys::BlockIdData {
                bi_hi: ((ctid >> 48) & 0xffff) as u16,
                bi_lo: ((ctid >> 32) & 0xffff) as u16,
            },
            ip_posid: (ctid & 0xffff) as u16,
        });
        if tids.len() == CHUNK {
            pg_sys::tbm_add_tuples(
                tbm,
                tids.as_mut_ptr(),
                tids.len() as i32,
                crate::recheck_enabled(),
            );
            total += tids.len() as i64;
            tids.clear();
        }
    }
    if !tids.is_empty() {
        pg_sys::tbm_add_tuples(
            tbm,
            tids.as_mut_ptr(),
            tids.len() as i32,
            crate::recheck_enabled(),
        );
        total += tids.len() as i64;
    }
    total
}

/// Run a sanitized query on the named sidecar and return the ctid of *every*
/// matching document. `DocSetCollector` skips scoring and ranking entirely:
/// the bitmap path needs set semantics, and a ranked top-k cannot provide them
/// without paginating over an ordering that ties can shuffle.
unsafe fn run_query_all(relname: &str, query: &str) -> Option<Vec<u64>> {
    run_query_all_with(relname, Some(query))
}

/// As `run_query_all`, but `None` means "every document" (VACUUM needs the full
/// ctid set; an empty parsed query would match nothing).
unsafe fn run_all_ctids(relname: &str) -> Option<Vec<u64>> {
    run_query_all_with(relname, None)
}

unsafe fn run_query_all_with(relname: &str, query: Option<&str>) -> Option<Vec<u64>> {
    if registry().lock().ok()?.contains_key(relname) {
        // already loaded in this backend
    } else {
        // cross-session: sidecar on disk, load it (and the ctid field handle)
        let dir_path = std::path::Path::new(&index_root()).join(relname);
        let dir = tantivy::directory::MmapDirectory::open(&dir_path).ok()?;
        let index = tantivy::Index::open(dir).ok()?;
        let lang = std::fs::read_to_string(dir_path.join("pgtantivy_meta.json"))
            .ok()
            .and_then(|m| serde_json::from_str::<serde_json::Value>(&m).ok())
            .and_then(|v| v["lang"].as_str().map(std::string::ToString::to_string))
            .unwrap_or_else(|| "chinese".to_string());
        index
            .tokenizers()
            .register(JIEBA_TOKENIZER, analyzer(&lang));
        let schema = index.schema();
        let body = schema.get_field("body").ok()?;
        let id = schema.get_field("id").ok()?;
        let ctid_f = schema.get_field("ctid").ok()?;
        let reader = index.reader().ok()?;
        registry().lock().ok()?.insert(
            relname.to_string(),
            std::sync::Arc::new(PgIndex {
                index: index.clone(),
                reader,
                body,
                id,
                path: Some(dir_path.to_string_lossy().into_owned()),
                s3: None,
            }),
        );
        ctid_fields()
            .lock()
            .ok()?
            .insert(relname.to_string(), ctid_f);
    }
    let idx = lookup(relname).ok()?;
    let searcher = idx.reader.searcher();
    let ctid_field = *ctid_fields().lock().ok()?.get(relname)?;
    let docset = match query {
        Some(q) => {
            let mut parser = QueryParser::for_index(&idx.index, vec![idx.body]);
            parser.set_conjunction_by_default();
            let parsed = parser.parse_query(&sanitize(&nfc(q))).ok()?;
            searcher.search(&parsed, &DocSetCollector).ok()?
        }
        None => searcher
            .search(&tantivy::query::AllQuery, &DocSetCollector)
            .ok()?,
    };
    let mut out = Vec::with_capacity(docset.len());
    for addr in docset {
        let d: tantivy::TantivyDocument = searcher.doc(addr).ok()?;
        if let Some(c) = d.get_first(ctid_field).and_then(|v| v.as_u64()) {
            out.push(c);
        }
    }
    Some(out)
}
