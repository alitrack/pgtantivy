# pgtantivy

Chinese-first BM25 full-text search for PostgreSQL — [tantivy](https://github.com/quickwit-oss/tantivy) + [jieba-rs](https://github.com/messense/jieba-rs) via [pgrx](https://github.com/pgcentralfoundation/pgrx). MIT licensed, clean-room design (architecture notes from ParadeDB's BSD-3 pg_search, no code).

## Why

PostgreSQL native FTS (`to_tsvector('simple', ...)`) does not segment Chinese: a 60-char sentence becomes **one token**. On a 100k-row Chinese corpus, 50 real queries returned **0/50 hits** (bench in `tests/`). pgtantivy segments with jieba and ranks with BM25:

| metric | pgtantivy | PG FTS ('simple' + GIN) |
|:---|:---|:---|
| index build (100k rows) | **1.09 s** | 3.16 s |
| warm query latency | 3.1 ms | 0.5 ms* |
| Chinese recall@10 | **9/9 = 1.00** | **0/50 hits** |

\* PG is "fast" because whole-sentence tokens make every query a unique-key probe with zero usable results — a capability gap, not a performance race.

## API surface

```sql
-- build a persistent index from JSON rows (id + text), chinese/english tokenizers
SELECT pgtantivy_create('docs_idx',
  (SELECT json_agg(json_build_object('id', doc_id, 'text', body))::text
   FROM docs),
  'chinese');
-- → persisted to $PGDATA/pgtantivy/<name>/ (MmapDirectory, survives restarts)

SELECT pgtantivy_load('docs_idx');   -- reload after restart / new session
SELECT * FROM pgtantivy_list();      -- name, loaded, doc count
SELECT pgtantivy_version();

-- BM25 search (OR / bag-of-words across words by default — same model as PG's
-- to_tsquery; each word contributes to the score), top-k
SELECT id, score FROM pgtantivy_search('docs_idx', '量子 计算', 10);
-- require every word to co-occur (precision filter): pass conjunctive = true
SELECT id, score FROM pgtantivy_search('docs_idx', '量子 计算', 10, true);

-- highlighted fragment with [HIGHLIGHT]...[/HIGHLIGHT] markers (Chinese-safe)
SELECT pgtantivy_snippet('docs_idx', '量子比特', body) FROM docs WHERE doc_id = 1;

-- incremental writes (upsert semantics: same id replaces)
SELECT pgtantivy_add('docs_idx',
  '[{"id": 90001, "text": "量子比特的相干时间是量子计算核心指标"}]');
SELECT pgtantivy_remove('docs_idx', ARRAY[90002]);

-- drift detection: the index is a snapshot. Every build/write records the
-- current WAL LSN as a staleness anchor; compare it against the live position.
SELECT pgtantivy_drift_check('docs_idx');  -- false right after a build/write
-- (returns true once the WAL has advanced past the anchor — DML on ANY table
--  moves it, so treat it as a staleness *signal*, not a correctness gate)
SELECT pgtantivy_touch('docs_idx');        -- push the anchor to now (fresh)
-- pgtantivy_add / pgtantivy_remove / trigger flush also refresh the anchor;
-- a stale index warns on pgtantivy_load but is still queryable.

-- snapshot bundle: portable, versioned, integrity-checked index transfer
-- (research #2026111601 "共享索引" approach 1). Export a named index to an
-- immutable bundle dir; verify it; import it on another node as a new index.
-- keep=N retains the N newest bundles (0/NULL = keep all). The first export
-- fences the index to writer_id; a later export under a different identity
-- is refused (dual-writer protection).
SELECT pgtantivy_export_index('docs_idx', '/data/bundles', 'writer-A', 5);
-- → /data/bundles/docs_idx-<opstamp>.bundle  (manifest + all segment files)
SELECT pgtantivy_bundle_info('/data/bundles/docs_idx-1.bundle');  -- manifest JSON
SELECT pgtantivy_import_index('/data/bundles/docs_idx-1.bundle', 'docs_replica');
-- import verifies every file's size + FNV checksum against the manifest;
-- a corrupted/tampered bundle is rejected, never silently loaded. opstamp
-- monotonically increases with each export (bumps on any write).

-- S3 / object-store transfer (research #2026111601 "共享索引" — cross-node).
-- The same bundle, published to S3: each bundle file is an object under
-- <prefix>/<name>-<opstamp>.bundle/ and the manifest.json is uploaded LAST
-- (the "published" marker — a partially-uploaded bundle is invisible to
-- consumers). Endpoint/credentials are per-call args (no PG env needed).
SELECT pgtantivy_export_to_s3(
  'docs_idx', 'http://s3.internal:9000', 'fti-bundles', 'us-east-1',
  'AK', 'SK', 'fti', 'writer-A', 5);   -- keep=5: retain 5 newest S3 versions
SELECT * FROM pgtantivy_list_s3(
  'http://s3.internal:9000', 'fti-bundles', 'us-east-1', 'AK', 'SK', 'fti', 'docs_idx');
-- → (opstamp, bundle, n_docs) rows, newest first
SELECT pgtantivy_import_from_s3(
  'http://s3.internal:9000', 'fti-bundles', 'us-east-1', 'AK', 'SK', 'fti',
  'docs_idx-1.bundle', 'docs_replica');   -- download + verify (FNV) + register
-- a tampered/corrupted S3 object fails the checksum gate on import.

-- trigger auto-sync: index tracks the table, one tantivy commit per txn
CREATE TRIGGER pgtantivy_sync
  AFTER INSERT OR UPDATE OR DELETE ON docs
  FOR EACH ROW EXECUTE PROCEDURE
  pgtantivy_sync_trigger('docs_idx', 'doc_id', 'body');
-- INSERT/UPDATE/DELETE visible after COMMIT; ROLLBACK discards cleanly;
-- a 1000-row INSERT makes ONE segment, not a thousand.

-- index directory (empty default = $PGDATA/pgtantivy)
SET pgtantivy.index_dir = '/data/fti';
```

## Design notes

- **Persistence**: MmapDirectory under `<index_dir>/<name>/`; language recorded in a `pgtantivy_meta.json` sidecar (not `meta.json` — that collides with tantivy's own segment metadata).
- **Incremental correctness**: the `id` field is `INDEXED | STORED | FAST` — `delete_term` needs the term dictionary; FAST-only ids make upsert/remove silently no-op with ghost duplicates.
- **Trigger batching**: row triggers buffer ops; a PRE_COMMIT xact callback flushes per-index (one tantivy commit per index per transaction). An ABORT callback drains the buffer — without it, rolled-back ops leak into the next transaction's flush.
- **Process-level registry**: loaded indexes live in a process-wide map; after a restart or in a new backend, `pgtantivy_load()` re-mmaps from disk. The disk is the source of truth.
- **Drift detection**: each build (`pgtantivy_create` / `CREATE INDEX` / `REINDEX`) and each incremental write (`pgtantivy_add` / `remove` / trigger flush) records the current WAL insertion LSN — read from the live postgres runtime via the exported `GetInsertRecPtr` symbol — plus a timestamp + doc count in the `pgtantivy_meta.json` sidecar. `pgtantivy_drift_check(name)` compares that anchor to the live WAL position: `true` means "the WAL moved since this index was last built/written". Honest caveat: the LSN is global to the cluster, so DML on *unrelated* tables also advances it — `drifted = true` is a staleness *signal*, not "this index's table changed". `pgtantivy_touch(name)` manually pushes the anchor forward (after an out-of-band sync); a stale index warns on `pgtantivy_load` but remains queryable.
- **Snapshot bundles**: `pgtantivy_export_index` copies the index dir into `<dest>/<name>-<opstamp>.bundle/` with a `manifest.json` (format tag, opstamp, writer_id, doc count, build-time LSN anchor, and a per-file size + FNV-1a 64-bit checksum for every segment file). `pgtantivy_import_index` re-verifies all checksums before extracting, so a corrupted or tampered bundle is rejected — never silently loaded. The opstamp is read from / bumped in the index sidecar, so it rises monotonically with each export and is the versioning key for consumers. **Dual-writer fence**: the first export records its `writer_id` in the index sidecar; a later export under a *different* identity is refused (checked before the opstamp bump, so a rejected export consumes no version) — a misconfigured second writer cannot silently corrupt the shared index. **Retention/GC**: `keep` retains the N newest bundles for the name and deletes older ones (0/NULL = retain all), preventing unbounded bundle accumulation. The `writer_id` marker documents the single-writer contract of the source index. Verified end-to-end on a real PG17 cluster (`tests/snapshot_e2e.py`): export → info → import → fresh-backend search (100/100 hits on a 200-doc corpus) → opstamp bump after a write → dual-writer refusal → keep=2 GC retains the two newest → corrupt-a-byte import rejection.
- **S3 transfer** (`src/s3.rs`): the same bundle, published to object storage. Each bundle file becomes one object under `<prefix>/<name>-<opstamp>.bundle/` and `manifest.json` is uploaded **last** — the published marker, so a half-uploaded bundle is never visible to readers (manifest-first would expose incomplete sets). `pgtantivy_export_to_s3` builds the bundle locally (reusing the fence + integrity logic of `snapshot.rs`), uploads it, then applies an S3-side retention policy (keep N newest). `pgtantivy_import_from_s3` downloads to a temp dir and reuses `snapshot::extract_bundle`, so the **identical** FNV integrity gate + doc-count check apply — a corrupted or tampered object is rejected, never silently loaded. `pgtantivy_list_s3` lists a name's published versions (opstamp, bundle, n_docs) newest-first. **`pgtantivy_load_s3`** opens the bundle **directly over S3** via a range-read tantivy `Directory` (approach 2) — no whole-bundle download, no local index files. Production hardening shipped: it reads the bundle `manifest.json` **once** to seed a per-file length cache (so `get_file_handle`/`exists` need no per-file `head` round-trip on the cold path) and an optional `warm_terms` arg pre-fetches the hot splits (term dict + postings + `.store`) for named terms during load, moving the cold-read RTTs off the first real query, and the whole-file split cache is bounded by an LRU byte budget (`PGTANTIVY_S3_CACHE_BYTES`, default 128 MiB, `0` = unbounded) so a large bundle can't OOM a backend. S3 auth is per-call (endpoint/region/keys as args) — no PG environment setup, works against any S3-compatible store (verified on MinIO). Implementation notes: async `object_store` is bridged into the synchronous PG backend via a process-wide single-thread `tokio::runtime` `block_on`; and `object_store` normalises a multi-segment `Path` prefix into a trailing-slash "directory", which would NOT match `<name>-<op>.bundle` — so list/GC list the top prefix and filter client-side by the exact `<prefix>/<name>-` string. Verified end-to-end against a real MinIO bucket (`tests/s3_e2e.py`): export → list → import → fresh-backend cross-node search (100/100 on a 200-doc corpus) → independent `minio-py` object count + manifest presence → S3-side keep=1 GC → corrupt-an-object import rejection. **`pgtantivy_reload_s3(name, to_bundle)`** re-points an S3-loaded replica at another published bundle version *in place* (same registry name): `to_bundle = NULL` upgrades to the newest published version, a concrete bundle name (`'docs_idx-3.bundle'`) rolls back to that version; it reuses the S3 origin stored when the index was loaded, so the caller does not re-supply credentials. The replica keeps its name, so `pgtantivy_search('<name>', ...)` follows the version — no re-`load_s3` needed. **`pgtantivy_s3_status(name)`** reports replica lag health read-only (also reusing the stored S3 origin): `UP-TO-DATE` (serving the newest published opstamp), `LAGGING (serving op X; source is op Y)` (a newer version exists — run `reload_s3(name, NULL)` to catch up), or `SOURCE-UNKNOWN` (no published versions found for the source name). Verified end-to-end (`tests/s3_reload_e2e.py`): load v1 → `status` reports LAGGING → `reload_s3(NULL)` → `status` reports UP-TO-DATE → rollback → `status` reports LAGGING again (the state transitions track the served opstamp). Verified end-to-end (`tests/s3_reload_e2e.py`): publish v1 → load v1 → add 100 docs → publish v2 → `list_s3` shows both (newest first) → `reload_s3(NULL)` auto-upgrades in place (new docs now searchable) → `reload_s3(NULL)` again is a no-op → `reload_s3(<v1>)` explicitly rolls back (new docs gone).
- **Ranking**: conjunction (AND) BM25. Verified 1.00 recall@10 on unique-term ground truth; common-word TF ranking behaves per spec (see `tests/bench_recall.py` for the ground-truth methodology).
- **Multi-replica coordination** (`tools/s3_coordinator.py`, control plane — the plugin is UNMODIFIED): for a fleet of replica nodes, "follow newest" (`reload_s3(name, NULL)`) cannot be pinned or rolled back; a bad source publish is adopted by every node on its next tick. The coordinator adds a single atomic target object — `<prefix>/control/<name>.target.json` (`{"op", "bundle", "set_at"}`) — and four subcommands: `get-target` / `set-target` / `canary` / `release` / `status`. `release --op N` canaries EVERY node in an isolated session first (loads `N`'s bundle under a private `canary_<name>_<op>` registry entry + probe search — it never touches the app's registry entry), and publishes the target only if all canaries pass, so a failed release leaves the target unchanged (no partial fleet state). Following the target = one-line app-loop change: `reload_s3(name, <target bundle>)` instead of `reload_s3(name, NULL)`, which buys **pinning** (a newly published bad version is not adopted until the target moves), **coordinated rollback** (one control write reverts the whole fleet), and **canary gating** (a down or divergent node blocks the release). Honest boundary: the replica registry is per-backend, so the coordinator cannot force already-running application backends — it publishes the target and gates releases; each backend converges at its own loop tick, and a node that restarts re-registers from the target. Verified end-to-end on TWO real replica PG clusters + a real writer + MinIO (`tests/s3_coord_e2e.py`, persistent psycopg2 connections modelling long-lived app backends): split fleet (b v2 / c v1) → canary-gated release APPLIED → fleet converged → pinning (target followers stay v2 while NULL mode auto-adopts v3) → BLOCKED release (node c down → target unchanged) → restart + release APPLIED → fleet converges → coordinated rollback to v2 (one control write, fleet-wide revert).

## Build & install

Build the `.so` for your target major version (the crate ships `pg17`, `pg18`
and `pg19` features; the index-AM handler's `IndexAmRoutine` allocation is
gated on it — PG17/PG18 want a palloc'd copy that core `pfree`s, PG19 wants a
process-lifetime static that core never frees; the `TupleDesc` attribute access
and `relopt_parse_elt` shape are also version-gated):

```bash
# PostgreSQL 17
cargo build --release --no-default-features --features pg17
# PostgreSQL 18
cargo build --release --no-default-features --features pg18
# PostgreSQL 19
cargo build --release --no-default-features --features pg19
# then place the .so + SQL where your PG can see them, or:
cargo pgrx install --pg17   # (or --pg18 / --pg19) if pgrx-managed PG
```

Requires: PostgreSQL **17, 18, or 19**, pgrx **0.20**, tantivy 0.24, jieba-rs 0.7.

## Benchmark: pgtantivy vs Timescale `pg_textsearch` (v1.6.0)

Both extensions run in the **same** PostgreSQL 17.12 cluster, on the same host (Apple M3 Ultra, aarch64, 32 vCPU), indexing the **same** data with a **matching no-stem tokenizer** (pg_textsearch `text_config='simple'` ≡ pgtantivy `language='english'` SimpleTokenizer+LowerCaser), so the measured gap is engine, not tokenization. Two corpus sizes were measured. As of **v0.6.0** `pgtantivy_search` defaults to **OR** (disjunction / bag-of-words) — the *same* relevance model `pg_textsearch <@>` uses — so the two are directly comparable; the former **AND** default is still available as `conjunctive = true`. (The `@@@` operator stays a conjunctive *filter*, unchanged.)

**Cranfield** — 1,400 real aerodynamics abstracts, 225 real TREC queries, ×10 reps, one cluster, both engines:

| ranked top-10 | p50 | p95 | p99 |
|---|---|---|---|
| pg_textsearch (OR) | 0.133 ms | 0.229 ms | 0.348 ms |
| pgtantivy **OR (new default)** | 0.091 ms | 0.166 ms | 0.204 ms |
| pgtantivy AND (`conjunctive=true`, old default) | 0.052 ms | 0.100 ms | 0.178 ms |

**MS MARCO** — 1,000,000 real passages, a stratified sample of 1,897 of the 101,093 dev queries, ×10 reps:

| ranked top-10 | p50 | p95 | p99 |
|---|---|---|---|
| pg_textsearch (OR)¹ | 13.96 ms | 39.69 ms | 50.78 ms |
| pgtantivy **OR (new default)** | 7.36 ms | 15.27 ms | 18.67 ms |
| pgtantivy AND (`conjunctive=true`, old default) | 0.26 ms | 0.50 ms | 0.68 ms |
| pgtantivy `@@@` boolean-filter¹ (p50 / p95) | 0.004 / 0.004 ms | — | — |

Index build / size (MS MARCO, unchanged from v0.5.0): pg_textsearch 13 s (2 workers) / 211 MB; pgtantivy 8 s / 171 MB.

¹ Provenance: the two `pgtantivy` rows were **re-measured on the 0.6.0 build** (the OR/AND rows). The `pg_textsearch` and `@@@` rows are from the original v1.6.0 / v0.5.0 run on the same host, corpus, and tokenizer — pg_textsearch is a separate C codebase this change does not touch, and `@@@` is unchanged (conjunctive), so those numbers still hold. The `pg_textsearch <@>` path was not rebuilt here.

**Reading the numbers honestly:**

- **The like-for-like headline is pgtantivy-OR vs pg_textsearch-OR, ~1.9× at 1M** (7.36 ms vs 13.96 ms p50). Both use the disjunctive / bag-of-words model, so this is a true engine comparison. The mechanism is the same in both: pg_textsearch's ranked path is a **planner-driven `ORDER BY <@> … LIMIT k` Index Scan** that re-enters the index per row for scoring, while pgtantivy's path is a **single in-memory tantivy `TopDocs` search** over the mmap'd sidecar (one native call that already returns the top-k). The earlier "~50×" figure was **pgtantivy-AND vs pg_textsearch-OR** — two *different* relevance models, not a fair engine ratio.
- **OR is faster than AND on real queries, for a reason you can see in the plans.** A multi-word query OR-matches far more documents than it AND-matches, so the OR path scores and ranks more candidates before it can return a top-10: at 1M that is 7.36 ms (OR) vs 0.26 ms (AND) p50. It is still far below pg_textsearch's 13.96 ms. The trade-off is a **recall** one, measured against the same reference (the committed Cranfield reference is disjunctive BM25): on the 225 TREC queries (avg ~15–24 words) pgtantivy **OR** recall@10 is **0.796** with **0** empty results, while the old **AND** default scored **0.004** and returned **221/225 empty** — a long multi-word query ANDs to ~0 docs. That asymmetry is exactly why 0.6.0 flips the default to OR (matching PG's `to_tsquery`/`plainto_tsquery`) and keeps AND behind `conjunctive=true` for precision-oriented filters.
- **`@@@` is deliberately still a conjunctive filter** (a term must co-occur), so `WHERE body @@@ 'q'` is the boolean-filter path and `pgtantivy_search` is the ranked retrieval path; they answer different questions and each keeps its own model.
- **nDCG@10 was not measured** on the 1M prefix subset: only 244 of the 7,437 official MS MARCO dev judgments reference a passage in the *first 1M* of the 8.8M-passage collection, so the signal is not meaningful on a prefix. The 1M numbers above are latency/size, not a ranking-quality claim.
- **CJK is a pgtantivy-only capability here.** `pg_textsearch` has no CJK tokenizer (it depends on a separately-installed external extension such as `zhparser`); pgtantivy ships `jieba` in-process (`language='chinese'`), so Chinese full-text works with no extra extension. It is **demonstrated, not speed-benchmarked** (there is no CJK equivalent in `pg_textsearch` to time against). Verified out-of-box on a real cluster: a 6-doc Chinese corpus indexed with `language='chinese'` — `pgtantivy_search('zh_demo','中文分词',5)` returns the two docs containing it (jieba splits 中文/分词 as separate terms, so both match); `pgtantivy_snippet('zh_demo','中文分词', …)` returns `数据库扩展支持[HIGHLIGHT]中文[/HIGHLIGHT][HIGHLIGHT]分词[/HIGHLIGHT],无需外挂 zhparser,开箱即用`; `混合检索` and `搜索引擎` each return exactly their matching doc. The vector side of hybrid search (`pgtantivy_hybrid`) fuses BM25 with pgvector ANN via RRF and is validated at recall 1.000 / MRR 1.000 on a 90k-doc benchmark (README "Why").

The `@@@` operator and `pgtantivy_search` both sanitise user input to alphanumerics before it reaches tantivy's `QueryParser`, so a real query containing `'` (`can't`), a range token (`y > x`), or other metacharacters degrades to a keyword search instead of throwing — see `src/lib.rs::sanitize`.

## Status

**Drift detection** (snapshot staleness, research #2026111601 "漂移检测" line) — the *function/trigger* sidecar is a snapshot: rows written after `pgtantivy_create` are only indexed when your trigger calls `pgtantivy_add`, so staleness is *made visible* instead of silently wrong. The AM path (`CREATE INDEX ... USING pgtantivy`) no longer has that gap — `aminsert`/`ambulkdelete` keep it current, so `pgtantivy_drift_check` there only reports how far the cluster's WAL has moved since the last write.

```sql
SELECT pgtantivy_drift_check('docs_idx');  -- f right after build; t once WAL advances
SELECT pgtantivy_touch('docs_idx');        -- push the anchor forward (fresh now)
-- add/remove/trigger flush refresh the anchor; a stale index warns on load.
```

Every build/`REINDEX`/incremental write records the current WAL insertion LSN (read via postgres' exported `GetInsertRecPtr` symbol) + timestamp + doc count in the sidecar; `pgtantivy_drift_check` compares it to the live WAL position. Caveat: the LSN is global to the cluster, so it's a staleness *signal*, not "this table changed". Verified end-to-end on a real PG17 cluster (`tests/drift_e2e.sql`): build→f, WAL advance→t, touch→f, add→f, search still returns correct rows.

**Snapshot bundles** (portable, versioned, integrity-checked index transfer, research #2026111601 "共享索引" approach 1):

```sql
SELECT pgtantivy_export_index('docs_idx', '/data/bundles', 'writer-A');
SELECT pgtantivy_bundle_info('/data/bundles/docs_idx-1.bundle');
SELECT pgtantivy_import_index('/data/bundles/docs_idx-1.bundle', 'docs_replica');
```

Export writes `<dest>/<name>-<opstamp>.bundle/` (manifest + every segment file, each with a size + FNV-1a checksum). Import re-verifies all checksums before extracting — a corrupted/tampered bundle is rejected, never silently loaded. The opstamp is the version key (monotonic, bumps on any write); `writer_id` records the single-writer source (and fences the index against a second writer); `keep` retains the N newest bundles. The extracted replica keeps its build-time drift anchor, so `pgtantivy_drift_check('docs_replica')` still signals staleness. Verified end-to-end (`tests/snapshot_e2e.py`): export → info → import → fresh-backend search 100/100 → opstamp bump after a write → dual-writer refusal → keep GC → corrupt-a-byte rejection.

**S3 / object-store transfer** (cross-node shared index, research #2026111601 "共享索引" approach 1 — the transfer leg):

```sql
SELECT pgtantivy_export_to_s3('docs_idx', 'http://s3:9000', 'fti-bundles',
                              'us-east-1', 'AK', 'SK', 'fti', 'writer-A', 5);
SELECT * FROM pgtantivy_list_s3('http://s3:9000', 'fti-bundles',
                                'us-east-1', 'AK', 'SK', 'fti', 'docs_idx');
SELECT pgtantivy_import_from_s3('http://s3:9000', 'fti-bundles', 'us-east-1',
                                'AK', 'SK', 'fti', 'docs_idx-1.bundle', 'docs_replica');
-- approach 2: open the bundle DIRECTLY over S3 (range-read, no download)
-- warm_terms (optional) pre-fetches hot splits at load time
SELECT pgtantivy_load_s3('http://s3:9000', 'fti-bundles', 'us-east-1',
                         'AK', 'SK', 'fti', 'docs_idx-1.bundle', 'docs_replica_s3dir',
                         'the,highest-frequency,terms');
SELECT * FROM pgtantivy_search('docs_replica_s3dir', 'your query', 20);

-- follow the source index's version in place (same replica name):
--   NULL = upgrade to the NEWEST published version; a bundle name = rollback.
-- reuses the S3 origin stored at load — no credentials re-supplied.
SELECT pgtantivy_reload_s3('docs_replica_s3dir', NULL);              -- -> newest
SELECT pgtantivy_reload_s3('docs_replica_s3dir', 'docs_idx-3.bundle'); -- -> pin v3
-- replica lag health: is it serving the newest published version of its source?
-- returns UP-TO-DATE / LAGGING (serving op X; source is op Y) / SOURCE-UNKNOWN
SELECT pgtantivy_s3_status('docs_replica_s3dir');
SELECT * FROM pgtantivy_search('docs_replica_s3dir', 'your query', 20);
```

The same bundle published to S3 (each file an object under `<prefix>/<name>-<opstamp>.bundle/`, manifest uploaded last as the published marker). Import reuses the identical FNV integrity gate, so a corrupted/tampered S3 object is rejected. S3-side `keep` retains the N newest published versions. Auth is per-call (works against any S3-compatible store — verified on a real MinIO bucket, `tests/s3_e2e.py`): export → list → import → fresh-backend cross-node search 100/100 → independent minio-py object/manifest check → S3 keep=1 GC → corrupt-an-object rejection.

**Shared index: approach 1 vs approach 2.** This repo ships **both**. **Approach 1** (`pgtantivy_import_from_s3`) is the whole-bundle-download path: it materializes the bundle to a temp dir, re-runs the FNV integrity gate, and `mmap`s it locally — production-ready (single-writer fence, monotonic opstamp versioning, FNV integrity, local + S3 retention). **Approach 2** (`pgtantivy_load_s3`) is the range-read optimization: it opens the S3 bundle **directly** through a custom tantivy `Directory` (`S3Directory` in `src/s3.rs`) so tantivy `range`-GETs only what each query touches, caching whole files per-process — **no whole-bundle download, no local index files**. A feasibility + quantification spike (`alitrack/pgtantivy-s3dir-spike`) measured, on a 231 KB / 10k-doc bundle, a single term query: approach 1 pulls **100%** of the bundle every read; approach 2 **COLD** first read pulls **23.2%** (24 range-GETs) and **WARM** (split cache primed) pulls **~1%** with **7.6× lower latency**. The one real risk is **cold-read RTT** (the COLD N range-GETs are N round-trips — invisible on a local MinIO, amplifying on remote S3); `pgtantivy_load_s3` mitigates this with a manifest-seeded length cache (no per-file `head` on the cold path) and an optional `warm_terms` pre-fetch (hot splits pulled at load, not on the first query). Remaining production hardening: **none** — the whole-file split cache is now bounded by an LRU byte budget (`PGTANTIVY_S3_CACHE_BYTES`, default 128 MiB, `0` = unbounded); a tiny budget degrades warm reads to re-fetching (slower, never wrong, never OOM). Pick approach 1 for small bundles / low read rate / same rack; use approach 2 when bundles are big, reads are frequent, or nodes cross availability zones. `load_s3` is verified end-to-end against a real MinIO bucket (`tests/s3dir_e2e.py`, 7 checks): export → `load_s3` range-read → **no local directory is created** (proof it is not a download) → cross-backend search 100/100 → `warm_terms` pre-fetch reports warmed + still 100 → **1KB LRU budget forces full eviction yet range-read stays 100/100** (memory ceiling holds).

**v0.6.0** — ranked search defaults to OR (disjunction), AND behind an opt-in:

- `pgtantivy_search` and `pgtantivy_snippet` gain a `conjunctive` boolean (default `false`). Multi-word queries are now composed with **OR / bag-of-words** by default — the same relevance model PG's `to_tsquery` / `plainto_tsquery` use, and the one `pg_textsearch <@>` uses — so the two engines are directly comparable. Pass `conjunctive = true` for the former AND (every word must co-occur) behavior. The `@@@` operator and the `pgtantivy_hybrid` FTS side follow the same default (hybrid also gained its own `conjunctive` param); `@@@` remains a conjunctive *filter* by design.
- **Why the default flipped:** on the 225 Cranfield TREC queries (avg ~15–24 words) the old AND default scored recall@10 **0.004** and returned **221/225 empty results** — a long multi-word query ANDs to ~0 documents — while OR scores **0.796** with **0** empty results against the same (disjunctive) reference. The cost is real and is in the table above: at 1M, OR top-10 is 7.36 ms vs AND's 0.26 ms p50 (OR ranks more matched docs), which is why the like-for-like headline vs pg_textsearch is **~1.9×** (OR-vs-OR), not the old ~50× (AND-vs-OR, a different relevance model).
- Benchmark section and usage examples updated to the 0.6.0 build (re-timed); the `pg_textsearch` and `@@@` rows are unchanged (separate C codebase / conjunctive filter, untouched by this change).

**v0.5.0** — PostgreSQL 18 support + pgrx 0.20:

- **PostgreSQL 17 / 18 / 19** — added a `pg18` build (pgrx 0.20 supports 15-19) alongside the existing 17 and 19. The index-AM handler's version gates are now explicit per major version, because each PG version has its own layout/allocation contract: PG17+PG18 `palloc` the `IndexAmRoutine` (core `pfree`s it in `DefineIndex`) while PG19 uses a process-lifetime `static` (core never frees it); PG18+PG19 read `TupleDesc` attributes via the `TupleDescAttr()` C-shim (`compact_attrs` layout) while PG17 reads the inline `attrs` array; and PG18's `relopt_parse_elt` gained an `isset_offset` field. A naive `#[cfg(not(feature = "pg17"))]` fallback silently mis-routes a new version, so all three gates are version-explicit.
- Upgraded **pgrx 0.13.1 → 0.20.0** (drops PG13/14, requires Rust 1.99.1+, moves to the one-compile SQL pipeline — the `pgrx_embed` helper bin is gone, `cargo pgrx schema` reads the section straight from the built `.so`).

Verified on real Debian PG17.12 / 18.7 / 19.0 aarch64 clusters: all three build, and the `@@@` Bitmap Index Scan + `CREATE INDEX ... USING pgtantivy` + REINDEX E2E suites pass on each with no regression.

**v0.4.0** — hybrid search, server-side:

```sql
-- BM25 (tantivy) + pgvector ANN, fused with Reciprocal Rank Fusion
SELECT id, rrf_score, fts_rank, vec_rank
FROM pgtantivy_hybrid('docs_fts', '量子比特', 'docs_vec', 'embedding', 'id',
                      '[0.95, 0.05, 0.0]', 'cosine', 50, 10, 60);
```

One MIT extension + pgvector = Elasticsearch-style hybrid search without leaving PostgreSQL. Vector side is delegated to pgvector (no second index AM, no extra WAL surface); RRF recipe validated at recall 1.000 / MRR 1.000 on a 90k-doc benchmark.

**v0.3.0** — the extension now drives a real PostgreSQL index access method:

- `CREATE INDEX ... USING pgtantivy (body) WITH (text_column, id_column, language)` builds a tantivy sidecar in one statement
- `WHERE body @@@ '查询'` plans as **Bitmap Index Scan** over the sidecar (BM25 matching, no heap recheck)
- Manual + automatic segment merging (`pgtantivy.merge_threshold`, default 8, 0=off)
- Two caps that fail loudly instead of silently: `pgtantivy.max_scan_rows` (a
  `@@@` scan) and `pgtantivy.max_pending_rows` (one transaction's write buffer)
- `pgtantivy.recheck` (default on): re-test `@@@` on the heap row so a stale
  document can only cost a hit, never return a row that never had the term
- Trigger-based live sync + incremental writes, persistence, snippets, GUCs

> **Index freshness — how DML reaches the sidecar.**
> `CREATE INDEX ... USING pgtantivy` builds a snapshot and then **keeps up with
> the table**: `aminsert` buffers each inserted row and writes the buffer as one
> tantivy commit at `PRE_COMMIT` (an `ABORT` throws the buffer away, so a
> rolled-back row never becomes searchable), and `ambulkdelete` deletes the ctids
> VACUUM reports dead — during the vacuum, in batches of 8,192 ctids, because a
> ctid VACUUM calls dead is dead to every transaction and removing its document
> can never hide a live row. (Queuing them for commit instead, as this did
> before, held every ctid plus its index name in memory for the whole vacuum.)
> If the VACUUM itself fails part-way, the documents already removed belong to
> rows that are dead either way — an aborted vacuum does not resurrect them, so
> nothing visible is lost.
> `amvacuumcleanup` now reports the real document count, so `pg_class.reltuples`
> for the index tracks the sidecar instead of staying stale. A wrinkle worth
> knowing: a row inserted in the *current* transaction is not yet visible to
> `@@@` in that same transaction — the flush happens at commit.
>
> Each AM document is keyed by its **ctid**, read back from the heap with
> `SnapshotSelf` (no MVCC snapshot can see a row inserted by the very command
> asking). If a flush fails in a way that would leave a committed row
> unindexed, the transaction is aborted rather than warned about — a heap row
> with no index entry is unsearchable, which is the failure this AM exists to
> prevent.
>
> Two residual costs, not hidden:
>
> - **Crash window.** The sidecar commits before the WAL commit record, so a
>   crash can leave documents for a transaction the heap rolled back. `@@@`
>   filters them at heap fetch and the recheck below drops any that a recycled
>   TID points at, so the cost of a crash is missed hits, not wrong rows —
>   `REINDEX` after recovery still restores full recall.
> - **Stale documents are filtered, not returned.** Documents are keyed by ctid,
>   so one can outlive its row (crash between the sidecar commit and the WAL
>   commit; a multi-index transaction that failed on a later group). `@@@`'s
>   recheck re-tests the qual on the heap tuple, so such a document becomes a
>   *miss* rather than a row that never contained the term. That flag is passed
>   per bitmap batch to `tbm_add_tuples(..., recheck)` — `xs_recheck` by itself
>   is ignored on the bitmap path. The recheck accepts a row if *any* of the
>   tokenizations the index might have used matches (whitespace chunks, jieba
>   tokens, alphanumeric runs), so a `language='simple'` index is not
>   false-killed by cjk tokenization. `pgtantivy.recheck` (default **on**) can
>   be turned off for huge scans: measured on 10,000 matching rows out of
>   50,000, 9.6–10.4 ms with it and 3.4–3.8 ms without (~0.6 µs/row).
> - **Partial commit across indexes.** The PRE_COMMIT flush runs in three
>   phases: it resolves every index and opens every writer *first*, then
>   applies all buffered documents to their writers, and only then commits
>   one sidecar per index. Every failure up to and including the staging
>   pass aborts the transaction with zero durable changes — no sidecar
>   advanced, the heap rolls back, nothing to clean up
>   (`tests/multi_index_flush_e2e.sql` asserts this with the
>   `pgtantivy.debug_fail_flush_on` test hook, including that a failed flush
>   releases the writers' directory locks). The remaining window is a
>   failure *during the commit pass itself* (I/O error or crash between two
>   sidecar commits): the pass stops at the first failure, the transaction
>   aborts, and an already-committed sidecar keeps documents whose ctids
>   are dead — hidden by the @@@ heap re-check, visible to
>   `pgtantivy_drift_check`, cleaned by REINDEX.
> - **Per-transaction memory.** The queue holds every queued row's text until
>   commit, so a huge single transaction would hold all of it in memory.
>   `pgtantivy.max_pending_rows` (default 500,000, `0` = unlimited) turns that
>   into an explicit `ERROR` — never a silent drop — and the aborted
>   transaction leaves neither heap rows nor documents. Commit in batches, raise
>   the GUC, or build the index after the load. The failure-atomic flush also
>   keeps every written index's writer open for the duration of the commit
>   pass (a 32 MB arena budget each, plus the sidecar's directory lock) — the
>   memory/lock footprint of a multi-index transaction scales with the number
>   of distinct indexes it touches.
>
> | You want | Use |
> |---|---|
> | A live index on a table | `CREATE INDEX ... USING pgtantivy` (this AM) |
> | A live named sidecar driven by your own trigger | `pgtantivy_create` + `pgtantivy_sync_trigger` |
> | To *notice* drift rather than prevent it | `pgtantivy_drift_check` (a WAL-anchor signal, never blocks the scan) |
>
> The function path and the AM path are **different index objects with separate
> sidecars** — the trigger maintains the one you pass to `pgtantivy_add`, the AM
> owns the one behind `@@@`; there is no flag that makes one drive the other.
> The regression suite covers all of this in
> `tests/transactional_insert_e2e.sql` (commit / rollback / multi-statement /
> **savepoint** / update / delete+vacuum) and `tests/scan_completeness_e2e.sql`
> step 5 (multi-segment tie).
>
> Savepoints are honoured too: the pending buffer records the subtransaction's
> starting length, so `ROLLBACK TO SAVEPOINT` truncates the rows it buffered
> (verified against the sidecar's stored doc count — a query cannot see the
> difference, because the heap fetch hides documents whose ctid is dead).

v0.2.0 — persistence, incremental writes, trigger sync, snippets, GUCs.
v0.1.0 — initial prototype.

E2E suites in `tests/`: `persist_e2e.sql`, `incremental_e2e.sql`, `trigger_sync_e2e.sql`, `drift_e2e.sql`, `snapshot_e2e.py` (8 checks: export/info/import/fresh-backend search/opstamp bump/dual-writer fence/GC/checksum rejection), `s3_e2e.py` (7 checks against a real MinIO: export/list/import/fresh-backend cross-node search/independent object+manifest verify/S3 keep=1 GC/object-tamper rejection), `bench_*.py` (100k-row corpus, recall harness).
