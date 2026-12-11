# Ranked AM experiment

This is an internal correctness prototype behind the nondefault `rank_probe`
feature. It is not a public ranking API and is not enabled in normal builds.

## Build and run

Use an installed PostgreSQL 17 development toolchain:

```sh
export PGRX_PG_CONFIG_PATH=/path/to/postgresql/17/bin/pg_config
cargo build --release --features pg17,rank_probe
bash tests/run_rank_probe.sh "$PWD/target/release/libpgtantivy.so"
```

The Linux library filename above is the platform used for verification. Other
platforms and PostgreSQL 18/19 have not been verified for this experiment.
Use a separately configured `CARGO_HOME` if the default source replacement does
not contain the lockfile's dependencies; do not modify shared Cargo settings.

The runner creates a fresh user-owned PGDATA and Unix socket under `TMPDIR`
(or `target` when unset), disables TCP, and starts its own server. It does not
connect to an inherited PG service. Every SQL fixture checks the expected
server data directory before loading the library. The negative guard test
requires an actual SQL error and nonzero psql status, not a successful `\quit`.
The runner stops its server on exit and retains logs/data for inspection.
No recursive cleanup is performed. Native extension crashes must never be
exercised in a shared cluster: a backend crash can disconnect other databases.

## What the experiment proves

- An ascending negative-BM25 operator can use an ordered `Index Scan` with an
  `Index Cond` and `Order By`, with no PostgreSQL Sort node.
- Predicate candidates are collected from one corpus searcher and fully
  scored before returning TIDs. PostgreSQL applies visibility and rechecks
  the complete qual; LIMIT is never applied inside the AM before this step.
- A positive `pgtantivy.max_scan_rows` bound errors before partial output,
  including when the SQL query has a smaller LIMIT.
- Generic prepared parameters and lateral rescans reset private scan state.
- Sparse ordering hits across multiple commits do not move the scorer
  backwards; all-zero ranking retains every predicate candidate.
- Standalone SQL scoring reproduces corpus scores for exercised English/CJK,
  OR/AND, punctuation, duplicate-body and long-fieldnorm cases, including
  NULL and nonmatching input semantics.

The SQL fixtures currently bind the operator's standalone fallback to their
known test corpus. The experiment has no general public corpus/context type.
The handler's experimental `amoptionalkey=false` excludes order-only paths:
existing sidecars omit NULL bodies. A pure ORDER BY therefore retains its full
sequential-scan/sort fallback. The fixture requires non-NULL ID values because
existing AM build behavior skips NULL `id_column` rows.

The AM materializes and sorts candidates internally; absence of a PostgreSQL
Sort does not demonstrate a speedup or streaming top-k execution. For a single
analyzed body TermQuery with fieldnorms and frequency postings, scalar scoring
now uses Tantivy's own `Bm25Weight` and norm codec directly, without a RAM writer.
Complex query shapes still create a one-document RAM index per row using the
corpus Weight, and remain intentionally expensive. For non-NULL bodies in a
nonempty corpus, the strict fast test entry rejects
unsupported query shapes instead of silently taking the reference path. Both
scalar entries still return zero before query parsing for NULL bodies or empty
corpora. Oversized tokens fail explicitly on the direct path, including when
selected by the main scalar entry. This intentionally differs from Tantivy's
indexer, which drops those tokens; complex query shapes retain that old reference
behavior. This experiment does not claim equivalence for every possible input.

## Corrections established by testing

`RelationGetIndexScan` in PostgreSQL 17 uses `palloc`, not `palloc0`. The AM must
initialize its ordering-result pointers even for zero ordering keys, before
cleanup can inspect them. Missing this initialization caused a backend crash
on an ordinary unordered count in the first experimental version. It was
reproduced and fixed in an independent instance; existing suites then passed
for both experimental and default builds. The initial shared-cluster attempt
disconnected other test sessions during recovery; database isolation alone
was inadequate.

Tantivy's scorer can already be past a predicate candidate when rank postings
are sparse. The collector now calls `seek(target)` only when `doc() < target`,
reads a score when equal, and assigns zero when ahead or terminated. A temporary
release-mode contract assertion demonstrated the invalid call in the original
loop before this correction.

## Remaining gates

Before a public feature or merge into the normal path:

- Define corpus identity, SQL context/operator types, privilege checks and
  multi-index/analyzer compatibility.
- Share a statement-pinned corpus view between AM ordering and SQL expression
  projection, including concurrent refresh behavior.
- Extend the no-RAM scalar path beyond the verified single-term cases while
  keeping correct standalone evaluation and explicit input limits.
- Verify NULL ordering parameters, multiple ordering expressions, directions,
  cancellation/error cleanup and memory-context lifetimes.
- Check PG18/19 interfaces. CI builds the optional feature and invokes the
  independent-instance runner after the default suite. Checkpoint `5979b10`
  passed run `48763903002`; subsequent changes require their own CI result.

The constant planner cost model is unchanged. Cost estimation is the next
candidate after the ranking feature's contract has been closed.
