# Experimental ranking review receipt

Status: independent static review permits an experimental checkpoint. Clippy completed with no new diagnostics relative to cc41444 (baseline 29 warnings, experimental build 28). No production merge approval is implied.

## Scope and independence

Local sigil review attempts did not deliver usable reports (step limit / timeout), and were not counted as passing reviews. Independent subagents then read the actual implementation and test runner. Reviews were static; build and SQL test evidence was produced separately by the coordinator.

## Findings and disposition

1. Corpus-derived query Weight on a same-schema/tokenizer RAM segment: accepted for the exercised body query types. No claim that every Tantivy Query Weight can be transferred this way. Per-row RAM indexing and per-call searcher acquisition remain experimental limitations.
2. Scan pointer ownership: PostgreSQL core uses palloc for the scan descriptor. Missing zero-ordering initialization caused the documented backend crash. The AM now initializes its own ordering arrays to NULL before allocation and releases only its own arrays. Runtime keys are copied into core-owned buffers; rescan replaces and releases private state.
3. Sparse scorer traversal: review requested verification of the seek contract. Source check and a temporary release assertion demonstrated a backward-seek attempt in the original loop. Fixed by seeking only when current doc is below the target, scoring equality directly and returning zero when ahead/terminated. Expanded sparse/multi-commit tests and original six suites then passed.
4. Fixture completeness: test IDs are NOT NULL. Mandatory index keys prevent an order-only AM path from dropping NULL bodies. A generic public SQL context, cross-index matching and NULL-ID production contract remain unresolved.
5. Test isolation: the portable runner creates a new PGDATA/socket, disables TCP, overrides connection identity, clears inherited service/host-address/options variables, checks actual PGDATA before LOAD, and stops only its own server. Negative PGDATA guard checks both nonzero psql status and refusal text.

## Latest independent verdict

PASS for committing the default-off experimental checkpoint. No blocking issue found in the reviewed seek fix, runner lifecycle, SQL guard or quoting. Startup-to-trap timing and cancellation/startup-failure lifecycle tests were identified as follow-up hardening, not validated behavior.

## Open gates

- Clippy was initially unavailable; it was installed and both builds were scanned using the same lockfile and toolchain. A comparison of diagnostic code, message, normalized source filename and primary source text found zero new warnings. See rank-probe-clippy.json. Remaining warnings are not described as a warning-free build.
- Public feature/merge gates in rank-probe.md remain open: corpus identity/privileges, multi-index/analyzer compatibility, statement-level corpus pinning, projection cost, error cleanup, cross-version validation and CI.
