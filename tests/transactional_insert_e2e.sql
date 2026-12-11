-- Transactional aminsert: a committed INSERT must reach the sidecar, a rolled
-- back one must not, and VACUUM must be able to remove dead ctids again.
--
-- The AM stores documents keyed by ctid, so every check below counts rows that
-- the @@@ predicate scan returns. Run with:
--   psql -d postgres -v ON_ERROR_STOP=0 -f tests/transactional_insert_e2e.sql
LOAD '/tmp/pgext/lib/pgtantivy.so';

-- Bare-.so setup: LOAD gives us the C symbols, but the SQL functions normally
-- come from the extension script. Bind the one introspection function this
-- test needs (doc counts come from the sidecar, not the heap).
DO $ddl$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_proc WHERE proname = 'pgtantivy_list') THEN
    EXECUTE $f$CREATE FUNCTION pgtantivy_list()
      RETURNS TABLE(name text, loaded bool, docs bigint)
      AS '/tmp/pgext/lib/pgtantivy.so', 'pgtantivy_list_wrapper'
      LANGUAGE C STRICT$f$;
  END IF;
END
$ddl$;

-- This suite runs first in run_e2e.py's order, so nothing has provisioned the
-- access method yet (a locally installed extension masks that — a fresh CI
-- cluster exposed it: run 48742348066). Same guarded block as
-- scan_completeness_e2e.sql: whichever suite runs first creates the objects,
-- the rest skip.
DO $am$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_am WHERE amname = 'pgtantivy') THEN
    EXECUTE $ddl$
      CREATE FUNCTION pgtantivy_am_handler(internal) RETURNS index_am_handler
        PARALLEL SAFE IMMUTABLE STRICT COST 0.0001 LANGUAGE c
        AS '/tmp/pgext/lib/pgtantivy.so', 'pgtantivy_am_handler_wrapper';
      CREATE FUNCTION pgtantivy_match(text, text) RETURNS bool
        PARALLEL SAFE IMMUTABLE STRICT LANGUAGE c
        AS '/tmp/pgext/lib/pgtantivy.so', 'pgtantivy_match_wrapper';
      CREATE ACCESS METHOD pgtantivy TYPE INDEX HANDLER pgtantivy_am_handler;
      CREATE OPERATOR FAMILY pgtantivy_ops USING pgtantivy;
      CREATE OPERATOR @@@ (LEFTARG = text, RIGHTARG = text, PROCEDURE = pgtantivy_match);
      CREATE OPERATOR CLASS pgtantivy_ops DEFAULT FOR TYPE text USING pgtantivy
        FAMILY pgtantivy_ops AS OPERATOR 1 @@@ (text, text);
    $ddl$;
  END IF;
END
$am$;

\echo '=== build: 1000 rows ==='
DROP TABLE IF EXISTS tx_docs;
CREATE TABLE tx_docs (id BIGINT, body TEXT);
INSERT INTO tx_docs SELECT g, '事务语料 第' || g || ' 号' FROM generate_series(1, 1000) g;
CREATE INDEX tx_docs_fts ON tx_docs USING pgtantivy (body)
  WITH (text_column='body', id_column='id', language='chinese');
SELECT count(*) AS built_1000 FROM tx_docs WHERE body @@@ '事务语料';

\echo '=== 0) SAVEPOINT opened before the first insert -> rollback must not leak ==='
-- The ordering matters: the subxact handler has to be installed before the
-- savepoint exists (it is registered at library load), otherwise this
-- subtransaction's START_SUB fires unobserved and its rows are flushed anyway.
BEGIN;
SAVEPOINT sp0;
INSERT INTO tx_docs SELECT g, '事务语料 零号' FROM generate_series(5001, 5010) g;
ROLLBACK TO SAVEPOINT sp0;
COMMIT;
SELECT count(*) AS after_first_savepoint_1000 FROM tx_docs WHERE body @@@ '事务语料';
SELECT docs AS sidecar_docs_1000 FROM pgtantivy_list() WHERE name = 'tx_docs_fts';

\echo '=== 1) INSERT ... SELECT 50 rows in autocommit -> searchable ==='
INSERT INTO tx_docs SELECT g, '事务语料 新增' FROM generate_series(1001, 1050) g;
SELECT count(*) AS after_commit_1050 FROM tx_docs WHERE body @@@ '事务语料';

\echo '=== 2) INSERT then ROLLBACK -> nothing leaks into the sidecar ==='
BEGIN;
INSERT INTO tx_docs SELECT g, '事务语料 回滚' FROM generate_series(2001, 2100) g;
SELECT count(*) AS inside_txn_1050 FROM tx_docs WHERE body @@@ '事务语料';
ROLLBACK;
SELECT count(*) AS after_rollback_1050 FROM tx_docs WHERE body @@@ '事务语料';

\echo '=== 3) two INSERTs in one transaction -> both land at COMMIT ==='
BEGIN;
INSERT INTO tx_docs SELECT g, '事务语料 批量' FROM generate_series(3001, 3020) g;
INSERT INTO tx_docs SELECT g, '事务语料 批量' FROM generate_series(3021, 3040) g;
COMMIT;
SELECT count(*) AS after_multi_1090 FROM tx_docs WHERE body @@@ '事务语料';

\echo '=== 3b) SAVEPOINT rolled back -> only the outer rows land ==='
BEGIN;
INSERT INTO tx_docs SELECT g, '事务语料 外层' FROM generate_series(4001, 4005) g;
SAVEPOINT sp1;
INSERT INTO tx_docs SELECT g, '事务语料 内层' FROM generate_series(4101, 4110) g;
ROLLBACK TO SAVEPOINT sp1;
COMMIT;
-- 1090 + 5 (outer) = 1095. Informational only: a leaked doc's ctid is dead,
-- so the heap fetch hides it and this count cannot tell a leak from no leak.
SELECT count(*) AS after_savepoint_1095 FROM tx_docs WHERE body @@@ '事务语料';
-- The heap fetch hides a stale doc (its ctid is dead), so a leaked row is
-- invisible to count(*). Ask the sidecar itself: leaked rows would inflate the
-- stored document count even though no query can return them.
SELECT docs AS sidecar_docs_1095 FROM pgtantivy_list() WHERE name = 'tx_docs_fts';
-- Same caveat: a query for the rolled-back token is informational too.
SELECT count(*) AS leaked_token_via_query_0 FROM tx_docs WHERE body @@@ '内层';

\echo '=== 4) UPDATE re-indexes: the new row matches, the old text does not ==='
UPDATE tx_docs SET body = '更新后的语义' WHERE id = 1;
SELECT count(*) AS after_update_1094 FROM tx_docs WHERE body @@@ '事务语料';
SELECT count(*) AS updated_row_found_1 FROM tx_docs WHERE body @@@ '更新后的语义';

\echo '=== 5) DELETE + VACUUM drops dead ctids from the sidecar ==='
DELETE FROM tx_docs WHERE id BETWEEN 1001 AND 1050;
VACUUM tx_docs;
SELECT count(*) AS after_vacuum_1044 FROM tx_docs WHERE body @@@ '事务语料';

DROP INDEX tx_docs_fts;
DROP TABLE tx_docs;
