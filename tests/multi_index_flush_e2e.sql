-- Multi-index transactions: the PRE_COMMIT flush must be all-or-nothing up to
-- the commit pass. A failure while staging ANY index aborts the transaction
-- with zero durable sidecar changes (heap rolls back, no sidecar advanced);
-- only the commit pass itself can leave a partial state, and it stops at the
-- first failure instead of committing the remaining groups.
--
-- The staging failure is injected with pgtantivy.debug_fail_flush_on (test
-- hook): it fires after that index's documents are applied but before ANY
-- sidecar commit — the exact point whose atomicity this suite asserts.
LOAD '/tmp/pgext/lib/pgtantivy.so';
SET client_min_messages = WARNING;

-- Bare-.so scaffolding (same guarded blocks as transactional_insert_e2e.sql,
-- so this suite also runs standalone on a stock cluster).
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

DROP TABLE IF EXISTS mi_a CASCADE;
DROP TABLE IF EXISTS mi_b CASCADE;
CREATE TABLE mi_a (id BIGINT, body TEXT);
CREATE TABLE mi_b (id BIGINT, body TEXT);
INSERT INTO mi_a SELECT g, '原子语料 甲' || g FROM generate_series(1, 100) g;
INSERT INTO mi_b SELECT g, '原子语料 乙' || g FROM generate_series(1, 100) g;
CREATE INDEX mi_a_fts ON mi_a USING pgtantivy (body)
  WITH (text_column='body', id_column='id', language='chinese');
CREATE INDEX mi_b_fts ON mi_b USING pgtantivy (body)
  WITH (text_column='body', id_column='id', language='chinese');

SELECT count(*) AS a_built_100 FROM mi_a WHERE body @@@ '原子语料';
SELECT count(*) AS b_built_100 FROM mi_b WHERE body @@@ '原子语料';
SELECT docs AS a_docs_100 FROM pgtantivy_list() WHERE name = 'mi_a_fts';
SELECT docs AS b_docs_100 FROM pgtantivy_list() WHERE name = 'mi_b_fts';

\echo '=== 1) one transaction writing both indexes advances both ==='
BEGIN;
INSERT INTO mi_a SELECT g, '原子语料 新增' FROM generate_series(101, 110) g;
INSERT INTO mi_b SELECT g, '原子语料 新增' FROM generate_series(101, 110) g;
COMMIT;
SELECT count(*) AS a_after_110 FROM mi_a WHERE body @@@ '原子语料';
SELECT count(*) AS b_after_110 FROM mi_b WHERE body @@@ '原子语料';
SELECT docs AS a_docs_110 FROM pgtantivy_list() WHERE name = 'mi_a_fts';
SELECT docs AS b_docs_110 FROM pgtantivy_list() WHERE name = 'mi_b_fts';

\echo '=== 2) staging failure on the SECOND index -> neither sidecar moves ==='
SET pgtantivy.debug_fail_flush_on = 'mi_b_fts';
BEGIN;
INSERT INTO mi_a SELECT g, '原子语料 应回滚' FROM generate_series(201, 210) g;
INSERT INTO mi_b SELECT g, '原子语料 应回滚' FROM generate_series(201, 210) g;
COMMIT;
ROLLBACK;   -- clear the aborted transaction the failed COMMIT left behind
RESET pgtantivy.debug_fail_flush_on;
SELECT count(*) AS a_heap_after_fail_110 FROM mi_a;
SELECT count(*) AS a_match_after_fail_110 FROM mi_a WHERE body @@@ '原子语料';
SELECT count(*) AS b_match_after_fail_110 FROM mi_b WHERE body @@@ '原子语料';
SELECT docs AS a_docs_after_fail_110 FROM pgtantivy_list() WHERE name = 'mi_a_fts';
SELECT docs AS b_docs_after_fail_110 FROM pgtantivy_list() WHERE name = 'mi_b_fts';

\echo '=== 3) staging failure on the FIRST index -> same all-or-nothing ==='
SET pgtantivy.debug_fail_flush_on = 'mi_a_fts';
BEGIN;
INSERT INTO mi_a SELECT g, '原子语料 乙回滚' FROM generate_series(301, 305) g;
INSERT INTO mi_b SELECT g, '原子语料 甲回滚' FROM generate_series(301, 305) g;
COMMIT;
ROLLBACK;
RESET pgtantivy.debug_fail_flush_on;
SELECT docs AS a_docs_after_fail2_110 FROM pgtantivy_list() WHERE name = 'mi_a_fts';
SELECT docs AS b_docs_after_fail2_110 FROM pgtantivy_list() WHERE name = 'mi_b_fts';

\echo '=== 4) no lock poisoning: a later transaction still flushes both ==='
-- The failed flushes longjmp'd out of the PRE_COMMIT callback while writers
-- were open; the sidecars' directory locks must have been released on the way
-- out, or every later write in this session would fail to open a writer.
BEGIN;
INSERT INTO mi_a SELECT g, '原子语料 恢复' FROM generate_series(401, 403) g;
INSERT INTO mi_b SELECT g, '原子语料 恢复' FROM generate_series(401, 403) g;
COMMIT;
SELECT count(*) AS a_recovered_113 FROM mi_a WHERE body @@@ '原子语料';
SELECT count(*) AS b_recovered_113 FROM mi_b WHERE body @@@ '原子语料';
SELECT docs AS a_docs_recovered_113 FROM pgtantivy_list() WHERE name = 'mi_a_fts';
SELECT docs AS b_docs_recovered_113 FROM pgtantivy_list() WHERE name = 'mi_b_fts';
