-- One transaction may buffer at most pgtantivy.max_pending_rows rows.
-- Over the cap the insert must FAIL (never silently leave rows unindexed),
-- and the aborted transaction must leave neither heap rows nor documents.
LOAD '/tmp/pgext/lib/pgtantivy.so';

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

DROP TABLE IF EXISTS cap_docs CASCADE;
CREATE TABLE cap_docs (id bigint PRIMARY KEY, body text);
INSERT INTO cap_docs SELECT g, '批量 语料 ' || g FROM generate_series(1, 1000) g;
CREATE INDEX cap_docs_fts ON cap_docs USING pgtantivy (body)
  WITH (text_column = 'body', id_column = 'id');

SELECT count(*) AS built_1000 FROM cap_docs WHERE body @@@ '批量';
SELECT docs AS sidecar_before FROM pgtantivy_list() WHERE name = 'cap_docs_fts';

\echo '=== 1) 6 rows with the cap at 5 must ERROR (no silent drop) ==='
SET pgtantivy.max_pending_rows = 5;
INSERT INTO cap_docs SELECT g, '超限 语料 ' || g FROM generate_series(2001, 2006) g;
\echo '--- the statement above must have failed; heap + sidecar must be unchanged ---'
SELECT count(*) AS heap_rows_after_fail_1000 FROM cap_docs;
SELECT count(*) AS match_after_fail_1000 FROM cap_docs WHERE body @@@ '超限';
SELECT docs AS sidecar_after_fail_1000 FROM pgtantivy_list() WHERE name = 'cap_docs_fts';

\echo '=== 2) the aborted buffer must not leak into the next transaction ==='
-- What this proves: the next transaction indexes exactly its own 3 rows, so a
-- buffer left over from the aborted statement would show up here (the heap
-- hides dead ctids, which is why the sidecar count is the assertion).
-- What it does NOT prove: the arm-before-push ordering. Re-ordering the arm in
-- `queue_am_insert` does not reproduce a leak in this sequence, because the
-- subtransaction/transaction-end drain clears the buffer anyway; the ordering
-- is inspected for, not tested.
INSERT INTO cap_docs SELECT g, '恢复 语料 ' || g FROM generate_series(3001, 3003) g;
SELECT count(*) AS after_next_txn_1003 FROM cap_docs WHERE body @@@ '批量' OR body @@@ '恢复';
SELECT docs AS sidecar_after_next_1003 FROM pgtantivy_list() WHERE name = 'cap_docs_fts';
SELECT count(*) AS leaked_over_cap_0 FROM cap_docs WHERE body @@@ '超限';

\echo '=== 3) raising the cap lets the same batch through ==='
SET pgtantivy.max_pending_rows = 0;
INSERT INTO cap_docs SELECT g, '放行 语料 ' || g FROM generate_series(4001, 4006) g;
SELECT count(*) AS after_raise_6 FROM cap_docs WHERE body @@@ '放行';
SELECT docs AS sidecar_after_raise_1009 FROM pgtantivy_list() WHERE name = 'cap_docs_fts';

\echo '=== 4) a cap of exactly N must accept N rows ==='
SET pgtantivy.max_pending_rows = 6;
INSERT INTO cap_docs SELECT g, '边界 语料 ' || g FROM generate_series(5001, 5006) g;
SELECT count(*) AS at_cap_6 FROM cap_docs WHERE body @@@ '边界';

\echo '=== 5) the trigger-synced sidecar path has the same cap ==='
DO $ddl$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_proc WHERE proname = 'pgtantivy_create') THEN
    EXECUTE $f$CREATE FUNCTION pgtantivy_create(name text, rows_json text, lang text)
      RETURNS text AS '/tmp/pgext/lib/pgtantivy.so', 'pgtantivy_create_wrapper'
      LANGUAGE C STRICT$f$;
  END IF;
  IF NOT EXISTS (SELECT 1 FROM pg_proc WHERE proname = 'pgtantivy_sync_trigger') THEN
    EXECUTE $f$CREATE FUNCTION pgtantivy_sync_trigger()
      RETURNS trigger AS '/tmp/pgext/lib/pgtantivy.so', 'pgtantivy_sync_trigger_wrapper'
      LANGUAGE C$f$;
  END IF;
END
$ddl$;

SELECT pgtantivy_create('cap_trig', '[]', 'simple') IS NOT NULL AS trig_created;
DROP TABLE IF EXISTS trig_docs CASCADE;
CREATE TABLE trig_docs (id bigint PRIMARY KEY, body text);
CREATE TRIGGER trig_docs_sync AFTER INSERT OR UPDATE OR DELETE ON trig_docs
  FOR EACH ROW EXECUTE PROCEDURE pgtantivy_sync_trigger('cap_trig', 'id', 'body');
SET pgtantivy.max_pending_rows = 5;
INSERT INTO trig_docs SELECT g, '触发 语料 ' || g FROM generate_series(1, 6) g;
\echo '--- must have failed; nothing may reach the sidecar ---'
SELECT count(*) AS trig_heap_after_fail_0 FROM trig_docs;
SELECT docs AS trig_sidecar_after_fail_0 FROM pgtantivy_list() WHERE name = 'cap_trig';
SET pgtantivy.max_pending_rows = 3;
INSERT INTO trig_docs SELECT g, '触发 语料 ' || g FROM generate_series(1, 3) g;
SELECT docs AS trig_sidecar_after_3 FROM pgtantivy_list() WHERE name = 'cap_trig';
