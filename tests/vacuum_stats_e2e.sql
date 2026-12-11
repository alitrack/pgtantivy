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

DROP TABLE IF EXISTS v_docs CASCADE;
CREATE TABLE v_docs (id bigint PRIMARY KEY, body text);
INSERT INTO v_docs SELECT g, '回收 语料 ' || g FROM generate_series(1, 20000) g;
CREATE INDEX v_docs_fts ON v_docs USING pgtantivy (body)
  WITH (text_column = 'body', id_column = 'id');
SELECT docs AS built_20000 FROM pgtantivy_list() WHERE name = 'v_docs_fts';

\echo '=== 1) VACUUM must report the real size back to the catalog ==='
VACUUM v_docs;
SELECT reltuples::bigint AS index_reltuples_20000 FROM pg_class WHERE relname = 'v_docs_fts';

\echo '=== 2) a 5000-row purge: VACUUM drops exactly those documents ==='
DELETE FROM v_docs WHERE id % 4 = 0;
VACUUM v_docs;
SELECT count(*) AS searchable_15000 FROM v_docs WHERE body @@@ '回收';
SELECT docs AS sidecar_15000 FROM pgtantivy_list() WHERE name = 'v_docs_fts';
SELECT reltuples::bigint AS index_reltuples_15000 FROM pg_class WHERE relname = 'v_docs_fts';

\echo '=== 3) a large purge crosses the 8192 chunk threshold without erroring ==='
DELETE FROM v_docs;
VACUUM v_docs;
SELECT docs AS sidecar_empty_0 FROM pgtantivy_list() WHERE name = 'v_docs_fts';
SELECT count(*) AS searchable_0 FROM v_docs WHERE body @@@ '回收';

\echo '=== 4) the index still keeps up after all that ==='
INSERT INTO v_docs VALUES (100001, '重建 语料'), (100002, '普通 杂项');
SELECT count(*) AS after_reinsert_1 FROM v_docs WHERE body @@@ '重建';
SELECT docs AS sidecar_1 FROM pgtantivy_list() WHERE name = 'v_docs_fts';
