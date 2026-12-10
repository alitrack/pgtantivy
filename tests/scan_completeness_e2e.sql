-- Predicate completeness for the bitmap path.
--
-- A `@@@` scan is a predicate: `count(*) ... WHERE body @@@ 'q'` must see
-- every matching row. Before this test existed the AM silently stopped at
-- 10,000 hits, so the answer was wrong with no error.
LOAD '/tmp/pgext/lib/pgtantivy.so';
SET client_min_messages = WARNING;

-- A normally installed extension gets these objects from `CREATE EXTENSION`;
-- this script provisions them from a bare .so so it can run on a stock cluster.
DO $$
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
END $$;

DROP TABLE IF EXISTS scan_big;
CREATE TABLE scan_big (id BIGINT, body TEXT);
INSERT INTO scan_big
SELECT g, '压测语料 第 ' || g || ' 条' FROM generate_series(1, 15000) g;

CREATE INDEX scan_big_fts ON scan_big USING pgtantivy (body)
  WITH (text_column='body', id_column='id', language='chinese');

-- 1) default (pgtantivy.max_scan_rows = 0, unlimited): all 15,000 rows.
SELECT count(*) AS expect_15000 FROM scan_big WHERE body @@@ '压测语料';

-- 2) a positive bound must raise an ERROR instead of returning a truncated set.
SET pgtantivy.max_scan_rows = 10000;
SELECT count(*) AS must_error FROM scan_big WHERE body @@@ '压测语料';
RESET pgtantivy.max_scan_rows;

-- 3) after the error the connection is usable and the default is restored.
SELECT count(*) AS still_15000 FROM scan_big WHERE body @@@ '压测语料';

DROP INDEX scan_big_fts;
DROP TABLE scan_big;