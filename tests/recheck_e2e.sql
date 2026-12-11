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

DROP TABLE IF EXISTS rc_docs CASCADE;
CREATE TABLE rc_docs (id bigint PRIMARY KEY, body text);

-- 1. The operator function must agree with the index, in both directions.
--    (a) token-level, not whole-string: the index matches "量子" AND "计算";
--        the row text "量子 计算" never contains the literal "量子计算".
SELECT pgtantivy_match('量子 计算', '量子计算') AS token_and_true;
--    (b) case-insensitive, like the index's LowerCaser.
SELECT pgtantivy_match('Quantum Computing', 'quantum') AS lower_true;
SELECT pgtantivy_match('quantum computing', 'QUANTUM') AS upper_query_true;
--    (c) and still rejects a row that lacks a term.
SELECT pgtantivy_match('苹果 香蕉', '量子') AS missing_false;

-- 2. A real corpus: index path vs forced seqscan path must return the same rows.
INSERT INTO rc_docs SELECT g,
  CASE WHEN g % 3 = 0 THEN '量子 计算 语料 ' || g
       WHEN g % 3 = 1 THEN '苹果 香蕉 语料 ' || g
       ELSE 'QUANTUM 芯片 语料 ' || g END
FROM generate_series(1, 3000) g;
CREATE INDEX rc_docs_fts ON rc_docs USING pgtantivy (body)
  WITH (text_column = 'body', id_column = 'id');

SELECT count(*) AS index_path_1000 FROM rc_docs WHERE body @@@ '量子';
SET enable_bitmapscan = off;
SELECT count(*) AS seqscan_path_1000 FROM rc_docs WHERE body @@@ '量子';
SET enable_bitmapscan = on;
SELECT count(*) AS index_path_lower_1000 FROM rc_docs WHERE body @@@ 'quantum';
SET enable_bitmapscan = off;
SELECT count(*) AS seqscan_path_lower_1000 FROM rc_docs WHERE body @@@ 'quantum';
SET enable_bitmapscan = on;

-- 3. xs_recheck is plumbed: the plan must show a Recheck Cond.
EXPLAIN (COSTS OFF) SELECT id FROM rc_docs WHERE body @@@ '量子';

-- 4. recheck=off is still allowed (escape hatch for huge result sets).
SET pgtantivy.recheck = off;
EXPLAIN (COSTS OFF) SELECT id FROM rc_docs WHERE body @@@ '量子';
SET pgtantivy.recheck = on;
SELECT count(*) AS after_toggle_still_1000 FROM rc_docs WHERE body @@@ '量子';

-- 5. Runtime proof that xs_recheck reaches the executor.
--    Point the index's text_column at a column OTHER than the indexed one, so a
--    document's text and the heap row's indexed column disagree: the index
--    matches on `note`, the qual reads `body`. Recheck must then drop the row.
DROP TABLE IF EXISTS rc_mismatch CASCADE;
CREATE TABLE rc_mismatch (id bigint PRIMARY KEY, body text, note text);
INSERT INTO rc_mismatch
  SELECT g, '水果 语料 ' || g, CASE WHEN g % 2 = 0 THEN '量子 计算 ' || g ELSE '普通 杂项 ' || g END
  FROM generate_series(1, 400) g;
CREATE INDEX rc_mismatch_fts ON rc_mismatch USING pgtantivy (body)
  WITH (text_column = 'note', id_column = 'id');

SET enable_seqscan = off;   -- force the bitmap path: the point is the recheck
SET pgtantivy.recheck = off;
SELECT count(*) AS mismatched_rows_kept_200 FROM rc_mismatch WHERE body @@@ '量子';
SET pgtantivy.recheck = on;
SELECT count(*) AS mismatched_rows_after_recheck_0 FROM rc_mismatch WHERE body @@@ '量子';
SET enable_seqscan = on;
EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF)
  SELECT count(*) FROM rc_mismatch WHERE body @@@ '量子';

-- 6. A `language='simple'` index must not be false-killed by the recheck:
--    the simple tokenizer splits "a.b" into two terms, so a row containing
--    "a b" is a legitimate hit even though it never contains "a.b".
DROP TABLE IF EXISTS rc_simple CASCADE;
CREATE TABLE rc_simple (id bigint PRIMARY KEY, body text);
INSERT INTO rc_simple SELECT g, CASE WHEN g % 2 = 0 THEN 'a b 语料' ELSE 'c d 语料' END
  FROM generate_series(1, 400) g;
CREATE INDEX rc_simple_fts ON rc_simple USING pgtantivy (body)
  WITH (text_column = 'body', id_column = 'id', language = 'simple');
SET enable_seqscan = off;
SELECT count(*) AS simple_punct_hits_200 FROM rc_simple WHERE body @@@ 'a.b';
SET enable_seqscan = on;
SELECT pgtantivy_match('a b 语料', 'a.b') AS punct_not_false_killed;
