\set ON_ERROR_STOP on
-- The runner supplies both variables; fail with a real SQL error before LOAD.
SELECT set_config('rank_probe.expected_data', :'probe_expected_data', false);
DO $$
BEGIN
 IF current_setting('data_directory') <> current_setting('rank_probe.expected_data') THEN
  RAISE EXCEPTION 'Refusing to load experimental AM code on an unexpected cluster';
 END IF;
END $$;
LOAD :'probe_library';
CREATE OR REPLACE FUNCTION probe_create(text,text,text) RETURNS text
AS :'probe_library','pgtantivy_create_wrapper' LANGUAGE C STRICT;
CREATE OR REPLACE FUNCTION probe_search(text,text,bigint,bool DEFAULT false)
RETURNS TABLE(id bigint, score float8)
AS :'probe_library','pgtantivy_search_wrapper' LANGUAGE C STRICT;
CREATE OR REPLACE FUNCTION probe_rank(text,text,text,bool DEFAULT false) RETURNS float8
AS :'probe_library','pgtantivy_rank_probe_wrapper' LANGUAGE C;
CREATE TEMP TABLE rank_docs(id bigint, body text);
INSERT INTO rank_docs VALUES
 (1,'quantum quantum computing'),
 (2,'quantum banana banana banana banana'),
 (3,'quantum quantum computing'),
 (4,'banana apples'),
 (5,NULL);
SELECT probe_create('rank_probe_corpus',
 (SELECT json_agg(json_build_object('id',id,'text',body))::text FROM rank_docs WHERE body IS NOT NULL), 'english');
DO $$
DECLARE mismatch int;
BEGIN
 SELECT count(*) INTO mismatch FROM rank_docs d
 JOIN probe_search('rank_probe_corpus','quantum',100,false) s USING(id)
 WHERE abs(probe_rank('rank_probe_corpus',d.body,'quantum',false) + s.score) > 1e-9;
 IF mismatch <> 0 THEN RAISE EXCEPTION 'rank scores disagree with named corpus BM25'; END IF;
 IF (SELECT count(*) FROM probe_search('rank_probe_corpus','quantum',100,false)) <> 3
 THEN RAISE EXCEPTION 'fixture did not match three documents'; END IF;
END $$;
\echo PASS: matching scores equal negative corpus BM25

DO $$
DECLARE q text; mode bool; mismatch int; actual bigint[]; expected bigint[];
BEGIN
 FOREACH q IN ARRAY ARRAY['quantum computing','banana','absent','quantum''s'] LOOP
  FOREACH mode IN ARRAY ARRAY[false,true] LOOP
   SELECT count(*) INTO mismatch FROM rank_docs d
   LEFT JOIN probe_search('rank_probe_corpus',q,100,mode) s USING(id)
   WHERE abs(probe_rank('rank_probe_corpus',d.body,q,mode) + coalesce(s.score,0)) > 1e-9;
   IF mismatch <> 0 THEN RAISE EXCEPTION 'rank mismatch: query %, conjunction %',q,mode; END IF;
  END LOOP;
 END LOOP;
 IF probe_rank('rank_probe_corpus',NULL,'quantum',false) IS DISTINCT FROM 0::float8
 THEN RAISE EXCEPTION 'NULL input must have defined zero score'; END IF;
 IF probe_rank('rank_probe_corpus','banana apples','quantum',false) <> 0
 THEN RAISE EXCEPTION 'nonmatching body must score zero'; END IF;
 IF probe_rank('rank_probe_corpus','quantum quantum computing','quantum',false)
  <> probe_rank('rank_probe_corpus',(SELECT body FROM rank_docs WHERE id=3),'quantum',false)
 THEN RAISE EXCEPTION 'duplicate body scores disagree'; END IF;
 SELECT array_agg(id ORDER BY probe_rank('rank_probe_corpus',body,'quantum',false),id)
 INTO actual FROM rank_docs;
 SELECT array_agg(id ORDER BY score DESC,id) || ARRAY[4,5]::bigint[] INTO expected
 FROM probe_search('rank_probe_corpus','quantum',100,false);
 IF actual IS DISTINCT FROM expected
 THEN RAISE EXCEPTION 'full order mismatch: actual %, expected %',actual,expected; END IF;
END $$;
\echo PASS: OR/AND, punctuation, NULL, nonmatches, duplicates, complete SQL ordering

CREATE TEMP TABLE rank_cjk(id bigint, body text);
INSERT INTO rank_cjk VALUES
 (11,'量子计算与人工智能'),
 (12,'量子计算'),
 (13,repeat('量子计算 ',100)),
 (14,'香蕉和苹果'),
 (15,'量子计算与人工智能');
SELECT probe_create('rank_probe_cjk',
 (SELECT json_agg(json_build_object('id',id,'text',body))::text FROM rank_cjk), 'chinese');
DO $$
DECLARE q text; mode bool; mismatch int;
BEGIN
 FOREACH q IN ARRAY ARRAY['量子计算','人工智能','量子 人工智能','不存在的词'] LOOP
  FOREACH mode IN ARRAY ARRAY[false,true] LOOP
   SELECT count(*) INTO mismatch FROM rank_cjk d
   LEFT JOIN probe_search('rank_probe_cjk',q,100,mode) s USING(id)
   WHERE abs(probe_rank('rank_probe_cjk',d.body,q,mode) + coalesce(s.score,0)) > 1e-9;
   IF mismatch <> 0 THEN RAISE EXCEPTION 'CJK rank mismatch: query %, conjunction %',q,mode; END IF;
  END LOOP;
 END LOOP;
END $$;
\echo PASS: CJK analyzer, long-body fieldnorms and duplicate CJK text match corpus scores
