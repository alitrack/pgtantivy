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

-- The strict helper proves a direct term scorer was used, rather than silently
-- taking the RAM-index reference path. Main probe still supports complex queries.
CREATE OR REPLACE FUNCTION probe_fast(text,text,text,bool DEFAULT false) RETURNS float8
AS :'probe_library','pgtantivy_rank_fast_probe_wrapper' LANGUAGE C;
DO $$
DECLARE q text; mode bool; mismatch int;
BEGIN
 FOREACH q IN ARRAY ARRAY['quantum','banana','absent'] LOOP
  FOREACH mode IN ARRAY ARRAY[false,true] LOOP
   SELECT count(*) INTO mismatch FROM rank_docs d
   LEFT JOIN probe_search('rank_probe_corpus',q,100,mode) s USING(id)
   WHERE abs(probe_fast('rank_probe_corpus',d.body,q,mode) + coalesce(s.score,0)) > 1e-9;
   IF mismatch <> 0 THEN RAISE EXCEPTION 'direct term score mismatch: %, %',q,mode; END IF;
  END LOOP;
 END LOOP;
 SELECT count(*) INTO mismatch FROM rank_cjk d
 LEFT JOIN probe_search('rank_probe_cjk','苹果',100,false) s USING(id)
 WHERE abs(probe_fast('rank_probe_cjk',d.body,'苹果',false) + coalesce(s.score,0)) > 1e-9;
 IF mismatch <> 0 THEN RAISE EXCEPTION 'direct CJK term score mismatch'; END IF;
 IF probe_fast('rank_probe_corpus',NULL,'quantum',false) IS DISTINCT FROM 0::float8
 THEN RAISE EXCEPTION 'direct term NULL policy changed'; END IF;
 BEGIN
  PERFORM probe_fast('rank_probe_corpus','quantum computing','quantum computing',false);
  RAISE EXCEPTION 'strict fast scorer unexpectedly accepted a complex query';
 EXCEPTION WHEN OTHERS THEN
  IF SQLERRM NOT LIKE '%requires one analyzed body term%'
  THEN RAISE; END IF;
 END;
 BEGIN
  PERFORM probe_fast('rank_probe_corpus',repeat('x',100000)||' quantum','quantum',false);
  RAISE EXCEPTION 'strict fast scorer silently accepted an oversized token';
 EXCEPTION WHEN OTHERS THEN
  IF SQLERRM NOT LIKE '%exceeds Tantivy MAX_TOKEN_LEN%'
  THEN RAISE; END IF;
 END;
END $$;
\echo PASS: strict direct term path equals native corpus scores and fails explicitly outside its contract
DO $$
BEGIN
 BEGIN
  PERFORM probe_rank('rank_probe_corpus',repeat('x',100000)||' quantum','quantum',false);
  RAISE EXCEPTION 'main scorer silently accepted an oversized token on the direct path';
 EXCEPTION WHEN OTHERS THEN
  IF SQLERRM NOT LIKE '%exceeds Tantivy MAX_TOKEN_LEN%'
  THEN RAISE; END IF;
 END;
END $$;
\echo PASS: main scorer also rejects oversized tokens on the direct path
SELECT probe_create('rank_probe_empty','[]','english');
DO $$
BEGIN
 IF probe_fast('rank_probe_empty','quantum','quantum',false) IS DISTINCT FROM 0::float8
 THEN RAISE EXCEPTION 'empty corpus policy changed'; END IF;
END $$;
\echo PASS: direct term empty corpus policy

CREATE TEMP TABLE rank_norms AS
 SELECT row_number() OVER ()::bigint AS id,
  repeat('quantum ',frequency) || repeat('filler ',length) AS body
 FROM unnest(ARRAY[0,1,2,7,8,15,16,31,32,63,64,127,128,255,256,511,512,1024]) AS length
 CROSS JOIN generate_series(1,4) AS frequency;
SELECT probe_create('rank_probe_norms',
 (SELECT json_agg(json_build_object('id',id,'text',body))::text FROM rank_norms), 'english');
DO $$
DECLARE mismatch int; actual_hits int; expected_hits int;
BEGIN
 SELECT count(*) INTO expected_hits FROM rank_norms;
 SELECT count(*) INTO actual_hits FROM probe_search('rank_probe_norms','quantum',1000,false);
 IF actual_hits <> expected_hits THEN RAISE EXCEPTION 'norm fixture is incomplete'; END IF;
 SELECT count(*) INTO mismatch FROM rank_norms d
 JOIN probe_search('rank_probe_norms','quantum',1000,false) s USING(id)
 WHERE abs(probe_fast('rank_probe_norms',d.body,'quantum',false) + s.score) > 1e-9;
 IF mismatch <> 0 THEN RAISE EXCEPTION 'native fieldnorm quantization or frequency mismatch'; END IF;
END $$;
\echo PASS: direct term norm quantization boundaries and term frequency match native scoring
