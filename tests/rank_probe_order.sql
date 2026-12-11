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
CREATE FUNCTION pgtantivy_am_handler(internal) RETURNS index_am_handler
 PARALLEL SAFE IMMUTABLE STRICT LANGUAGE C
 AS :'probe_library','pgtantivy_am_handler_wrapper';
CREATE FUNCTION pgtantivy_match(text,text) RETURNS bool PARALLEL SAFE IMMUTABLE STRICT LANGUAGE C
 AS :'probe_library','pgtantivy_match_wrapper';
CREATE ACCESS METHOD pgtantivy TYPE INDEX HANDLER pgtantivy_am_handler;
CREATE OPERATOR FAMILY pgtantivy_ops USING pgtantivy;
CREATE OPERATOR @@@ (LEFTARG=text,RIGHTARG=text,PROCEDURE=pgtantivy_match);
CREATE OPERATOR CLASS pgtantivy_ops DEFAULT FOR TYPE text USING pgtantivy FAMILY pgtantivy_ops
 AS OPERATOR 1 @@@ (text,text);
CREATE FUNCTION probe_rank(text,text,text,bool DEFAULT false) RETURNS float8 LANGUAGE C
 AS :'probe_library','pgtantivy_rank_probe_wrapper';
-- Fixture-only operator binds the scalar fallback to THIS test's corpus.
-- This deliberately does not define a general public ranking context API.
CREATE FUNCTION probe_order_distance(text,text) RETURNS float8 LANGUAGE SQL STABLE
 AS $$ SELECT probe_rank('rank_am_fts',$1,$2,false) $$;
CREATE OPERATOR <#> (LEFTARG=text,RIGHTARG=text,PROCEDURE=probe_order_distance);
ALTER OPERATOR FAMILY pgtantivy_ops USING pgtantivy
 ADD OPERATOR 2 <#> (text,text) FOR ORDER BY float_ops;
CREATE TABLE rank_am_docs(id bigint NOT NULL, body text);
INSERT INTO rank_am_docs VALUES
 (1,'quantum quantum computing'),(2,'quantum banana banana banana banana'),
 (3,'quantum quantum computing'),(4,'banana apples'),(5,NULL),
 (6,'quantum'),(7,'quantum quantum'),(8,'quantum computing banana');
CREATE INDEX rank_am_fts ON rank_am_docs USING pgtantivy(body)
 WITH (text_column='body',id_column='id',language='english');
-- Dead high-ranking sidecar entries must not underfill LIMIT.
DELETE FROM rank_am_docs WHERE id IN (6,7);
SET enable_indexscan=off;
SET enable_bitmapscan=off;
CREATE TEMP TABLE rank_reference AS
 SELECT id,body <#> 'quantum' AS rank FROM rank_am_docs WHERE body @@@ 'quantum';
SET enable_indexscan=on;
SET enable_bitmapscan=on;
SET enable_seqscan=off;
EXPLAIN (COSTS OFF)
 SELECT id FROM rank_am_docs WHERE body @@@ 'quantum' ORDER BY body <#> 'quantum' LIMIT 2;
DO $$
DECLARE plan json; actual float8[]; expected float8[]; ids bigint[]; refids bigint[]; n int;
BEGIN
 EXECUTE $q$EXPLAIN (FORMAT JSON) SELECT id FROM rank_am_docs
  WHERE body @@@ 'quantum' ORDER BY body <#> 'quantum' LIMIT 2$q$ INTO plan;
 IF plan::text NOT LIKE '%"Node Type": "Index Scan"%'
    OR plan::text LIKE '%"Node Type": "Sort"%'
 THEN RAISE EXCEPTION 'ranked AM path missing (expected Index Scan without Sort): %',plan; END IF;
 SELECT array_agg(rank ORDER BY rank) INTO expected FROM rank_reference;
 SELECT array_agg(rank) INTO actual FROM
  (SELECT id,body <#> 'quantum' AS rank FROM rank_am_docs
   WHERE body @@@ 'quantum' ORDER BY body <#> 'quantum') s;
 -- Keep the order-sensitive aggregation separate: a second aggregate with
 -- ORDER BY id can make PG presort the aggregate input and destroy rank order.
 SELECT array_agg(id ORDER BY id) INTO ids FROM
  (SELECT id FROM rank_am_docs WHERE body @@@ 'quantum' ORDER BY body <#> 'quantum') s;
 SELECT array_agg(id ORDER BY id) INTO refids FROM rank_reference;
 IF actual IS DISTINCT FROM expected OR ids IS DISTINCT FROM refids
 THEN RAISE EXCEPTION 'ranked AM full scores/order/membership mismatch'; END IF;
 SELECT array_agg(rank) INTO actual FROM
  (SELECT body <#> 'quantum' AS rank FROM rank_am_docs
   WHERE body @@@ 'quantum' ORDER BY body <#> 'quantum' LIMIT 2) s;
 IF actual IS DISTINCT FROM expected[1:2]
 THEN RAISE EXCEPTION 'LIMIT incorrect with dead sidecar entries: % vs %',actual,expected[1:2]; END IF;
 SELECT count(*) INTO n FROM
  (SELECT id FROM rank_am_docs WHERE body @@@ 'quantum' AND body @@@ 'computing'
   ORDER BY body <#> 'quantum') s;
 IF n <> 3 THEN RAISE EXCEPTION 'additional predicate was lost: %',n; END IF;
 EXECUTE $q$EXPLAIN (FORMAT JSON) SELECT id FROM rank_am_docs ORDER BY body <#> 'quantum'$q$ INTO plan;
 IF plan::text LIKE '%"Node Type": "Index Scan"%'
 THEN RAISE EXCEPTION 'order-only scan must fall back: sidecar omits NULL rows'; END IF;
 SELECT count(*) INTO n FROM (SELECT id FROM rank_am_docs ORDER BY body <#> 'quantum') s;
 IF n <> 6 THEN RAISE EXCEPTION 'order-only fallback lost NULL or nonmatch rows: %',n; END IF;
END $$;
\echo PASS: true ordered AM, full scores/membership, dead TIDs, LIMIT, extra predicate and NULL-safe fallback

SET plan_cache_mode=force_generic_plan;
PREPARE rank_params(text,text) AS
 SELECT id,body <#> $2 AS distance FROM rank_am_docs
 WHERE body @@@ $1 ORDER BY body <#> $2 LIMIT 3;
EXECUTE rank_params('quantum','quantum');
EXECUTE rank_params('banana','banana');
DO $$
DECLARE ok bool; n int;
BEGIN
 WITH got AS MATERIALIZED (
  SELECT v.q,s.distance FROM (VALUES ('quantum'::text),('banana'::text)) v(q)
  CROSS JOIN LATERAL (
   SELECT body <#> v.q AS distance FROM rank_am_docs
   WHERE body @@@ v.q ORDER BY body <#> v.q LIMIT 1
  ) s
 )
 SELECT count(*),bool_and(g.distance = (
   SELECT min(probe_order_distance(d.body,g.q)) FROM rank_am_docs d WHERE d.body @@@ g.q
 )) INTO n,ok FROM got g;
 IF n <> 2 OR ok IS DISTINCT FROM true
 THEN RAISE EXCEPTION 'parameterized rescan did not reset candidates or ordering'; END IF;
 SELECT count(*) INTO n FROM (SELECT id FROM rank_am_docs WHERE body @@@ '' ORDER BY body <#> 'quantum') s;
 IF n <> 0 THEN RAISE EXCEPTION 'empty predicate should match nothing'; END IF;
END $$;
\echo PASS: generic parameters, lateral rescans and empty predicate

SET pgtantivy.max_scan_rows=2;
DO $$
BEGIN
 BEGIN
  PERFORM id FROM rank_am_docs WHERE body @@@ 'quantum' ORDER BY body <#> 'quantum' LIMIT 1;
  RAISE EXCEPTION 'expected explicit cap failure before a partial result';
 EXCEPTION WHEN OTHERS THEN
  IF SQLERRM NOT LIKE '%more than pgtantivy.max_scan_rows = 2%'
  THEN RAISE; END IF;
 END;
END $$;
RESET pgtantivy.max_scan_rows;
\echo PASS: explicit candidate bound errors even under LIMIT, no silent truncation

-- Preserve segments so sparse ordering postings start ahead of other candidates.
SET pgtantivy.merge_threshold=0;
INSERT INTO rank_am_docs VALUES
 (20,'quantum ordinary'),(21,'quantum ordinary'),(22,'quantum rareterm');
INSERT INTO rank_am_docs VALUES
 (30,'quantum ordinary'),(31,'quantum ordinary'),(32,'quantum rareterm rareterm');
INSERT INTO rank_am_docs VALUES
 (40,'quantum ordinary'),(41,'quantum ordinary'),(42,'quantum rareterm');
DO $$
DECLARE actual float8[]; expected float8[]; n int; expected_count int;
BEGIN
 SELECT count(*) INTO expected_count FROM rank_am_docs WHERE pgtantivy_match(body,'quantum');
 SELECT array_agg(probe_order_distance(body,'rareterm') ORDER BY probe_order_distance(body,'rareterm'))
 INTO expected FROM rank_am_docs WHERE body @@@ 'quantum';
 SELECT array_agg(distance) INTO actual FROM
  (SELECT body <#> 'rareterm' AS distance FROM rank_am_docs
   WHERE body @@@ 'quantum' ORDER BY body <#> 'rareterm') s;
 IF actual IS DISTINCT FROM expected
 THEN RAISE EXCEPTION 'sparse rank postings skipped or mis-scored candidates: % vs %',actual,expected; END IF;
 SELECT count(*) INTO n FROM
  (SELECT id FROM rank_am_docs WHERE body @@@ 'quantum' ORDER BY body <#> 'absent') s;
 IF n <> expected_count THEN RAISE EXCEPTION 'all-zero ordering dropped candidates: % vs %',n,expected_count; END IF;
END $$;
\echo PASS: sparse ordering postings across multiple commits and all-zero ranking
