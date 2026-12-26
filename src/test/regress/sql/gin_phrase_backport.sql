-- Positional truth and complete result-set agreement across seqscan, GIN and GiST.
-- Keep this separate from parallel_schedule until the phrase backport is enabled.
BEGIN;
CREATE TEMP TABLE gin_phrase_docs (id integer, v tsvector);
INSERT INTO gin_phrase_docs VALUES
 (1, $$'elastic':1 'search':2$$::tsvector),
 (2, $$'elastic':2 'search':1$$::tsvector),
 (3, $$'elastic':1 'search':3$$::tsvector),
 (4, $$'elastic':1,2 'search':3$$::tsvector),
 (5, $$'elastic':1A$$::tsvector),
 (6, $$'elastic':1D$$::tsvector),
 (7, $$'search':2$$::tsvector),
 (8, $$'other':1$$::tsvector),
 (9, $$'elastic' 'search'$$::tsvector),
 (10, $$'elastic':1A 'search':2D$$::tsvector),
 (11, $$'elastic':1D 'search':2A$$::tsvector),
 (12, $$'elastic':1 'other':2 'search':3$$::tsvector),
 (13, $$'elastic':1,5 'search':2,6$$::tsvector),
 (14, ''::tsvector),
 (15, NULL);

-- Each branch is a constant query, so the index phases can use index quals.
CREATE TEMP VIEW gin_phrase_results AS
 SELECT 'and_terms'::text AS label, ARRAY(SELECT id FROM gin_phrase_docs
  WHERE v @@ to_tsquery('simple', 'elastic & search') ORDER BY id) AS ids
 UNION ALL
 SELECT 'or_terms', ARRAY(SELECT id FROM gin_phrase_docs
  WHERE v @@ to_tsquery('simple', 'elastic | search') ORDER BY id)
 UNION ALL
 SELECT 'adjacent', ARRAY(SELECT id FROM gin_phrase_docs
  WHERE v @@ to_tsquery('simple', 'elastic <-> search') ORDER BY id)
 UNION ALL
 SELECT 'gap_two', ARRAY(SELECT id FROM gin_phrase_docs
  WHERE v @@ to_tsquery('simple', 'elastic <2> search') ORDER BY id)
 UNION ALL
 SELECT 'same_position', ARRAY(SELECT id FROM gin_phrase_docs
  WHERE v @@ to_tsquery('simple', 'elastic <0> elastic') ORDER BY id)
 UNION ALL
 SELECT 'repeated', ARRAY(SELECT id FROM gin_phrase_docs
  WHERE v @@ to_tsquery('simple', 'elastic <-> elastic') ORDER BY id)
 UNION ALL
 SELECT 'prefix_phrase', ARRAY(SELECT id FROM gin_phrase_docs
  WHERE v @@ to_tsquery('simple', 'elas:* <-> search') ORDER BY id)
 UNION ALL
 SELECT 'phrase_or_term', ARRAY(SELECT id FROM gin_phrase_docs
  WHERE v @@ to_tsquery('simple', '(elastic <-> search) | other') ORDER BY id)
 UNION ALL
 SELECT 'negated_phrase', ARRAY(SELECT id FROM gin_phrase_docs
  WHERE v @@ to_tsquery('simple', '!(elastic <-> search)') ORDER BY id)
 UNION ALL
 SELECT 'negated_left', ARRAY(SELECT id FROM gin_phrase_docs
  WHERE v @@ to_tsquery('simple', '(!elastic) <-> search') ORDER BY id)
 UNION ALL
 SELECT 'negated_right', ARRAY(SELECT id FROM gin_phrase_docs
  WHERE v @@ to_tsquery('simple', 'elastic <-> (!search)') ORDER BY id)
 UNION ALL
 SELECT 'negated_both', ARRAY(SELECT id FROM gin_phrase_docs
  WHERE v @@ to_tsquery('simple', '(!elastic) <-> (!search)') ORDER BY id)
 UNION ALL
 SELECT 'weighted', ARRAY(SELECT id FROM gin_phrase_docs
  WHERE v @@ to_tsquery('simple', 'elastic:A') ORDER BY id)
 UNION ALL
 SELECT 'negated_weighted', ARRAY(SELECT id FROM gin_phrase_docs
  WHERE v @@ to_tsquery('simple', '!elastic:A') ORDER BY id)
 UNION ALL
 SELECT 'weighted_phrase', ARRAY(SELECT id FROM gin_phrase_docs
  WHERE v @@ to_tsquery('simple', 'elastic:A <-> search') ORDER BY id)
 UNION ALL
 SELECT 'negated_weighted_phrase', ARRAY(SELECT id FROM gin_phrase_docs
  WHERE v @@ to_tsquery('simple', '!(elastic:A <-> search)') ORDER BY id)
 UNION ALL
 SELECT 'negated_prefix', ARRAY(SELECT id FROM gin_phrase_docs
  WHERE v @@ to_tsquery('simple', '!elas:*') ORDER BY id)
 UNION ALL
 SELECT 'phrase_disjunction', ARRAY(SELECT id FROM gin_phrase_docs
  WHERE v @@ to_tsquery('simple', 'elastic <-> (search | other)') ORDER BY id)
 UNION ALL
 SELECT 'nested_phrase', ARRAY(SELECT id FROM gin_phrase_docs
  WHERE v @@ to_tsquery('simple', 'elastic <-> (other <-> search)') ORDER BY id);

-- These are independent expected IDs, not only agreement with the executor.
SELECT ids = ARRAY[1,4,10,11,13] AS adjacent_order_correct
 FROM gin_phrase_results WHERE label = 'adjacent';
SELECT ids = ARRAY[3,4,12] AS distance_correct
 FROM gin_phrase_results WHERE label = 'gap_two';
SELECT ids = ARRAY[4] AS repeated_positions_correct
 FROM gin_phrase_results WHERE label = 'repeated';
SELECT NOT (v @@ to_tsquery('simple', 'elastic:A')) AS negated_weight_is_true
 FROM gin_phrase_docs WHERE id = 6;
SELECT NOT (v @@ to_tsquery('simple', 'elastic <-> search')) AS stripped_has_no_phrase
 FROM gin_phrase_docs WHERE id = 9;

-- No index exists while capturing the complete sequential truth.
CREATE TEMP TABLE gin_phrase_expected AS SELECT * FROM gin_phrase_results;
CREATE INDEX gin_phrase_idx ON gin_phrase_docs USING gin(v);
ANALYZE gin_phrase_docs;
SET LOCAL enable_seqscan = off;
SET LOCAL enable_indexscan = on;
SET LOCAL enable_bitmapscan = on;
EXPLAIN (COSTS OFF) SELECT id FROM gin_phrase_docs
 WHERE v @@ to_tsquery('simple', 'elastic <-> search');
SELECT count(*) AS gin_result_set_mismatches FROM
 ((SELECT * FROM gin_phrase_results EXCEPT SELECT * FROM gin_phrase_expected)
 UNION ALL
 (SELECT * FROM gin_phrase_expected EXCEPT SELECT * FROM gin_phrase_results)) AS delta;

DROP INDEX gin_phrase_idx;
CREATE INDEX gist_phrase_idx ON gin_phrase_docs USING gist(v);
ANALYZE gin_phrase_docs;
EXPLAIN (COSTS OFF) SELECT id FROM gin_phrase_docs
 WHERE v @@ to_tsquery('simple', 'elastic <-> search');
SELECT count(*) AS gist_result_set_mismatches FROM
 ((SELECT * FROM gin_phrase_results EXCEPT SELECT * FROM gin_phrase_expected)
 UNION ALL
 (SELECT * FROM gin_phrase_expected EXCEPT SELECT * FROM gin_phrase_results)) AS delta;
ROLLBACK;
