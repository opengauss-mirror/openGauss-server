
SET enable_seqscan to false;

-- test search for "not equals"

CREATE TABLE test_ne (
   a  TIMESTAMP,
   b  NUMERIC
);
CREATE INDEX test_ne_idx ON test_ne USING gist (a, b);

INSERT INTO test_ne SELECT '2009-01-01', 10.7 FROM generate_series(1,1000);
INSERT INTO test_ne VALUES('2007-02-03', -91.3);
INSERT INTO test_ne VALUES('2011-09-01', 43.7);
INSERT INTO test_ne SELECT '2009-01-01', 10.7 FROM generate_series(1,1000);

EXPLAIN (COSTS OFF) SELECT * FROM test_ne WHERE a <> '2009-01-01' AND b <> 10.7;

SELECT * FROM test_ne WHERE a <> '2009-01-01' AND b <> 10.7;

-- Test a multicolumn GiST search with both equality and inequality.
CREATE TABLE zoo (cage INTEGER, animal TEXT);
CREATE INDEX zoo_idx ON zoo USING gist (cage, animal);
INSERT INTO zoo VALUES (123, 'zebra'), (123, 'zebra'), (123, 'lion'), (124, 'lion');
SET enable_seqscan = on;
SELECT * FROM zoo WHERE cage = 123 AND animal <> 'zebra' ORDER BY cage, animal;
SET enable_seqscan = off;
EXPLAIN (COSTS OFF)
SELECT * FROM zoo WHERE cage = 123 AND animal <> 'zebra' ORDER BY cage, animal;
SELECT * FROM zoo WHERE cage = 123 AND animal <> 'zebra' ORDER BY cage, animal;

-- Exclusion constraints are not supported by openGauss.
CREATE TABLE zoo_exclude (
   cage INTEGER,
   animal TEXT,
   EXCLUDE USING gist (cage WITH =, animal WITH <>)
);
