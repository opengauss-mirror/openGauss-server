\pset format unaligned
\pset null NULL
-- Keep multi-relation EC clauses on a parameterized SubqueryScan.
CREATE SCHEMA predpush_multirel_ec;
SET search_path = predpush_multirel_ec;
SET query_dop = 1;
SET enable_force_smp = off;
SET enable_codegen = off;
SET enable_hashjoin = off;
SET enable_mergejoin = off;
SET enable_material = off;
SET join_collapse_limit = 1;
SET from_collapse_limit = 1;
CREATE TABLE t1(a int);
CREATE TABLE t2(a int);
CREATE TABLE ss(v int, b int, c int);
INSERT INTO t1 VALUES (1), (2);
INSERT INTO t2 VALUES (10), (20);
INSERT INTO ss VALUES (11,1,10), (99,1,10), (12,2,10), (21,1,20),
                     (22,2,20), (NULL,1,10), (13,2,10);
CREATE INDEX ss_b ON ss(b);
CREATE INDEX ss_c ON ss(c);
ANALYZE t1;
ANALYZE t2;
ANALYZE ss;
-- The two pairwise predicates are pushed down; the sum must remain a filter.
SET rewrite_rule = 'predpushnormal';
EXPLAIN (COSTS OFF)
SELECT /*+ leading((t1 t2) s1) */ t1.a, t2.a, s1.v
FROM t1 CROSS JOIN t2
JOIN (SELECT v, b, c, count(*) AS n FROM ss GROUP BY v, b, c) s1
  ON s1.b = t1.a AND s1.c = t2.a AND s1.v = t1.a + t2.a
ORDER BY 1, 2, 3;
SELECT /*+ leading((t1 t2) s1) */ t1.a, t2.a, s1.v
FROM t1 CROSS JOIN t2
JOIN (SELECT v, b, c, count(*) AS n FROM ss GROUP BY v, b, c) s1
  ON s1.b = t1.a AND s1.c = t2.a AND s1.v = t1.a + t2.a
ORDER BY 1, 2, 3;
DROP TABLE ss, t1, t2;
RESET rewrite_rule;
RESET from_collapse_limit;
RESET join_collapse_limit;
RESET enable_material;
RESET enable_mergejoin;
RESET enable_hashjoin;
RESET enable_codegen;
RESET enable_force_smp;
RESET query_dop;
RESET search_path;
DROP SCHEMA predpush_multirel_ec;
\pset null ''
\pset format aligned
