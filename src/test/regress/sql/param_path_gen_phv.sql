\pset format unaligned
\pset null NULL
-- A multi-relation PHV must have one NestLoop outer relation that can supply it.
CREATE SCHEMA param_path_gen_phv;
SET search_path = param_path_gen_phv;
SET query_dop = 1;
SET enable_codegen = off;
CREATE TABLE s1(a int, b int, c int);
CREATE TABLE s2(a int, b int, c int);
CREATE TABLE s3(a int, b int, c int);
CREATE INDEX idx_s1_a ON s1(a);
CREATE INDEX idx_s2_a ON s2(a);
CREATE INDEX idx_s3_a ON s3(a);
INSERT INTO s1 SELECT i, i%10, i%5 FROM generate_series(1,100) i;
INSERT INTO s2 SELECT i, i%10, i%5 FROM generate_series(1,100) i;
INSERT INTO s3 SELECT i, i%10, i%5 FROM generate_series(1,100) i;
ANALYZE s1; ANALYZE s2; ANALYZE s3;

SET sql_beta_feature = 'none';
SELECT 1
FROM s1,
  (SELECT s3.a + hashtext(s2.b::text || 'x') AS aid, s2.c
   FROM s2
   RIGHT JOIN s3 ON (s2.a = s3.a and s2.b = s3.c)
   INNER JOIN s1 tt ON s2.b = tt.a
   WHERE s2.a = s2.c and s2.b = s2.a and tt.c = tt.a
  ) sq
  RIGHT JOIN s2 s2b ON s2b.b = s2b.c
  RIGHT JOIN s3 s3b ON s3b.a > sq.aid
WHERE s2b.c != s3b.b
LIMIT 1;
-- Enabling parameter-path generation must not bypass PHV safety.
SET sql_beta_feature = 'param_path_gen';
EXPLAIN (COSTS OFF)
SELECT 1
FROM s1,
  (SELECT s3.a + hashtext(s2.b::text || 'x') AS aid, s2.c
   FROM s2
   RIGHT JOIN s3 ON (s2.a = s3.a and s2.b = s3.c)
   INNER JOIN s1 tt ON s2.b = tt.a
   WHERE s2.a = s2.c and s2.b = s2.a and tt.c = tt.a
  ) sq
  RIGHT JOIN s2 s2b ON s2b.b = s2b.c
  RIGHT JOIN s3 s3b ON s3b.a > sq.aid
WHERE s2b.c != s3b.b
LIMIT 1;
SELECT 1
FROM s1,
  (SELECT s3.a + hashtext(s2.b::text || 'x') AS aid, s2.c
   FROM s2
   RIGHT JOIN s3 ON (s2.a = s3.a and s2.b = s3.c)
   INNER JOIN s1 tt ON s2.b = tt.a
   WHERE s2.a = s2.c and s2.b = s2.a and tt.c = tt.a
  ) sq
  RIGHT JOIN s2 s2b ON s2b.b = s2b.c
  RIGHT JOIN s3 s3b ON s3b.a > sq.aid
WHERE s2b.c != s3b.b
LIMIT 1;
SET enable_hashjoin = off;
SET enable_mergejoin = off;
SELECT 1
FROM s1,
  (SELECT s3.a + hashtext(s2.b::text || 'x') AS aid, s2.c
   FROM s2
   RIGHT JOIN s3 ON (s2.a = s3.a and s2.b = s3.c)
   INNER JOIN s1 tt ON s2.b = tt.a
   WHERE s2.a = s2.c and s2.b = s2.a and tt.c = tt.a
  ) sq
  RIGHT JOIN s2 s2b ON s2b.b = s2b.c
  RIGHT JOIN s3 s3b ON s3b.a > sq.aid
WHERE s2b.c != s3b.b
LIMIT 1;
RESET enable_hashjoin;
RESET enable_mergejoin;
-- Ordinary parameterized paths remain available.
SELECT 1 FROM s1,
 (SELECT s3.a + hashtext(s2.b::text || 'x') AS aid, s2.c
  FROM s2
  INNER JOIN s3 ON (s2.a = s3.a and s2.b = s3.c)
  INNER JOIN s1 tt ON tt.c = tt.a) sq
  RIGHT JOIN s2 s2b ON s2b.b = s2b.c INNER JOIN s3 s3b ON s3b.a > sq.aid
WHERE s2b.c != s3b.b LIMIT 1;
SELECT o.a, l.a AS matched FROM s1 o LEFT JOIN LATERAL (SELECT i.a FROM s2 i WHERE i.a=o.a AND o.a%2=0 ORDER BY i.a LIMIT 1) l ON true WHERE o.a BETWEEN 1 AND 3 ORDER BY o.a;
-- Keep the NULL extension of a non-strict PHV from an outer join.
SELECT a.a, q.v, p.a AS matched FROM s1 a LEFT JOIN (SELECT b.a, COALESCE(b.b,999) AS v FROM s2 b WHERE b.a%2=0) q ON q.a=a.a LEFT JOIN LATERAL (SELECT c.a FROM s3 c WHERE c.a=q.v+a.a ORDER BY c.a LIMIT 1) p ON true WHERE a.a BETWEEN 1 AND 3 ORDER BY a.a;
DROP TABLE s1, s2, s3;
RESET sql_beta_feature;
RESET enable_codegen;
RESET query_dop;
RESET search_path;
DROP SCHEMA param_path_gen_phv;
\pset null ''
\pset format aligned
