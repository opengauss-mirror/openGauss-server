CREATE SCHEMA stream_noblock_test;

DROP TABLE IF EXISTS stream_noblock_perf_fact;
DROP TABLE IF EXISTS stream_noblock_perf_reference;
CREATE TABLE stream_noblock_perf_fact (
    id         bigint,
    org_id     int,
    route_key  int,
    amount     numeric(18, 2)
);

INSERT INTO stream_noblock_perf_fact
SELECT g,
       (g % 5000)::int,
       (g % 97)::int,
       ((g % 100000) / 100.0)::numeric(18, 2)
FROM generate_series(1, 1000) AS g;

ANALYZE stream_noblock_perf_fact;

SET query_dop = 3;
SET enable_force_smp = on;
SET work_mem = '1GB';

\set stream_query 'SELECT count(*) FROM (SELECT org_id, amount FROM stream_noblock_perf_fact WHERE route_key <> 5 OFFSET 0) gathered_rows'

EXPLAIN (COSTS OFF) :stream_query;

SET enable_stream_noblock_memcopy = off;
CREATE TEMP TABLE stream_noblock_perf_reference AS :stream_query;

SET enable_stream_noblock_memcopy = on;
SET stream_noblock_memcopy_buffer_size = 128;
SELECT CASE
           WHEN (SELECT count FROM stream_noblock_perf_reference) = (:stream_query)
           THEN 'PASS'
           ELSE 'FAIL'
       END AS correctness;

SET enable_stream_noblock_memcopy = off;
:stream_query;
SET enable_stream_noblock_memcopy = on;
SET stream_noblock_memcopy_buffer_size = 1024;
:stream_query;
SET stream_noblock_memcopy_buffer_size = 64;
:stream_query;

set enable_force_smp = off;
EXPLAIN (COSTS OFF) :stream_query;

set query_dop = 1;
EXPLAIN (COSTS OFF) :stream_query;

DROP TABLE stream_noblock_perf_fact;
DROP TABLE stream_noblock_perf_reference;

DROP TABLE IF EXISTS stream_noblock_func_fact;
CREATE TABLE stream_noblock_func_fact (id int, k int, v int);
INSERT INTO stream_noblock_func_fact
SELECT g, g % 100,
       CASE WHEN g % 10 = 0 THEN NULL ELSE g % 1000 END
FROM generate_series(1, 1000) g;
ANALYZE stream_noblock_func_fact;
SET query_dop = 2;
SET enable_force_smp = on;
SET stream_noblock_memcopy_buffer_size = 128;

SET enable_stream_noblock_memcopy = off;
CREATE TEMP TABLE func_ref AS
SELECT k, v FROM (
    SELECT k, v FROM stream_noblock_func_fact OFFSET 0
) gathered_rows;

SET enable_stream_noblock_memcopy = on;
CREATE TEMP TABLE func_on_128 AS
SELECT k, v FROM (
    SELECT k, v FROM stream_noblock_func_fact OFFSET 0
) gathered_rows;

SELECT count(*) AS difference_rows FROM (
    (SELECT * FROM func_ref EXCEPT ALL SELECT * FROM func_on_128)
    UNION ALL
    (SELECT * FROM func_on_128 EXCEPT ALL SELECT * FROM func_ref)
) differences;
SELECT count(*), count(v), sum(v) FROM func_ref;
SELECT count(*), count(v), sum(v) FROM func_on_128;

SET stream_noblock_memcopy_buffer_size = 1024;
CREATE TEMP TABLE func_on_1024 AS
SELECT k, v FROM (
    SELECT k, v FROM stream_noblock_func_fact OFFSET 0
) gathered_rows;

SET stream_noblock_memcopy_buffer_size = 8192;
CREATE TEMP TABLE func_on_8192 AS
SELECT k, v FROM (
    SELECT k, v FROM stream_noblock_func_fact OFFSET 0
) gathered_rows;

SELECT count(*) AS difference_rows FROM (
    (SELECT * FROM func_ref EXCEPT ALL SELECT * FROM func_on_1024)
    UNION ALL
    (SELECT * FROM func_on_1024 EXCEPT ALL SELECT * FROM func_ref)
) differences;
SELECT count(*) AS difference_rows FROM (
    (SELECT * FROM func_ref EXCEPT ALL SELECT * FROM func_on_8192)
    UNION ALL
    (SELECT * FROM func_on_8192 EXCEPT ALL SELECT * FROM func_ref)
) differences;

SET stream_noblock_memcopy_buffer_size = 128;
SELECT count(*) FROM (
    SELECT id, k, v FROM stream_noblock_func_fact
    WHERE id < 0 OFFSET 0
) gathered_rows;
SELECT count(*) FROM (
    SELECT id, k, v FROM stream_noblock_func_fact
    WHERE id = 1 OFFSET 0
) gathered_rows;
SELECT count(*) FROM (
    SELECT id, k, v FROM stream_noblock_func_fact
    WHERE id <= 10 OFFSET 0
) gathered_rows;

SELECT count(*) AS one_content_difference FROM (
    (SELECT id, k, v FROM (
        SELECT id, k, v FROM stream_noblock_func_fact
        WHERE id = 1 OFFSET 0
     ) gathered_rows
     EXCEPT ALL
     SELECT g, g % 100,
            CASE WHEN g % 10 = 0 THEN NULL ELSE g % 1000 END
     FROM generate_series(1, 1) g)
    UNION ALL
    (SELECT g, g % 100,
            CASE WHEN g % 10 = 0 THEN NULL ELSE g % 1000 END
     FROM generate_series(1, 1) g
     EXCEPT ALL
     SELECT id, k, v FROM (
        SELECT id, k, v FROM stream_noblock_func_fact
        WHERE id = 1 OFFSET 0
     ) gathered_rows)
) differences;

SELECT count(*) AS ten_content_difference FROM (
    (SELECT id, k, v FROM (
        SELECT id, k, v FROM stream_noblock_func_fact
        WHERE id <= 10 OFFSET 0
     ) gathered_rows
     EXCEPT ALL
     SELECT g, g % 100,
            CASE WHEN g % 10 = 0 THEN NULL ELSE g % 1000 END
     FROM generate_series(1, 10) g)
    UNION ALL
    (SELECT g, g % 100,
            CASE WHEN g % 10 = 0 THEN NULL ELSE g % 1000 END
     FROM generate_series(1, 10) g
     EXCEPT ALL
     SELECT id, k, v FROM (
        SELECT id, k, v FROM stream_noblock_func_fact
        WHERE id <= 10 OFFSET 0
     ) gathered_rows)
) differences;

SELECT count(*) FROM (
    SELECT id, k, v FROM (
        SELECT id, k, v FROM stream_noblock_func_fact OFFSET 0
    ) gathered_rows
    LIMIT 10
) limited_rows;

SELECT 1;

CREATE TABLE test1 (t1 int, t2 int);
CREATE TABLE test2 (t2 int, t3 int);
INSERT INTO test1 SELECT g, g FROM generate_series(1, 600) g;
INSERT INTO test2 SELECT g, g * 2 FROM generate_series(1, 600) g;
ANALYZE test1;
ANALYZE test2;

SET query_dop = 4;
SET enable_force_smp = on;
SET work_mem = '1GB';
SET stream_noblock_memcopy_buffer_size = 1024;

SET enable_stream_noblock_memcopy = off;
EXPLAIN (COSTS OFF) SELECT count(*) FROM test1, test2 WHERE test1.t2 = test2.t2;
SELECT count(*) FROM test1, test2 WHERE test1.t2 = test2.t2;

SET enable_stream_noblock_memcopy = on;
EXPLAIN (COSTS OFF) SELECT count(*) FROM test1, test2 WHERE test1.t2 = test2.t2;
SELECT count(*) FROM test1, test2 WHERE test1.t2 = test2.t2;

SET enable_stream_noblock_memcopy = off;
EXPLAIN (COSTS OFF)
SELECT t1 FROM test1, test2 WHERE test1.t2 = test2.t2;

SET enable_stream_noblock_memcopy = on;
EXPLAIN (COSTS OFF)
SELECT t1 FROM test1, test2 WHERE test1.t2 = test2.t2;

DROP TABLE test1;
DROP TABLE test2;

DROP SCHEMA stream_noblock_test CASCADE;

SHOW enable_stream_noblock_memcopy;
SHOW stream_noblock_memcopy_buffer_size;
SET enable_stream_noblock_memcopy = on;
SHOW enable_stream_noblock_memcopy;
SET enable_stream_noblock_memcopy = off;
SHOW enable_stream_noblock_memcopy;
SET stream_noblock_memcopy_buffer_size = 128;
SHOW stream_noblock_memcopy_buffer_size;
SET stream_noblock_memcopy_buffer_size = 8192;
SHOW stream_noblock_memcopy_buffer_size;
SET enable_stream_noblock_memcopy = 'invalid_bool';
SHOW enable_stream_noblock_memcopy;
SET stream_noblock_memcopy_buffer_size = 63;
SHOW stream_noblock_memcopy_buffer_size;
SET stream_noblock_memcopy_buffer_size = 16384;
SHOW stream_noblock_memcopy_buffer_size;
SET stream_noblock_memcopy_buffer_size = 129;
SHOW stream_noblock_memcopy_buffer_size;
SET stream_noblock_memcopy_buffer_size = 'abc';
RESET enable_stream_noblock_memcopy;
SHOW enable_stream_noblock_memcopy;
RESET stream_noblock_memcopy_buffer_size;
SHOW stream_noblock_memcopy_buffer_size;
SET enable_stream_noblock_memcopy = off;
SET stream_noblock_memcopy_buffer_size = 1024;
BEGIN;
SET enable_stream_noblock_memcopy = on;
SET stream_noblock_memcopy_buffer_size = 128;
SHOW enable_stream_noblock_memcopy;
SHOW stream_noblock_memcopy_buffer_size;
ROLLBACK;
SHOW enable_stream_noblock_memcopy;
SHOW stream_noblock_memcopy_buffer_size;
