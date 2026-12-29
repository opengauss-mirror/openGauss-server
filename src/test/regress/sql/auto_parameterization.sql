set enable_query_parameterization=on;

CREATE TABLE customer_t1
(
c_customer_sk integer,
c_customer_id char(5),
c_first_name char(6),
c_last_name char(8),
Amount integer
);
INSERT INTO customer_t1(c_customer_sk, c_customer_id, c_first_name,Amount) VALUES (3769, 'hello', 'Grace', 1000);
INSERT INTO customer_t1(c_customer_sk, c_customer_id, c_first_name,Amount) VALUES (3869, 'hello', 'Grace', 1000);
DELETE FROM customer_t1 WHERE c_customer_sk = 3869;
drop table customer_t1;

CREATE TABLE customer_t1
(
c_customer_sk integer,
c_customer_id char(5),
c_first_name char(6),
c_last_name char(8),
Amount integer
);
INSERT INTO customer_t1(c_customer_sk, c_customer_id, c_first_name,Amount) VALUES (3769, 'hello', 'Grace', 1000);
INSERT INTO customer_t1(c_customer_sk, c_customer_id, c_first_name,Amount) VALUES (3869, 'hello', 'Grace', 1000);
DELETE FROM customer_t1 WHERE c_customer_sk = 3869;
drop table customer_t1;

set enable_query_parameterization=off;
-- Repeated short INSERTs must refresh the parameters, NULL flags, and defaults.
SET enable_query_parameterization = on;
SET enable_opfusion = on;
SET plan_cache_mode = force_generic_plan;
SET enable_opfusion_reuse = off;
SET client_min_messages = warning;
\pset format unaligned
\pset tuples_only on
\pset null '<NULL>'
CREATE TABLE ap_short_insert (k integer, payload text,
    marker integer DEFAULT 7, note text);
INSERT INTO ap_short_insert (payload, k) VALUES ('first', 1);
INSERT INTO ap_short_insert (payload, k) VALUES ('second', 2);
INSERT INTO ap_short_insert (payload, k) VALUES ('third', 3);
SELECT count(*) = 1 AND bool_and(is_bypass AND param_nums = 2) AS cached_fusion
FROM query_parameterization_views()
WHERE query_type = 'INSERT' AND parameterized_query LIKE '%ap_short_insert%';
INSERT INTO ap_short_insert (payload, k) VALUES (NULL, 4);
INSERT INTO ap_short_insert (payload, k) VALUES (NULL, 5);
SELECT k, payload, marker, note FROM ap_short_insert ORDER BY k;

-- DDL invalidates the cached INSERT and subsequent executions see the new default.
ALTER TABLE ap_short_insert ALTER COLUMN marker SET DEFAULT 9;
SELECT count(*) = 0 AS cache_invalidated
FROM query_parameterization_views()
WHERE query_type = 'INSERT' AND parameterized_query LIKE '%ap_short_insert%';
INSERT INTO ap_short_insert (payload, k) VALUES ('fourth', 6);
INSERT INTO ap_short_insert (payload, k) VALUES ('fifth', 7);
SELECT k, payload, marker, note FROM ap_short_insert WHERE k >= 6 ORDER BY k;

-- Fractional BIGINT inputs force fallback after the boolean expressions have been analyzed.
CREATE TABLE ap_insert_fallback (k bigint, flag boolean);
INSERT INTO ap_insert_fallback VALUES (1.2, (1 = 1) AND (2 = 2));
INSERT INTO ap_insert_fallback VALUES (2.2, 'true' AND (NOT 'true'));
INSERT INTO ap_insert_fallback VALUES (3.2, (2 = 2) IS TRUE);
SELECT k, flag FROM ap_insert_fallback ORDER BY k;
DROP TABLE ap_insert_fallback;

-- Reject an out-of-range SMALLINT parameter without mutating the original BETWEEN.
CREATE TABLE ap_short_smallint (k smallint PRIMARY KEY, payload text);
INSERT INTO ap_short_smallint (k, payload) VALUES (1, 'keep'), (2, 'remove'), (3, 'remove');
DELETE FROM ap_short_smallint WHERE k BETWEEN 32768 AND 32769;
SELECT count(*) FROM ap_short_smallint;
DELETE FROM ap_short_smallint WHERE k BETWEEN 3 AND 3;
DELETE FROM ap_short_smallint WHERE k BETWEEN 32768 AND 32769;
DELETE FROM ap_short_smallint WHERE k = 2;
SELECT k, payload FROM ap_short_smallint ORDER BY k;

-- A BETWEEN rewrite can share the expression containing an integer literal.
CREATE TABLE ap_shared_between (k integer);
INSERT INTO ap_shared_between VALUES (1), (2), (3), (4);
DELETE FROM ap_shared_between WHERE (k + 1) BETWEEN 3 AND 4;
SELECT k FROM ap_shared_between ORDER BY k;
DROP TABLE ap_shared_between;

-- After an error, the next transaction must bind its own values.
\set VERBOSITY terse
BEGIN;
INSERT INTO ap_short_smallint (payload, k) VALUES ('rolled back', -32768);
INSERT INTO ap_short_smallint (payload, k) VALUES ('too large', 32768);
ROLLBACK;
INSERT INTO ap_short_smallint (payload, k) VALUES ('boundary', 32767);
SELECT k, payload FROM ap_short_smallint ORDER BY k;

-- Nested VALUES lists accept 64 parameters and fall back on the 65th.
CREATE TABLE ap_list_limit (k integer);
SELECT 'INSERT INTO ap_list_limit VALUES ' || repeat('(0),', 63) AS ap_rows \gset
:ap_rows (1);
:ap_rows (2);
:ap_rows (3), (4);
SELECT count(*) = 193 AND sum(k) = 10 AS all_rows_inserted FROM ap_list_limit;
SELECT count(*) = 1 AND min(param_nums) = 64 AS cached_64_only
FROM query_parameterization_views()
WHERE query_type = 'INSERT' AND parameterized_query LIKE 'INSERT INTO ap_list_limit %';

-- Collect a literal and recurse into its sibling expression in the same list.
SELECT k FROM ap_list_limit WHERE k IN (1, k + 1);
SELECT k FROM ap_list_limit WHERE k IN (2, k + 2);
SELECT count(*) = 1 AND min(param_nums) = 2 AS cached_mixed_list
FROM query_parameterization_views()
WHERE query_type = 'SELECT' AND parameterized_query LIKE 'SELECT k FROM ap_list_limit %';
DROP TABLE ap_list_limit;

-- An out-of-range literal on a cache hit must fall back to the original comparison.
SELECT k FROM ap_short_smallint WHERE k = 32767;
SELECT k FROM ap_short_smallint WHERE k = 32768;
SELECT k FROM ap_short_smallint WHERE k = 1;
SELECT count(*) = 1 AND min(param_nums) = 1 AS cached_smallint_select
FROM query_parameterization_views()
WHERE query_type = 'SELECT' AND parameterized_query LIKE 'SELECT k FROM ap_short_smallint %';

-- Bind repeated text and date literals, including a NULL.
CREATE TABLE ap_short_type_bind (id integer, left_text text, right_text text, start_day date, end_day date);
INSERT INTO ap_short_type_bind VALUES (1, 'first', 'second', '2000-01-01', '2000-01-02');
INSERT INTO ap_short_type_bind VALUES (2, NULL, 'third', '2000-01-03', '2000-01-04');
INSERT INTO ap_short_type_bind VALUES (3, 'fourth', 'fifth', '2000-01-05', '2000-01-06');
SELECT id, left_text, right_text, to_char(start_day, 'YYYY-MM-DD'), to_char(end_day, 'YYYY-MM-DD')
FROM ap_short_type_bind ORDER BY id;
DROP TABLE ap_short_type_bind;

-- Evaluate a parameter whose assignment cast produces an expression.
CREATE TABLE ap_short_cast_bind (id smallint, payload text);
INSERT INTO ap_short_cast_bind VALUES (-32768, 'low');
INSERT INTO ap_short_cast_bind VALUES (32767, 'high');
SELECT count(*) = 1 AND bool_and(param_nums = 2)
FROM query_parameterization_views()
WHERE query_type = 'INSERT' AND parameterized_query LIKE '%ap_short_cast_bind%';
SELECT id, payload FROM ap_short_cast_bind ORDER BY id;
DROP TABLE ap_short_cast_bind;

-- Reuse UPDATE and DELETE literals without skipping their normal type conversion.
CREATE TABLE ap_ud_const (id integer PRIMARY KEY, k smallint, label text);
INSERT INTO ap_ud_const VALUES (1, 10, 'a'), (2, 20, 'b'), (3, 30, 'c'), (4, 40, 'd'), (5, 50, 'e');
UPDATE ap_ud_const SET k = 101, label = 'aa' WHERE id = 1;
UPDATE ap_ud_const SET k = 102, label = 'bb' WHERE id = 2;
SELECT count(*) = 1 AND min(param_nums) = 3 AS cached_update
FROM query_parameterization_views()
WHERE query_type = 'UPDATE' AND parameterized_query LIKE 'UPDATE ap_ud_const %';
BEGIN;
UPDATE ap_ud_const SET k = 103, label = 'retry' WHERE id = 3;
UPDATE ap_ud_const SET k = 32768, label = 'overflow' WHERE id = 3;
ROLLBACK;
DELETE FROM ap_ud_const WHERE label = 'd';
DELETE FROM ap_ud_const WHERE label = 'e';
SELECT count(*) = 1 AND min(param_nums) = 1 AS cached_delete
FROM query_parameterization_views()
WHERE query_type = 'DELETE' AND parameterized_query LIKE 'DELETE FROM ap_ud_const %';
SELECT id, k, label FROM ap_ud_const ORDER BY id;
DROP TABLE ap_ud_const;

-- Reuse SELECT literals in predicates and target expressions, including on a cache hit.
CREATE TABLE ap_select_const (id integer PRIMARY KEY, k smallint, label text COLLATE "C");
INSERT INTO ap_select_const VALUES (1, 10, 'one'), (2, 20, 'two'), (3, 32767, 'three');
SELECT k, label FROM ap_select_const WHERE id = 1 AND label = 'one';
SELECT k, label FROM ap_select_const WHERE id = 2 AND label = 'two';
SELECT count(*) = 1 AND min(param_nums) = 2 AS cached_select_predicate
FROM query_parameterization_views()
WHERE query_type = 'SELECT' AND parameterized_query LIKE 'SELECT k, label FROM ap_select_const WHERE id = %';
SELECT k + 100 AS n FROM ap_select_const WHERE id = 1;
SELECT k + 200 AS n FROM ap_select_const WHERE id = 2;
SELECT count(*) = 1 AND min(param_nums) = 2 AS cached_select_expression
FROM query_parameterization_views()
WHERE query_type = 'SELECT' AND parameterized_query LIKE 'SELECT k + % AS n FROM ap_select_const WHERE id = %';
DROP TABLE ap_select_const;

-- Reuse same-type BIGINT and NUMERIC constants while enforcing the column scale.
CREATE TABLE ap_matching_const (id bigint, amount numeric(6, 2));
INSERT INTO ap_matching_const VALUES (2147483648, 12.345);
INSERT INTO ap_matching_const VALUES (9223372036854775807, 67.891);
SELECT count(*) = 1 AND min(param_nums) = 2 AS cached_matching_insert
FROM query_parameterization_views()
WHERE query_type = 'INSERT' AND parameterized_query LIKE 'INSERT INTO ap_matching_const %';
SELECT id, amount FROM ap_matching_const ORDER BY id;
DROP TABLE ap_matching_const;

-- Reuse InsertFusion with alternating constant-only and expression target lists.
SET enable_query_parameterization = off;
SET enable_opfusion_reuse = on;
CREATE SEQUENCE ap_short_fusion_seq START 100;
CREATE TABLE ap_short_fusion (id integer, generated bigint DEFAULT nextval('ap_short_fusion_seq'), payload integer);
BEGIN;
INSERT INTO ap_short_fusion VALUES (1, 10, 11);
INSERT INTO ap_short_fusion (id, payload) VALUES (2, 22);
INSERT INTO ap_short_fusion VALUES (3, 30, 33);
INSERT INTO ap_short_fusion (id, payload) VALUES (4, 44);
COMMIT;
SELECT id, generated, payload FROM ap_short_fusion ORDER BY id;
DROP TABLE ap_short_fusion;
DROP SEQUENCE ap_short_fusion_seq;
SET enable_opfusion_reuse = off;
SET enable_query_parameterization = on;

-- Cache 511- and 512-byte keys, but execute a 513-byte statement without parameterization.
-- The first statement is 512 bytes before its two-digit literal becomes '?'.
CREATE TABLE ap_key_limit (a integer, b integer);
SELECT format(stmt, repeat('x', 511 - octet_length(format(stmt, '', 'a', '?') || ';')), 'a', '11') AS ap_key_511,
       format(stmt, repeat('x', 512 - octet_length(format(stmt, '', 'b', '?') || ';')), 'b', '2') AS ap_key_512,
       format(stmt, repeat('x', 513 - octet_length(format(stmt, '', 'a', '?') || ';')), 'a', '3') AS ap_key_513
FROM (VALUES ('INSERT INTO ap_key_limit /*%s*/ (%s) VALUES (%s)')) AS q(stmt) \gset
:ap_key_511;
:ap_key_512;
:ap_key_513;
SELECT count(*) = 2 AND min(octet_length(parameterized_query)) = 511
       AND max(octet_length(parameterized_query)) = 512 AS cached_key_limit
FROM query_parameterization_views()
WHERE query_type = 'INSERT' AND parameterized_query LIKE 'INSERT INTO ap_key_limit %';
SELECT a, b FROM ap_key_limit ORDER BY a NULLS LAST;
DROP TABLE ap_key_limit;

-- The target columns differ beyond byte 100. Also run on a server started with
-- track_activity_query_size = 100 to verify the activity display limit cannot alias the keys.
CREATE TABLE ap_key_display (a integer, b integer);
SELECT format(stmt, repeat('x', 100), 'a', '1') AS ap_key_left,
       format(stmt, repeat('x', 100), 'b', '2') AS ap_key_right
FROM (VALUES ('INSERT INTO ap_key_display /*%s*/ (%s) VALUES (%s)')) AS q(stmt) \gset
:ap_key_left;
:ap_key_right;
SELECT count(DISTINCT parameterized_query) = 2 AS distinct_cached_keys
FROM query_parameterization_views()
WHERE query_type = 'INSERT' AND parameterized_query LIKE 'INSERT INTO ap_key_display %';
SELECT a, b FROM ap_key_display ORDER BY a NULLS LAST;
DROP TABLE ap_key_display;

-- Reuse a normal cached plan through the Portal and check the serial default.
SET enable_opfusion = off;
CREATE TABLE ap_short_serial (id serial, payload varchar(12), marker integer DEFAULT 4);
INSERT INTO ap_short_serial (payload) VALUES ('first');
INSERT INTO ap_short_serial (payload) VALUES ('second');
SELECT count(*) = 1 AND bool_and(NOT is_bypass AND param_nums = 1) AS cached_portal
FROM query_parameterization_views()
WHERE query_type = 'INSERT' AND parameterized_query LIKE '%ap_short_serial%';
SELECT id, payload, marker FROM ap_short_serial ORDER BY id;
DROP TABLE ap_short_serial;
DROP TABLE ap_short_smallint;
DROP TABLE ap_short_insert;
RESET plan_cache_mode;
RESET enable_opfusion_reuse;
RESET enable_opfusion;
RESET enable_query_parameterization;
RESET client_min_messages;
