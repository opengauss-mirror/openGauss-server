\set ON_ERROR_STOP on
\set QUIET 1
\pset format unaligned
\pset tuples_only on
SET client_min_messages = warning;
-- Run only in a disposable regression database.
DROP EXTENSION IF EXISTS pg_stat_statements CASCADE;
CREATE EXTENSION pg_stat_statements VERSION '1.1';
SELECT 'pg_stat_statements.baseline' AS test, extversion = '1.1' AS passed
FROM pg_extension WHERE extname = 'pg_stat_statements';
ALTER EXTENSION pg_stat_statements UPDATE TO '1.11';
SELECT 'pg_stat_statements.upgraded' AS test, extversion = '1.11' AS passed
FROM pg_extension WHERE extname = 'pg_stat_statements';
SET pg_stat_statements.track = 'all';
SET pg_stat_statements.track_planning = on;
SELECT 'pgss.columns' AS test, count(*) = 49 AS passed
FROM pg_attribute WHERE attrelid = 'pg_stat_statements'::regclass AND attnum > 0 AND NOT attisdropped;
SELECT 'pgss.reset' AS test, pg_stat_statements_reset() IS NOT NULL AS passed;
CREATE TABLE og_upgrade_pgss(id integer, payload text) WITH (storage_type=astore);
INSERT INTO og_upgrade_pgss SELECT i, repeat('x', 30) FROM generate_series(1, 100) i;
INSERT INTO og_upgrade_pgss SELECT i, repeat('x', 30) FROM generate_series(1, 100) i;
SELECT 'pgss.normalization' AS test,
       count(*) = 1 AND bool_and(calls = 2 AND rows = 200 AND toplevel AND queryid <> 0) AS passed
FROM pg_stat_statements WHERE query LIKE 'INSERT INTO og_upgrade_pgss%';
SELECT 'pgss.planning' AS test,
       count(*) = 1 AND bool_and(plans = 2 AND total_plan_time > 0 AND total_exec_time > 0) AS passed
FROM pg_stat_statements WHERE query LIKE 'INSERT INTO og_upgrade_pgss%';
SELECT 'pgss.resources' AS test,
       count(*) = 1 AND bool_and(shared_blks_hit > 0 AND wal_records > 0 AND wal_bytes > 0) AS passed
FROM pg_stat_statements WHERE query LIKE 'INSERT INTO og_upgrade_pgss%';
SELECT 'pgss.unsupported_jit' AS test,
       count(*) = 1 AND bool_and(jit_functions IS NULL AND jit_generation_time IS NULL AND jit_deform_time IS NULL) AS passed
FROM pg_stat_statements WHERE query LIKE 'INSERT INTO og_upgrade_pgss%';
CREATE TEMP TABLE og_upgrade_pgss_snapshot AS
SELECT queryid, calls, total_exec_time FROM pg_stat_statements WHERE query LIKE 'INSERT INTO og_upgrade_pgss%';
SELECT 'pgss.minmax_reset' AS test, pg_stat_statements_reset(0, 0, queryid, true) IS NOT NULL AS passed
FROM og_upgrade_pgss_snapshot;
SELECT 'pgss.minmax_preserves_totals' AS test,
       count(*) = 1 AND bool_and(s.calls = b.calls AND s.total_exec_time = b.total_exec_time AND
                                s.min_exec_time = 0 AND s.max_exec_time = 0) AS passed
FROM pg_stat_statements s JOIN og_upgrade_pgss_snapshot b ON s.queryid = b.queryid;
SELECT 'pgss.showtext' AS test, count(*) > 0 AND bool_and(query IS NULL) AS passed FROM pg_stat_statements(false);
SELECT 'pgss.info' AS test, dealloc >= 0 AND stats_reset IS NOT NULL AS passed FROM pg_stat_statements_info;
DROP TABLE og_upgrade_pgss_snapshot;
DROP TABLE og_upgrade_pgss;
ALTER EXTENSION pg_stat_statements UPDATE TO '1.1';
SELECT 'pg_stat_statements.downgraded' AS test, extversion = '1.1' AS passed
FROM pg_extension WHERE extname = 'pg_stat_statements';
ALTER EXTENSION pg_stat_statements UPDATE TO '1.11';
SELECT 'pg_stat_statements.reupgraded' AS test, extversion = '1.11' AS passed
FROM pg_extension WHERE extname = 'pg_stat_statements';
DROP EXTENSION pg_stat_statements;
CREATE EXTENSION pg_stat_statements;
SELECT 'pg_stat_statements.fresh_install' AS test, extversion = '1.11' AS passed
FROM pg_extension WHERE extname = 'pg_stat_statements';
DROP EXTENSION pg_stat_statements;
SELECT 'pg_stat_statements.drop' AS test,
       NOT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pg_stat_statements') AS passed;
