\set ON_ERROR_STOP on
\set QUIET 1
\pset format unaligned
\pset tuples_only on
SET client_min_messages = warning;
-- Run only in a disposable regression database.
DROP EXTENSION IF EXISTS pgstattuple CASCADE;
CREATE EXTENSION pgstattuple VERSION '1.0';
SELECT 'pgstattuple.baseline' AS test, extversion = '1.0' AS passed
FROM pg_extension WHERE extname = 'pgstattuple';
ALTER EXTENSION pgstattuple UPDATE TO '1.5';
SELECT 'pgstattuple.upgraded' AS test, extversion = '1.5' AS passed
FROM pg_extension WHERE extname = 'pgstattuple';
CREATE TABLE og_upgrade_tuple(id integer, payload text) WITH (storage_type=astore);
INSERT INTO og_upgrade_tuple SELECT i, repeat('x', 30) FROM generate_series(1, 200) i;
CREATE INDEX og_upgrade_tuple_idx ON og_upgrade_tuple(id);
SELECT 'tuple.exact' AS test, tuple_count = 200 AND table_len > 0 AS passed
FROM pgstattuple('og_upgrade_tuple'::regclass);
SELECT 'tuple.text_api' AS test, tuple_count = 200 AS passed FROM pgstattuple('og_upgrade_tuple'::text);
SELECT 'tuple.btree' AS test, index_size > 0 AND leaf_pages > 0 AS passed
FROM pgstatindex('og_upgrade_tuple_idx'::regclass);
SELECT 'tuple.approx' AS test, approx_tuple_count = 200 AND table_len > 0 AS passed
FROM pgstattuple_approx('og_upgrade_tuple'::regclass);
SELECT 'tuple.relpages' AS test, pg_relpages('og_upgrade_tuple'::regclass) > 0 AS passed;
CREATE INDEX og_upgrade_tuple_gin ON og_upgrade_tuple USING gin(to_tsvector('english', payload));
SELECT 'tuple.gin' AS test, pending_pages >= 0 AND pending_tuples >= 0 AS passed
FROM pgstatginindex('og_upgrade_tuple_gin'::regclass);
DELETE FROM og_upgrade_tuple WHERE id <= 20;
SELECT 'tuple.after_delete' AS test, tuple_count = 180 AS passed FROM pgstattuple('og_upgrade_tuple'::regclass);
DROP TABLE og_upgrade_tuple;
ALTER EXTENSION pgstattuple UPDATE TO '1.0';
SELECT 'pgstattuple.downgraded' AS test, extversion = '1.0' AS passed
FROM pg_extension WHERE extname = 'pgstattuple';
ALTER EXTENSION pgstattuple UPDATE TO '1.5';
SELECT 'pgstattuple.reupgraded' AS test, extversion = '1.5' AS passed
FROM pg_extension WHERE extname = 'pgstattuple';
DROP EXTENSION pgstattuple;
CREATE EXTENSION pgstattuple;
SELECT 'pgstattuple.fresh_install' AS test, extversion = '1.5' AS passed
FROM pg_extension WHERE extname = 'pgstattuple';
DROP EXTENSION pgstattuple;
SELECT 'pgstattuple.drop' AS test,
       NOT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pgstattuple') AS passed;
