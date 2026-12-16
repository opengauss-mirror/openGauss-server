\set ON_ERROR_STOP on
\set QUIET 1
\pset format unaligned
\pset tuples_only on
SET client_min_messages = warning;
-- Run only in a disposable regression database.
DROP EXTENSION IF EXISTS btree_gin CASCADE;
CREATE EXTENSION btree_gin;
ALTER EXTENSION btree_gin UPDATE TO '1.0';
SELECT 'btree_gin.baseline' AS test, extversion = '1.0' AS passed
FROM pg_extension WHERE extname = 'btree_gin';
ALTER EXTENSION btree_gin UPDATE TO '1.3';
SELECT 'btree_gin.upgraded' AS test, extversion = '1.3' AS passed
FROM pg_extension WHERE extname = 'btree_gin';
CREATE TYPE og_upgrade_gin_priority AS ENUM ('low', 'high');
CREATE TABLE og_upgrade_gin(id integer, u uuid, enabled boolean, priority og_upgrade_gin_priority,
                           label name, code "char") WITH (storage_type=astore);
INSERT INTO og_upgrade_gin VALUES
    (1, '00000000-0000-0000-0000-000000000001', true, 'low', 'alpha', 'a'),
    (2, '00000000-0000-0000-0000-000000000002', false, 'high', 'beta', 'b');
CREATE INDEX og_upgrade_gin_idx ON og_upgrade_gin USING gin(u, enabled, priority, label, code);
SET enable_seqscan = off;
SELECT 'gin.uuid_bool_enum' AS test, count(*) = 1 AND bool_and(id = 1) AS passed
FROM og_upgrade_gin WHERE u = '00000000-0000-0000-0000-000000000001' AND enabled AND priority = 'low';
SELECT 'gin.name_char' AS test, count(*) = 1 AND bool_and(id = 2) AS passed
FROM og_upgrade_gin WHERE label = 'beta'::name AND code = 'b'::"char";
SELECT 'gin.range' AS test, count(*) = 1 AND bool_and(id = 2) AS passed
FROM og_upgrade_gin WHERE u >= '00000000-0000-0000-0000-000000000002';
RESET enable_seqscan;
DROP TABLE og_upgrade_gin;
DROP TYPE og_upgrade_gin_priority;
ALTER EXTENSION btree_gin UPDATE TO '1.0';
SELECT 'btree_gin.downgraded' AS test, extversion = '1.0' AS passed
FROM pg_extension WHERE extname = 'btree_gin';
ALTER EXTENSION btree_gin UPDATE TO '1.3';
SELECT 'btree_gin.reupgraded' AS test, extversion = '1.3' AS passed
FROM pg_extension WHERE extname = 'btree_gin';
DROP EXTENSION btree_gin;
CREATE EXTENSION btree_gin;
SELECT 'btree_gin.fresh_install' AS test, extversion = '1.3' AS passed
FROM pg_extension WHERE extname = 'btree_gin';
DROP EXTENSION btree_gin;
SELECT 'btree_gin.drop' AS test,
       NOT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'btree_gin') AS passed;
