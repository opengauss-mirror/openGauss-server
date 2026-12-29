\set ON_ERROR_STOP on
\set QUIET 1
\pset format unaligned
\pset tuples_only on
SET client_min_messages = warning;
-- Run only in a disposable regression database.
DROP EXTENSION IF EXISTS btree_gist CASCADE;
CREATE EXTENSION btree_gist;
ALTER EXTENSION btree_gist UPDATE TO '1.0';
SELECT 'btree_gist.baseline' AS test, extversion = '1.0' AS passed
FROM pg_extension WHERE extname = 'btree_gist';
ALTER EXTENSION btree_gist UPDATE TO '1.7';
SELECT 'btree_gist.upgraded' AS test, extversion = '1.7' AS passed
FROM pg_extension WHERE extname = 'btree_gist';
CREATE TYPE og_upgrade_gist_priority AS ENUM ('low', 'high');
CREATE TABLE og_upgrade_gist(id integer, u uuid, enabled boolean, priority og_upgrade_gist_priority)
WITH (storage_type=astore);
INSERT INTO og_upgrade_gist VALUES
    (1, '00000000-0000-0000-0000-000000000001', true, 'low'),
    (2, '00000000-0000-0000-0000-000000000002', false, 'high');
CREATE INDEX og_upgrade_gist_idx ON og_upgrade_gist USING gist(u, enabled, priority);
SET enable_seqscan = off;
SELECT 'gist.new_type_classes' AS test, count(*) = 1 AND bool_and(id = 1) AS passed
FROM og_upgrade_gist WHERE u = '00000000-0000-0000-0000-000000000001' AND enabled AND priority = 'low';
SELECT 'gist.distance' AS test, (10 <-> 13) = 3 AS passed;
CREATE TABLE og_upgrade_gist_distance(x integer) WITH (storage_type=astore);
INSERT INTO og_upgrade_gist_distance VALUES (2), (8), (11);
CREATE INDEX og_upgrade_gist_distance_idx ON og_upgrade_gist_distance USING gist(x);
SELECT 'gist.knn' AS test, array_agg(x) = ARRAY[8, 11] AS passed
FROM (SELECT x FROM og_upgrade_gist_distance ORDER BY x <-> 9 LIMIT 2) s;
RESET enable_seqscan;
DROP TABLE og_upgrade_gist_distance, og_upgrade_gist;
DROP TYPE og_upgrade_gist_priority;
ALTER EXTENSION btree_gist UPDATE TO '1.0';
SELECT 'btree_gist.downgraded' AS test, extversion = '1.0' AS passed
FROM pg_extension WHERE extname = 'btree_gist';
ALTER EXTENSION btree_gist UPDATE TO '1.7';
SELECT 'btree_gist.reupgraded' AS test, extversion = '1.7' AS passed
FROM pg_extension WHERE extname = 'btree_gist';
DROP EXTENSION btree_gist;
CREATE EXTENSION btree_gist;
SELECT 'btree_gist.fresh_install' AS test, extversion = '1.7' AS passed
FROM pg_extension WHERE extname = 'btree_gist';
DROP EXTENSION btree_gist;
SELECT 'btree_gist.drop' AS test,
       NOT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'btree_gist') AS passed;
