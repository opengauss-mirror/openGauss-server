\set ON_ERROR_STOP on
\set QUIET 1
\pset format unaligned
\pset tuples_only on
SET client_min_messages = warning;
-- Run only in a disposable regression database.
DROP EXTENSION IF EXISTS ltree CASCADE;
CREATE EXTENSION ltree VERSION '1.0';
SELECT 'ltree.baseline' AS test, extversion = '1.0' AS passed
FROM pg_extension WHERE extname = 'ltree';
ALTER EXTENSION ltree UPDATE TO '1.3';
SELECT 'ltree.upgraded' AS test, extversion = '1.3' AS passed
FROM pg_extension WHERE extname = 'ltree';
SELECT 'ltree.unicode_hyphen' AS test, '中国.北京.海淀-区'::ltree::text = '中国.北京.海淀-区' AS passed;
SELECT 'ltree.repetition' AS test, 'Top.Child.Child.Leaf'::ltree ~ 'Top.Child{2}.Leaf'::lquery AS passed;
SELECT 'ltree.ancestry' AS test, 'Top.Child.Leaf'::ltree <@ 'Top.Child'::ltree AS passed;
SELECT 'ltree.subpath_lca' AS test,
       subpath('Top.Child.Leaf', 1)::text = 'Child.Leaf' AND
       lca('Top.Child.Leaf', 'Top.Child.Other')::text = 'Top.Child' AS passed;
SELECT 'ltree.binary' AS test, encode(ltree_send('Top.Child'), 'hex') = '01546f702e4368696c64' AS passed;
SELECT 'ltree.hash' AS test,
       (hash_ltree_extended('Top.Child', 0) & 4294967295) =
       (hash_ltree('Top.Child')::bigint & 4294967295) AND
       hash_ltree_extended('Top.Child', 42) <> hash_ltree_extended('Top.Child', 0) AS passed;
CREATE TABLE og_upgrade_ltree(p ltree) WITH (storage_type=astore);
INSERT INTO og_upgrade_ltree VALUES ('Top.Child.Leaf'), ('Top.Other.Leaf');
CREATE INDEX og_upgrade_ltree_idx ON og_upgrade_ltree USING gist(p);
SET enable_seqscan = off;
SELECT 'ltree.gist' AS test, count(*) = 1 AND bool_and(p::text = 'Top.Child.Leaf') AS passed
FROM og_upgrade_ltree WHERE p <@ 'Top.Child';
RESET enable_seqscan;
DROP TABLE og_upgrade_ltree;
ALTER EXTENSION ltree UPDATE TO '1.0';
SELECT 'ltree.downgraded' AS test, extversion = '1.0' AS passed
FROM pg_extension WHERE extname = 'ltree';
ALTER EXTENSION ltree UPDATE TO '1.3';
SELECT 'ltree.reupgraded' AS test, extversion = '1.3' AS passed
FROM pg_extension WHERE extname = 'ltree';
DROP EXTENSION ltree;
CREATE EXTENSION ltree;
SELECT 'ltree.fresh_install' AS test, extversion = '1.3' AS passed
FROM pg_extension WHERE extname = 'ltree';
DROP EXTENSION ltree;
SELECT 'ltree.drop' AS test,
       NOT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'ltree') AS passed;
