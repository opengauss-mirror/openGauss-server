\set ON_ERROR_STOP on
\set QUIET 1
\pset format unaligned
\pset tuples_only on
SET client_min_messages = warning;
-- Run only in a disposable regression database.
DROP EXTENSION IF EXISTS citext CASCADE;
CREATE EXTENSION citext VERSION '1.0';
SELECT 'citext.baseline' AS test, extversion = '1.0' AS passed
FROM pg_extension WHERE extname = 'citext';
ALTER EXTENSION citext UPDATE TO '1.6';
SELECT 'citext.upgraded' AS test, extversion = '1.6' AS passed
FROM pg_extension WHERE extname = 'citext';
SELECT 'citext.equality' AS test, 'Hello'::citext = 'HELLO'::citext AS passed;
SELECT 'citext.regexp_match' AS test, regexp_match('AbCd'::citext, '(a)(b)'::citext) = ARRAY['A', 'b'] AS passed;
SELECT 'citext.regexp_matches' AS test, count(*) = 4 AS passed FROM regexp_matches('AaAa'::citext, 'a'::citext, 'g');
SELECT 'citext.pattern_compare' AS test, citext_pattern_cmp('ABC'::citext, 'abc'::citext) = 0 AS passed;
SELECT 'citext.extended_hash' AS test,
       citext_hash_extended('Hello'::citext, 42) = citext_hash_extended('HELLO'::citext, 42) AS passed;
CREATE TABLE og_upgrade_citext(x citext) WITH (storage_type=astore);
INSERT INTO og_upgrade_citext VALUES ('Hello'), ('WORLD');
CREATE INDEX og_upgrade_citext_idx ON og_upgrade_citext(x citext_pattern_ops);
SET enable_seqscan = off;
SELECT 'citext.pattern_index' AS test, count(*) = 1 AND bool_and(x::text = 'Hello') AS passed
FROM og_upgrade_citext WHERE x ~>=~ 'hello'::citext AND x ~<~ 'world'::citext;
RESET enable_seqscan;
DROP TABLE og_upgrade_citext;
ALTER EXTENSION citext UPDATE TO '1.0';
SELECT 'citext.downgraded' AS test, extversion = '1.0' AS passed
FROM pg_extension WHERE extname = 'citext';
ALTER EXTENSION citext UPDATE TO '1.6';
SELECT 'citext.reupgraded' AS test, extversion = '1.6' AS passed
FROM pg_extension WHERE extname = 'citext';
DROP EXTENSION citext;
CREATE EXTENSION citext;
SELECT 'citext.fresh_install' AS test, extversion = '1.6' AS passed
FROM pg_extension WHERE extname = 'citext';
DROP EXTENSION citext;
SELECT 'citext.drop' AS test,
       NOT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'citext') AS passed;
