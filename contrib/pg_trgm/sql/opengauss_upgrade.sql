\set ON_ERROR_STOP on
\set QUIET 1
\pset format unaligned
\pset tuples_only on
SET client_min_messages = warning;
-- Run only in a disposable regression database.
DROP EXTENSION IF EXISTS pg_trgm CASCADE;
CREATE EXTENSION pg_trgm VERSION '1.0';
SELECT 'pg_trgm.baseline' AS test, extversion = '1.0' AS passed
FROM pg_extension WHERE extname = 'pg_trgm';
ALTER EXTENSION pg_trgm UPDATE TO '1.6';
SELECT 'pg_trgm.upgraded' AS test, extversion = '1.6' AS passed
FROM pg_extension WHERE extname = 'pg_trgm';
SELECT 'trgm.word_similarity' AS test,
       abs(word_similarity('word', 'two words') - 0.8) < 0.00001 AS passed;
SELECT 'trgm.strict_word_similarity' AS test,
       abs(strict_word_similarity('word', 'two words') - 0.5714286) < 0.00001 AS passed;
SET pg_trgm.word_similarity_threshold = 0.6;
SET pg_trgm.strict_word_similarity_threshold = 0.5;
SELECT 'trgm.word_operators' AS test, 'word' <% 'two words' AND 'word' <<% 'two words' AS passed;
CREATE TABLE og_upgrade_trgm(t text) WITH (storage_type=astore);
INSERT INTO og_upgrade_trgm VALUES ('word'), ('two words'), ('world'), ('hello');
CREATE INDEX og_upgrade_trgm_gin ON og_upgrade_trgm USING gin(t gin_trgm_ops);
SET enable_seqscan = off;
SELECT 'trgm.gin_regex' AS test, array_agg(t ORDER BY t) = ARRAY['two words', 'word'] AS passed
FROM og_upgrade_trgm WHERE t ~ 'word';
DROP INDEX og_upgrade_trgm_gin;
CREATE INDEX og_upgrade_trgm_gist ON og_upgrade_trgm USING gist(t gist_trgm_ops);
SELECT 'trgm.gist_regex' AS test, array_agg(t ORDER BY t) = ARRAY['two words', 'word'] AS passed
FROM og_upgrade_trgm WHERE t ~ 'word';
SELECT 'trgm.word_distance' AS test,
       abs(('two words'::text <->> 'word'::text) - 0.2) < 0.00001 AS passed;
RESET enable_seqscan;
DROP TABLE og_upgrade_trgm;
ALTER EXTENSION pg_trgm UPDATE TO '1.0';
SELECT 'pg_trgm.downgraded' AS test, extversion = '1.0' AS passed
FROM pg_extension WHERE extname = 'pg_trgm';
ALTER EXTENSION pg_trgm UPDATE TO '1.6';
SELECT 'pg_trgm.reupgraded' AS test, extversion = '1.6' AS passed
FROM pg_extension WHERE extname = 'pg_trgm';
DROP EXTENSION pg_trgm;
CREATE EXTENSION pg_trgm;
SELECT 'pg_trgm.fresh_install' AS test, extversion = '1.6' AS passed
FROM pg_extension WHERE extname = 'pg_trgm';
DROP EXTENSION pg_trgm;
SELECT 'pg_trgm.drop' AS test,
       NOT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pg_trgm') AS passed;
