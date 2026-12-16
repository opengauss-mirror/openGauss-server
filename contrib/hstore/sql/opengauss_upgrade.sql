\set ON_ERROR_STOP on
\set QUIET 1
\pset format unaligned
\pset tuples_only on
SET client_min_messages = warning;
-- Run only in a disposable regression database.
DROP EXTENSION IF EXISTS hstore CASCADE;
CREATE EXTENSION hstore VERSION '1.1';
SELECT 'hstore.baseline' AS test, extversion = '1.1' AS passed
FROM pg_extension WHERE extname = 'hstore';
ALTER EXTENSION hstore UPDATE TO '1.8';
SELECT 'hstore.upgraded' AS test, extversion = '1.8' AS passed
FROM pg_extension WHERE extname = 'hstore';
SELECT 'hstore.jsonb' AS test,
       hstore_to_jsonb('count=>12,enabled=>t,missing=>NULL'::hstore) =
       '{"count":"12","enabled":"t","missing":null}'::jsonb AS passed;
SELECT 'hstore.jsonb_loose' AS test,
       hstore_to_jsonb_loose('count=>12,enabled=>t,missing=>NULL'::hstore) =
       '{"count":12,"enabled":true,"missing":null}'::jsonb AS passed;
SELECT 'hstore.cast' AS test, ('a=>1'::hstore)::jsonb = '{"a":"1"}'::jsonb AS passed;
SELECT 'hstore.json' AS test,
       hstore_to_json('a=>1'::hstore)::jsonb = '{"a":"1"}'::jsonb AND
       hstore_to_json_loose('a=>1'::hstore)::jsonb = '{"a":1}'::jsonb AS passed;
SELECT 'hstore.extended_hash' AS test,
       hstore_hash_extended('a=>1,b=>2'::hstore, 42) = hstore_hash_extended('b=>2,a=>1'::hstore, 42) AS passed;
ALTER EXTENSION hstore UPDATE TO '1.1';
SELECT 'hstore.downgraded' AS test, extversion = '1.1' AS passed
FROM pg_extension WHERE extname = 'hstore';
ALTER EXTENSION hstore UPDATE TO '1.8';
SELECT 'hstore.reupgraded' AS test, extversion = '1.8' AS passed
FROM pg_extension WHERE extname = 'hstore';
DROP EXTENSION hstore;
CREATE EXTENSION hstore;
SELECT 'hstore.default_install' AS test, extversion = '1.1' AS passed
FROM pg_extension WHERE extname = 'hstore';
DROP EXTENSION hstore;
CREATE EXTENSION hstore VERSION '1.8';
SELECT 'hstore.fresh_install' AS test, extversion = '1.8' AS passed
FROM pg_extension WHERE extname = 'hstore';
DROP EXTENSION hstore;
SELECT 'hstore.drop' AS test,
       NOT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'hstore') AS passed;
