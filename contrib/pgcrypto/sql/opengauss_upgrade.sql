\set ON_ERROR_STOP on
\set QUIET 1
\pset format unaligned
\pset tuples_only on
SET client_min_messages = warning;
-- Run only in a disposable regression database.
DROP EXTENSION IF EXISTS pgcrypto CASCADE;
CREATE EXTENSION pgcrypto VERSION '1.0';
SELECT 'pgcrypto.baseline' AS test, extversion = '1.0' AS passed
FROM pg_extension WHERE extname = 'pgcrypto';
ALTER EXTENSION pgcrypto UPDATE TO '1.2';
SELECT 'pgcrypto.upgraded' AS test, extversion = '1.2' AS passed
FROM pg_extension WHERE extname = 'pgcrypto';
SELECT 'crypto.armor_roundtrip' AS test,
       dearmor(armor(convert_to('hello 中文', 'UTF8'), ARRAY['Version', 'Comment'], ARRAY['openGauss', 'regression'])) =
       convert_to('hello 中文', 'UTF8') AS passed;
SELECT 'crypto.armor_headers' AS test,
       count(*) = 2 AND bool_or(key = 'Version' AND value = 'openGauss') AND
       bool_or(key = 'Comment' AND value = 'regression') AS passed
FROM pgp_armor_headers(armor('hello'::bytea, ARRAY['Version', 'Comment'], ARRAY['openGauss', 'regression']));
SELECT 'crypto.empty_headers' AS test, count(*) = 0 AS passed FROM pgp_armor_headers(armor('hello'::bytea));
SELECT 'crypto.legacy_digest' AS test, encode(digest('abc', 'sha256'), 'hex') =
       'ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad' AS passed;
ALTER EXTENSION pgcrypto UPDATE TO '1.0';
SELECT 'pgcrypto.downgraded' AS test, extversion = '1.0' AS passed
FROM pg_extension WHERE extname = 'pgcrypto';
ALTER EXTENSION pgcrypto UPDATE TO '1.2';
SELECT 'pgcrypto.reupgraded' AS test, extversion = '1.2' AS passed
FROM pg_extension WHERE extname = 'pgcrypto';
DROP EXTENSION pgcrypto;
CREATE EXTENSION pgcrypto;
SELECT 'pgcrypto.fresh_install' AS test, extversion = '1.2' AS passed
FROM pg_extension WHERE extname = 'pgcrypto';
DROP EXTENSION pgcrypto;
SELECT 'pgcrypto.drop' AS test,
       NOT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pgcrypto') AS passed;
