/* contrib/pgcrypto/pgcrypto--1.2--1.0.sql */

-- complain if script is sourced in psql, rather than via ALTER EXTENSION
\echo Use "ALTER EXTENSION pgcrypto UPDATE TO '1.0'" to load this file. \quit

-- openGauss can invalidate dependent views even with DROP RESTRICT.
-- Explicitly reject recorded dependencies before removing either function.
DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM pg_catalog.pg_depend
        WHERE refclassid = 'pg_catalog.pg_proc'::regclass
          AND refobjid IN ('armor(bytea,text[],text[])'::regprocedure,
                           'pgp_armor_headers(text)'::regprocedure)
    ) THEN
        RAISE EXCEPTION USING
            ERRCODE = '2BP01',
            MESSAGE = 'cannot downgrade pgcrypto because other objects depend on its armor header functions',
            HINT = 'Remove the dependencies on armor(bytea,text[],text[]) and pgp_armor_headers(text) before downgrading.';
    END IF;
END
$$;

DROP FUNCTION armor(bytea, text[], text[]) RESTRICT;
DROP FUNCTION pgp_armor_headers(text) RESTRICT;
