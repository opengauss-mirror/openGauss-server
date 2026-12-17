-- Native 1.0 rollback; refuse removal of functions used by other objects.
\echo Use "ALTER EXTENSION pgstattuple UPDATE TO '1.0'" to load this file. \quit
DO $$
DECLARE ns oid;
BEGIN
 SELECT extnamespace INTO ns FROM pg_catalog.pg_extension WHERE extname='pgstattuple';
 IF EXISTS (
  SELECT 1 FROM pg_catalog.pg_depend d JOIN pg_catalog.pg_proc p ON p.oid=d.refobjid
  WHERE d.refclassid='pg_catalog.pg_proc'::regclass AND p.pronamespace=ns
   AND (p.proname IN ('pgstatginindex','pgstathashindex','pgstattuple_approx') OR
       (p.proname IN ('pgstatindex','pg_relpages') AND p.proargtypes[0]='regclass'::regtype))
   AND d.deptype='n'
 ) THEN
  RAISE EXCEPTION USING ERRCODE='2BP01', MESSAGE='cannot downgrade pgstattuple: an object depends on a 1.5 function', HINT='Drop the dependent object before downgrading.';
 END IF;
END $$;
DROP FUNCTION pgstatginindex(regclass);
DROP FUNCTION pgstathashindex(regclass);
DROP FUNCTION pgstattuple_approx(regclass);
DROP FUNCTION pgstatindex(regclass);
DROP FUNCTION pg_relpages(regclass);
DO $$
DECLARE ns oid;
BEGIN
 SELECT extnamespace INTO ns FROM pg_catalog.pg_extension WHERE extname='pgstattuple';
 UPDATE pg_catalog.pg_proc SET proargtypes=('oid'::regtype::oid::text)::oidvector,
    proallargtypes[1]='oid'::regtype::oid
 WHERE pronamespace=ns AND proname='pgstattuple' AND proargtypes=('regclass'::regtype::oid::text)::oidvector;
END $$;

CREATE OR REPLACE FUNCTION pgstattuple(IN relname text,
    OUT table_len BIGINT,		-- physical table length in bytes
    OUT tuple_count BIGINT,		-- number of live tuples
    OUT tuple_len BIGINT,		-- total tuples length in bytes
    OUT tuple_percent FLOAT8,		-- live tuples in %
    OUT dead_tuple_count BIGINT,	-- number of dead tuples
    OUT dead_tuple_len BIGINT,		-- total dead tuples length in bytes
    OUT dead_tuple_percent FLOAT8,	-- dead tuples in %
    OUT free_space BIGINT,		-- free space in bytes
    OUT free_percent FLOAT8)		-- free space in %
AS 'MODULE_PATHNAME', 'pgstattuple'
LANGUAGE C STRICT NOT FENCED;

CREATE OR REPLACE FUNCTION pgstattuple(IN reloid oid,
    OUT table_len BIGINT,		-- physical table length in bytes
    OUT tuple_count BIGINT,		-- number of live tuples
    OUT tuple_len BIGINT,		-- total tuples length in bytes
    OUT tuple_percent FLOAT8,		-- live tuples in %
    OUT dead_tuple_count BIGINT,	-- number of dead tuples
    OUT dead_tuple_len BIGINT,		-- total dead tuples length in bytes
    OUT dead_tuple_percent FLOAT8,	-- dead tuples in %
    OUT free_space BIGINT,		-- free space in bytes
    OUT free_percent FLOAT8)		-- free space in %
AS 'MODULE_PATHNAME', 'pgstattuplebyid'
LANGUAGE C STRICT NOT FENCED;

CREATE OR REPLACE FUNCTION pgstatindex(IN relname text,
    OUT version INT,
    OUT tree_level INT,
    OUT index_size BIGINT,
    OUT root_block_no BIGINT,
    OUT internal_pages BIGINT,
    OUT leaf_pages BIGINT,
    OUT empty_pages BIGINT,
    OUT deleted_pages BIGINT,
    OUT avg_leaf_density FLOAT8,
    OUT leaf_fragmentation FLOAT8)
AS 'MODULE_PATHNAME', 'pgstatindex'
LANGUAGE C STRICT NOT FENCED;

CREATE OR REPLACE FUNCTION pg_relpages(IN relname text)
RETURNS BIGINT
AS 'MODULE_PATHNAME', 'pg_relpages'
LANGUAGE C STRICT NOT FENCED;

-- Restore native 1.0 PUBLIC ACL; the legacy C entrypoints check superuser().
GRANT EXECUTE ON FUNCTION pgstattuple(text), pgstattuple(oid), pgstatindex(text), pg_relpages(text) TO PUBLIC;
