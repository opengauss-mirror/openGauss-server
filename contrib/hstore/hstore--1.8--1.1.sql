-- Run via CREATE/ALTER EXTENSION.
\echo Use CREATE/ALTER EXTENSION hstore to load this file. \quit

-- Native DROP FUNCTION can invalidate views despite RESTRICT. Guard them first.
DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM pg_catalog.pg_depend v
        JOIN pg_catalog.pg_depend m ON m.classid=v.refclassid AND m.objid=v.refobjid
        JOIN pg_catalog.pg_proc p ON m.classid='pg_catalog.pg_proc'::regclass AND p.oid=m.objid
        JOIN pg_catalog.pg_extension e ON m.refclassid='pg_catalog.pg_extension'::regclass AND m.refobjid=e.oid
        WHERE e.extname='hstore' AND m.deptype='e'
          AND v.classid='pg_catalog.pg_rewrite'::regclass
          AND p.proname IN ('hstore_to_json','hstore_to_json_loose',
                            'hstore_to_jsonb','hstore_to_jsonb_loose','hstore_hash_extended')
    ) THEN
        RAISE EXCEPTION USING ERRCODE='2BP01',
            MESSAGE='cannot downgrade hstore: a view depends on JSON or extended-hash functions',
            HINT='Drop the dependent view before downgrading.';
    END IF;
END
$$;

DROP CAST (hstore AS json);
DROP CAST (hstore AS jsonb);
DROP FUNCTION hstore_to_json(hstore);
DROP FUNCTION hstore_to_json_loose(hstore);
DROP FUNCTION hstore_to_jsonb(hstore);
DROP FUNCTION hstore_to_jsonb_loose(hstore);
DROP FUNCTION hstore_hash_extended(hstore,bigint);

-- Keep repaired 1.1 operators/index classes and all indexes using them.
-- Preserve support-function OIDs, and therefore existing index dependencies.
DO $$
DECLARE
    ns oid;
    hs oid;
    gh oid;
BEGIN
    SELECT extnamespace INTO ns FROM pg_catalog.pg_extension WHERE extname='hstore';
    SELECT oid INTO hs FROM pg_catalog.pg_type WHERE typnamespace=ns AND typname='hstore';
    SELECT oid INTO gh FROM pg_catalog.pg_type WHERE typnamespace=ns AND typname='ghstore';
    UPDATE pg_catalog.pg_proc SET proargtypes=('internal'::pg_catalog.regtype::oid::text || ' ' || 'internal'::pg_catalog.regtype::oid::text || ' ' || 'internal'::pg_catalog.regtype::oid::text)::pg_catalog.oidvector
    WHERE pronamespace=ns AND proname='ghstore_same'
      AND proargtypes=(gh::text || ' ' || gh::text || ' ' || 'internal'::pg_catalog.regtype::oid::text)::pg_catalog.oidvector;
    UPDATE pg_catalog.pg_proc SET proargtypes=('internal'::pg_catalog.regtype::oid::text || ' ' || 'internal'::pg_catalog.regtype::oid::text || ' ' || 'int'::pg_catalog.regtype::oid::text || ' ' || 'oid'::pg_catalog.regtype::oid::text || ' ' || 'internal'::pg_catalog.regtype::oid::text)::pg_catalog.oidvector
    WHERE pronamespace=ns AND proname='ghstore_consistent'
      AND proargtypes=('internal'::pg_catalog.regtype::oid::text || ' ' || hs::text || ' ' || 'int2'::pg_catalog.regtype::oid::text || ' ' || 'oid'::pg_catalog.regtype::oid::text || ' ' || 'internal'::pg_catalog.regtype::oid::text)::pg_catalog.oidvector;
    UPDATE pg_catalog.pg_proc SET proargtypes=('internal'::pg_catalog.regtype::oid::text || ' ' || 'internal'::pg_catalog.regtype::oid::text)::pg_catalog.oidvector
    WHERE pronamespace=ns AND proname='gin_extract_hstore'
      AND proargtypes=(hs::text || ' ' || 'internal'::pg_catalog.regtype::oid::text)::pg_catalog.oidvector;
    UPDATE pg_catalog.pg_proc SET proargtypes=('internal'::pg_catalog.regtype::oid::text || ' ' || 'internal'::pg_catalog.regtype::oid::text || ' ' || 'int2'::pg_catalog.regtype::oid::text || ' ' || 'internal'::pg_catalog.regtype::oid::text || ' ' || 'internal'::pg_catalog.regtype::oid::text)::pg_catalog.oidvector
    WHERE pronamespace=ns AND proname='gin_extract_hstore_query'
      AND proargtypes=(hs::text || ' ' || 'internal'::pg_catalog.regtype::oid::text || ' ' || 'int2'::pg_catalog.regtype::oid::text || ' ' || 'internal'::pg_catalog.regtype::oid::text || ' ' || 'internal'::pg_catalog.regtype::oid::text)::pg_catalog.oidvector;
    UPDATE pg_catalog.pg_proc SET proargtypes=('internal'::pg_catalog.regtype::oid::text || ' ' || 'int2'::pg_catalog.regtype::oid::text || ' ' || 'internal'::pg_catalog.regtype::oid::text || ' ' || 'int4'::pg_catalog.regtype::oid::text || ' ' || 'internal'::pg_catalog.regtype::oid::text || ' ' || 'internal'::pg_catalog.regtype::oid::text)::pg_catalog.oidvector
    WHERE pronamespace=ns AND proname='gin_consistent_hstore'
      AND proargtypes=('internal'::pg_catalog.regtype::oid::text || ' ' || 'int2'::pg_catalog.regtype::oid::text || ' ' || hs::text || ' ' || 'int4'::pg_catalog.regtype::oid::text || ' ' || 'internal'::pg_catalog.regtype::oid::text || ' ' || 'internal'::pg_catalog.regtype::oid::text)::pg_catalog.oidvector;
    UPDATE pg_catalog.pg_proc SET prorettype='internal'::pg_catalog.regtype
    WHERE pronamespace=ns AND proname='ghstore_union' AND pronargs=2;
END
$$;
