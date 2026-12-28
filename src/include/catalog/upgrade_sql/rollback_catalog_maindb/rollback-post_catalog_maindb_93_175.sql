-- Roll back only the DataVec conversion functions and casts added in 93_175.
DO $rollback$
DECLARE
    catalog_oid oid;
BEGIN
    -- OM runs rollback-post before upgrade-post. DROP CAST IF EXISTS still resolves both types.
    SELECT oid INTO catalog_oid FROM pg_catalog.pg_namespace WHERE nspname = 'pg_catalog';
    IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_type
                   WHERE typnamespace = catalog_oid AND typname = 'sparsevec' AND typisdefined) THEN
        RETURN;
    END IF;

    IF EXISTS (SELECT 1 FROM pg_catalog.pg_type
               WHERE typnamespace = catalog_oid AND typname = 'halfvec' AND typisdefined) THEN
        DROP CAST IF EXISTS (pg_catalog.sparsevec AS pg_catalog.halfvec);
        DROP CAST IF EXISTS (pg_catalog.halfvec AS pg_catalog.sparsevec);
        DROP FUNCTION IF EXISTS pg_catalog.sparsevec_to_halfvec(sparsevec, integer, boolean);
        DROP FUNCTION IF EXISTS pg_catalog.halfvec_to_sparsevec(halfvec, integer, boolean);
    END IF;

    DROP CAST IF EXISTS (numeric[] AS pg_catalog.sparsevec);
    DROP CAST IF EXISTS (double precision[] AS pg_catalog.sparsevec);
    DROP CAST IF EXISTS (real[] AS pg_catalog.sparsevec);
    DROP CAST IF EXISTS (integer[] AS pg_catalog.sparsevec);
    DROP FUNCTION IF EXISTS pg_catalog.array_to_sparsevec(numeric[], integer, boolean);
    DROP FUNCTION IF EXISTS pg_catalog.array_to_sparsevec(double precision[], integer, boolean);
    DROP FUNCTION IF EXISTS pg_catalog.array_to_sparsevec(real[], integer, boolean);
    DROP FUNCTION IF EXISTS pg_catalog.array_to_sparsevec(integer[], integer, boolean);
END $rollback$;
