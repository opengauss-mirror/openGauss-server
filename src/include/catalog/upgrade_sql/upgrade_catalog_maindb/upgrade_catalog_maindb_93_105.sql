-- A new pg_catalog function can take precedence over a business routine
-- called with one text argument. Report the existing signature before upgrading.
DO $$
DECLARE
    conflict_name pg_catalog.text;
BEGIN
    FOR conflict_name IN
        SELECT pg_catalog.format('%I.%I(%s)', n.nspname, p.proname,
                                 pg_catalog.pg_get_function_identity_arguments(p.oid))
          FROM pg_catalog.pg_proc p
          JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
         WHERE COALESCE(p.propackageid, 0::pg_catalog.oid) = 0
           -- A single text argument (OID 25) can also match a routine with
           -- defaults or a sole VARIADIC text[] parameter. Count defaults
           -- regardless of position: sessions can set proc_uncheck_default_param.
           -- Long signatures store their input types in proargtypesext.
           AND ((COALESCE(p.proargtypesext[0], p.proargtypes[0]) = 25
                 AND p.pronargs - p.pronargdefaults <= 1)
                OR (p.pronargs = 1 AND p.provariadic = 25))
           AND p.proname IN ('to_regclass', 'to_regcollation', 'to_regdatabase', 'to_regnamespace',
                             'to_regoper', 'to_regoperator', 'to_regproc', 'to_regprocedure',
                             'to_regrole', 'to_regtype', 'to_regtypemod')
           -- Nested routines and temporary schemas are outside normal function lookup.
           AND (p.prokind IS NULL OR p.prokind NOT IN ('v', 'b'))
           AND n.oid <> pg_catalog.pg_my_temp_schema()
           AND NOT pg_catalog.pg_is_other_temp_schema(n.oid)
         ORDER BY (p.pronamespace = 11) DESC, n.nspname, p.proname
         LIMIT 1
    LOOP
        RAISE EXCEPTION 'Cannot upgrade database % because % already exists.',
            pg_catalog.current_database(), conflict_name
            USING HINT = 'Review callers and rename the conflicting function or update its extension before retrying.';
    END LOOP;
END $$;
