-- Preserve any pre-existing shim if the upgrade failed before installing these functions.
DO $$
DECLARE
    func_name pg_catalog.text;
    func_oids pg_catalog.oid[];
    func_pattern pg_catalog.text;
    dependent_object pg_catalog.text;
BEGIN
    SELECT pg_catalog.array_agg(p.oid) INTO func_oids
      FROM pg_catalog.pg_proc p
      JOIN (VALUES
          (9963, 'to_regdatabase'),
          (9964, 'to_regtypemod'),
          (9965, 'to_regclass'),
          (9966, 'to_regcollation'),
          (9967, 'to_regnamespace'),
          (9968, 'to_regoper'),
          (9969, 'to_regoperator'),
          (9970, 'to_regproc'),
          (9971, 'to_regprocedure'),
          (9972, 'to_regrole'),
          (9973, 'to_regtype')
      ) AS f(func_oid, func_label) ON p.oid = f.func_oid::pg_catalog.oid AND p.proname = f.func_label::pg_catalog.name
     WHERE p.pronamespace = 11  -- pg_catalog
       AND p.prolang = 12       -- internal
       AND p.proargtypes = '25'::pg_catalog.oidvector
       AND p.prosrc = p.proname::pg_catalog.text;

    IF func_oids IS NULL THEN
        RETURN;
    END IF;

    -- References to pinned functions need not appear in pg_depend. Check
    -- stored FuncExpr nodes before dropping any function. Match node fields,
    -- so literals containing function names or OIDs do not cause conflicts.
    -- Also check catalog fields that store function OIDs directly.
    func_pattern := '[{]FUNCEXPR :funcid (' || pg_catalog.array_to_string(func_oids, '|') || ') :funcresulttype ';
    FOR dependent_object IN
        SELECT pg_catalog.pg_describe_object(d.classid, d.objid, 0)
          FROM (
            SELECT 'pg_catalog.pg_rewrite'::pg_catalog.regclass AS classid, oid AS objid
              FROM pg_catalog.pg_rewrite
             WHERE ev_action::pg_catalog.text ~ func_pattern OR ev_qual::pg_catalog.text ~ func_pattern
            UNION ALL
            SELECT 'pg_catalog.pg_attrdef'::pg_catalog.regclass, oid FROM pg_catalog.pg_attrdef
             WHERE adbin::pg_catalog.text ~ func_pattern OR adbin_on_update::pg_catalog.text ~ func_pattern
            UNION ALL
            SELECT 'pg_catalog.pg_constraint'::pg_catalog.regclass, oid FROM pg_catalog.pg_constraint
             WHERE conbin::pg_catalog.text ~ func_pattern
            UNION ALL
            SELECT 'pg_catalog.pg_proc'::pg_catalog.regclass, oid FROM pg_catalog.pg_proc
             WHERE proargdefaults::pg_catalog.text ~ func_pattern
            UNION ALL
            SELECT 'pg_catalog.pg_type'::pg_catalog.regclass, oid FROM pg_catalog.pg_type
             WHERE typdefaultbin::pg_catalog.text ~ func_pattern
            UNION ALL
            SELECT 'pg_catalog.pg_trigger'::pg_catalog.regclass, oid FROM pg_catalog.pg_trigger
             WHERE tgqual::pg_catalog.text ~ func_pattern
            UNION ALL
            SELECT 'pg_catalog.pg_rlspolicy'::pg_catalog.regclass, oid FROM pg_catalog.pg_rlspolicy
             WHERE polqual::pg_catalog.text ~ func_pattern
            UNION ALL
            SELECT 'pg_catalog.pg_operator'::pg_catalog.regclass, oid FROM pg_catalog.pg_operator
             WHERE oprcode::pg_catalog.oid = ANY (func_oids)
            UNION ALL
            SELECT 'pg_catalog.pg_cast'::pg_catalog.regclass, oid FROM pg_catalog.pg_cast
             WHERE castfunc = ANY (func_oids)
            UNION ALL
            -- An aggregate is identified by its pg_proc entry, not a pg_aggregate OID.
            SELECT 'pg_catalog.pg_proc'::pg_catalog.regclass, aggfnoid::pg_catalog.oid FROM pg_catalog.pg_aggregate
             WHERE aggfinalfn::pg_catalog.oid = ANY (func_oids)
            UNION ALL
            SELECT 'pg_catalog.pg_amproc'::pg_catalog.regclass, oid FROM pg_catalog.pg_amproc
             WHERE amproc::pg_catalog.oid = ANY (func_oids)
          ) d
         LIMIT 1
    LOOP
        RAISE EXCEPTION 'Cannot roll back database % because % uses a to_reg function.',
            pg_catalog.current_database(), dependent_object
            USING ERRCODE = '2BP01',
                  HINT = 'Remove the dependency on the new functions before retrying rollback.';
    END LOOP;

    FOR func_name IN
        SELECT proname FROM pg_catalog.pg_proc WHERE oid = ANY (func_oids) ORDER BY oid DESC
    LOOP
        EXECUTE pg_catalog.format('DROP FUNCTION pg_catalog.%I(pg_catalog.text)', func_name);
    END LOOP;
END $$;
