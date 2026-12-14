-- Load through CREATE/ALTER EXTENSION only.
\echo Use CREATE/ALTER EXTENSION btree_gin to load this file. \quit

-- Native DROP FUNCTION may invalidate views; reject those dependencies first.
DO $$ BEGIN
 IF EXISTS (SELECT 1 FROM pg_catalog.pg_depend d
 JOIN pg_catalog.pg_depend m ON m.classid=d.refclassid AND m.objid=d.refobjid
 JOIN pg_catalog.pg_proc p ON m.classid='pg_catalog.pg_proc'::regclass AND p.oid=m.objid
 JOIN pg_catalog.pg_extension e ON m.refclassid='pg_catalog.pg_extension'::regclass AND m.refobjid=e.oid
 WHERE e.extname='btree_gin' AND m.deptype='e' AND d.classid='pg_catalog.pg_rewrite'::regclass
 AND p.proname IN ('gin_extract_value_anyenum','gin_compare_prefix_anyenum','gin_extract_query_anyenum','gin_enum_cmp','gin_extract_value_uuid','gin_compare_prefix_uuid','gin_extract_query_uuid','gin_extract_value_name','gin_compare_prefix_name','gin_extract_query_name','gin_extract_value_bool','gin_compare_prefix_bool','gin_extract_query_bool','gin_extract_value_bpchar','gin_compare_prefix_bpchar','gin_extract_query_bpchar')) THEN
 RAISE EXCEPTION USING ERRCODE='2BP01', MESSAGE='cannot downgrade btree_gin while views depend on new support functions';
 END IF;
END $$;
-- RESTRICT preserves other external index/routine dependencies.
DROP OPERATOR CLASS date_ops USING gin;
DROP OPERATOR FAMILY date_ops USING gin;
DROP OPERATOR CLASS enum_ops USING gin;
DROP OPERATOR FAMILY enum_ops USING gin;
DROP OPERATOR CLASS uuid_ops USING gin;
DROP OPERATOR FAMILY uuid_ops USING gin;
DROP OPERATOR CLASS name_ops USING gin;
DROP OPERATOR FAMILY name_ops USING gin;
DROP OPERATOR CLASS bool_ops USING gin;
DROP OPERATOR FAMILY bool_ops USING gin;
DROP OPERATOR CLASS bpchar_ops USING gin;
DROP OPERATOR FAMILY bpchar_ops USING gin;
DROP FUNCTION gin_extract_value_anyenum(anyenum, internal);
DROP FUNCTION gin_compare_prefix_anyenum(anyenum, anyenum, int2, internal);
DROP FUNCTION gin_extract_query_anyenum(anyenum, internal, int2, internal, internal);
DROP FUNCTION gin_enum_cmp(anyenum, anyenum);
DROP FUNCTION gin_extract_value_uuid(uuid, internal);
DROP FUNCTION gin_compare_prefix_uuid(uuid, uuid, int2, internal);
DROP FUNCTION gin_extract_query_uuid(uuid, internal, int2, internal, internal);
DROP FUNCTION gin_extract_value_name(name, internal);
DROP FUNCTION gin_compare_prefix_name(name, name, int2, internal);
DROP FUNCTION gin_extract_query_name(name, internal, int2, internal, internal);
DROP FUNCTION gin_extract_value_bool(bool, internal);
DROP FUNCTION gin_compare_prefix_bool(bool, bool, int2, internal);
DROP FUNCTION gin_extract_query_bool(bool, internal, int2, internal, internal);
DROP FUNCTION gin_extract_value_bpchar(bpchar, internal);
DROP FUNCTION gin_compare_prefix_bpchar(bpchar, bpchar, int2, internal);
DROP FUNCTION gin_extract_query_bpchar(bpchar, internal, int2, internal, internal);
