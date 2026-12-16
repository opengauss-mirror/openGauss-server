-- Load through CREATE/ALTER EXTENSION only.
\echo Use CREATE/ALTER EXTENSION btree_gist to load this file. \quit

-- Reject external dependencies before removing any new objects.
DO $$ BEGIN
 IF EXISTS (
 SELECT 1 FROM pg_catalog.pg_depend d
 JOIN pg_catalog.pg_opclass c ON d.refclassid='pg_catalog.pg_opclass'::regclass AND c.oid=d.refobjid
 JOIN pg_catalog.pg_extension e ON e.extname='btree_gist' AND e.extnamespace=c.opcnamespace
 WHERE d.classid='pg_catalog.pg_class'::regclass AND c.opcname IN ('gist_uuid_ops','gist_enum_ops','gist_bool_ops')) THEN
 RAISE EXCEPTION USING ERRCODE='2BP01', MESSAGE='drop indexes using new btree_gist operator classes before downgrading';
 END IF;
 IF EXISTS (
 SELECT 1 FROM pg_catalog.pg_depend d
 JOIN pg_catalog.pg_depend m ON m.classid=d.refclassid AND m.objid=d.refobjid
 JOIN pg_catalog.pg_proc p ON m.classid='pg_catalog.pg_proc'::regclass AND p.oid=m.objid
 JOIN pg_catalog.pg_extension e ON m.refclassid='pg_catalog.pg_extension'::regclass AND m.refobjid=e.oid
 WHERE e.extname='btree_gist' AND m.deptype='e' AND d.classid='pg_catalog.pg_rewrite'::regclass
 AND p.proname IN ('gbt_oid_fetch','gbt_var_fetch','gbt_int2_fetch','gbt_int4_fetch','gbt_int8_fetch','gbt_float4_fetch','gbt_float8_fetch','gbt_ts_fetch','gbt_time_fetch','gbt_date_fetch','gbt_intv_fetch','gbt_cash_fetch','gbt_macad_fetch','gbt_uuid_consistent','gbt_uuid_fetch','gbt_uuid_compress','gbt_uuid_penalty','gbt_uuid_picksplit','gbt_uuid_union','gbt_uuid_same','gbt_enum_consistent','gbt_enum_compress','gbt_enum_fetch','gbt_enum_penalty','gbt_enum_picksplit','gbt_enum_union','gbt_enum_same','gbtreekey2_in','gbtreekey2_out','gbt_bool_consistent','gbt_bool_compress','gbt_bool_fetch','gbt_bool_penalty','gbt_bool_picksplit','gbt_bool_union','gbt_bool_same')) THEN
 RAISE EXCEPTION USING ERRCODE='2BP01', MESSAGE='cannot downgrade btree_gist while views depend on new functions';
 END IF;
END $$;
DO $$ BEGIN
 IF EXISTS (SELECT 1 FROM pg_catalog.pg_depend d
 JOIN pg_catalog.pg_type t ON d.refclassid='pg_catalog.pg_type'::regclass AND d.refobjid=t.oid
 JOIN pg_catalog.pg_extension e ON e.extname='btree_gist' AND e.extnamespace=t.typnamespace
 WHERE t.typname IN ('gbtreekey2','_gbtreekey2') AND d.deptype='n'
 AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend m
 WHERE m.classid=d.classid AND m.objid=d.objid AND m.deptype='e'
 AND m.refclassid='pg_catalog.pg_extension'::regclass AND m.refobjid=e.oid)) THEN
 RAISE EXCEPTION USING ERRCODE='2BP01', MESSAGE='cannot downgrade btree_gist while user objects depend on gbtreekey2';
 END IF;
END $$;
DROP OPERATOR CLASS gist_uuid_ops USING gist;
DROP OPERATOR FAMILY gist_uuid_ops USING gist;
DROP OPERATOR CLASS gist_enum_ops USING gist;
DROP OPERATOR FAMILY gist_enum_ops USING gist;
DROP OPERATOR CLASS gist_bool_ops USING gist;
DROP OPERATOR FAMILY gist_bool_ops USING gist;
DROP FUNCTION gbt_oid_fetch(internal);
DROP FUNCTION gbt_var_fetch(internal);
DROP FUNCTION gbt_int2_fetch(internal);
DROP FUNCTION gbt_int4_fetch(internal);
DROP FUNCTION gbt_int8_fetch(internal);
DROP FUNCTION gbt_float4_fetch(internal);
DROP FUNCTION gbt_float8_fetch(internal);
DROP FUNCTION gbt_ts_fetch(internal);
DROP FUNCTION gbt_time_fetch(internal);
DROP FUNCTION gbt_date_fetch(internal);
DROP FUNCTION gbt_intv_fetch(internal);
DROP FUNCTION gbt_cash_fetch(internal);
DROP FUNCTION gbt_macad_fetch(internal);
DROP FUNCTION gbt_uuid_consistent(internal,uuid,int2,oid,internal);
DROP FUNCTION gbt_uuid_fetch(internal);
DROP FUNCTION gbt_uuid_compress(internal);
DROP FUNCTION gbt_uuid_penalty(internal,internal,internal);
DROP FUNCTION gbt_uuid_picksplit(internal,internal);
DROP FUNCTION gbt_uuid_union(internal,internal);
DROP FUNCTION gbt_uuid_same(gbtreekey32,gbtreekey32,internal);
DROP FUNCTION gbt_enum_consistent(internal,anyenum,int2,oid,internal);
DROP FUNCTION gbt_enum_compress(internal);
DROP FUNCTION gbt_enum_fetch(internal);
DROP FUNCTION gbt_enum_penalty(internal,internal,internal);
DROP FUNCTION gbt_enum_picksplit(internal,internal);
DROP FUNCTION gbt_enum_union(internal,internal);
DROP FUNCTION gbt_enum_same(gbtreekey8,gbtreekey8,internal);
DROP FUNCTION gbt_bool_consistent(internal,bool,int2,oid,internal);
DROP FUNCTION gbt_bool_compress(internal);
DROP FUNCTION gbt_bool_fetch(internal);
DROP FUNCTION gbt_bool_penalty(internal,internal,internal);
DROP FUNCTION gbt_bool_picksplit(internal,internal);
DROP FUNCTION gbt_bool_union(internal,internal);
DROP FUNCTION gbt_bool_same(gbtreekey2,gbtreekey2,internal);
-- Guarded CASCADE removes only this type and its extension-owned I/O functions.
DROP TYPE gbtreekey2 CASCADE;
-- Preserve support-function OIDs and existing index dependencies.
UPDATE pg_catalog.pg_proc SET prorettype='float8'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['internal'::pg_catalog.regtype::pg_catalog.oid,'oid'::pg_catalog.regtype::pg_catalog.oid,'int2'::pg_catalog.regtype::pg_catalog.oid,'oid'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=4 WHERE oid='gbt_oid_distance(internal,oid,int2,oid,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='gbtreekey8'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['bytea'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=2 WHERE oid='gbt_oid_union(internal,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='internal'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['internal'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=3 WHERE oid='gbt_oid_same(gbtreekey8,gbtreekey8,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='float8'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['internal'::pg_catalog.regtype::pg_catalog.oid,'int2'::pg_catalog.regtype::pg_catalog.oid,'int2'::pg_catalog.regtype::pg_catalog.oid,'oid'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=4 WHERE oid='gbt_int2_distance(internal,int2,int2,oid,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='gbtreekey4'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['bytea'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=2 WHERE oid='gbt_int2_union(internal,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='internal'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['internal'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=3 WHERE oid='gbt_int2_same(gbtreekey4,gbtreekey4,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='float8'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['internal'::pg_catalog.regtype::pg_catalog.oid,'int4'::pg_catalog.regtype::pg_catalog.oid,'int2'::pg_catalog.regtype::pg_catalog.oid,'oid'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=4 WHERE oid='gbt_int4_distance(internal,int4,int2,oid,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='gbtreekey8'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['bytea'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=2 WHERE oid='gbt_int4_union(internal,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='internal'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['internal'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=3 WHERE oid='gbt_int4_same(gbtreekey8,gbtreekey8,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='float8'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['internal'::pg_catalog.regtype::pg_catalog.oid,'int8'::pg_catalog.regtype::pg_catalog.oid,'int2'::pg_catalog.regtype::pg_catalog.oid,'oid'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=4 WHERE oid='gbt_int8_distance(internal,int8,int2,oid,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='gbtreekey16'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['bytea'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=2 WHERE oid='gbt_int8_union(internal,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='internal'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['internal'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=3 WHERE oid='gbt_int8_same(gbtreekey16,gbtreekey16,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='float8'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['internal'::pg_catalog.regtype::pg_catalog.oid,'float4'::pg_catalog.regtype::pg_catalog.oid,'int2'::pg_catalog.regtype::pg_catalog.oid,'oid'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=4 WHERE oid='gbt_float4_distance(internal,float4,int2,oid,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='gbtreekey8'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['bytea'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=2 WHERE oid='gbt_float4_union(internal,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='internal'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['internal'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=3 WHERE oid='gbt_float4_same(gbtreekey8,gbtreekey8,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='float8'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['internal'::pg_catalog.regtype::pg_catalog.oid,'float8'::pg_catalog.regtype::pg_catalog.oid,'int2'::pg_catalog.regtype::pg_catalog.oid,'oid'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=4 WHERE oid='gbt_float8_distance(internal,float8,int2,oid,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='gbtreekey16'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['bytea'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=2 WHERE oid='gbt_float8_union(internal,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='internal'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['internal'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=3 WHERE oid='gbt_float8_same(gbtreekey16,gbtreekey16,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='float8'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['internal'::pg_catalog.regtype::pg_catalog.oid,'timestamp'::pg_catalog.regtype::pg_catalog.oid,'int2'::pg_catalog.regtype::pg_catalog.oid,'oid'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=4 WHERE oid='gbt_ts_distance(internal,timestamp,int2,oid,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='float8'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['internal'::pg_catalog.regtype::pg_catalog.oid,'timestamptz'::pg_catalog.regtype::pg_catalog.oid,'int2'::pg_catalog.regtype::pg_catalog.oid,'oid'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=4 WHERE oid='gbt_tstz_distance(internal,timestamptz,int2,oid,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='gbtreekey16'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['bytea'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=2 WHERE oid='gbt_ts_union(internal,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='internal'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['internal'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=3 WHERE oid='gbt_ts_same(gbtreekey16,gbtreekey16,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='float8'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['internal'::pg_catalog.regtype::pg_catalog.oid,'time'::pg_catalog.regtype::pg_catalog.oid,'int2'::pg_catalog.regtype::pg_catalog.oid,'oid'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=4 WHERE oid='gbt_time_distance(internal,time,int2,oid,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='gbtreekey16'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['bytea'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=2 WHERE oid='gbt_time_union(internal,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='internal'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['internal'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=3 WHERE oid='gbt_time_same(gbtreekey16,gbtreekey16,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='float8'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['internal'::pg_catalog.regtype::pg_catalog.oid,'pg_catalog."date"'::pg_catalog.regtype::pg_catalog.oid,'int2'::pg_catalog.regtype::pg_catalog.oid,'oid'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=4 WHERE oid='gbt_date_distance(internal,pg_catalog."date",int2,oid,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='gbtreekey8'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['bytea'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=2 WHERE oid='gbt_date_union(internal,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='internal'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['internal'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=3 WHERE oid='gbt_date_same(gbtreekey8,gbtreekey8,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='float8'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['internal'::pg_catalog.regtype::pg_catalog.oid,'interval'::pg_catalog.regtype::pg_catalog.oid,'int2'::pg_catalog.regtype::pg_catalog.oid,'oid'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=4 WHERE oid='gbt_intv_distance(internal,interval,int2,oid,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='gbtreekey32'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['bytea'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=2 WHERE oid='gbt_intv_union(internal,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='internal'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['internal'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=3 WHERE oid='gbt_intv_same(gbtreekey32,gbtreekey32,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='float8'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['internal'::pg_catalog.regtype::pg_catalog.oid,'money'::pg_catalog.regtype::pg_catalog.oid,'int2'::pg_catalog.regtype::pg_catalog.oid,'oid'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=4 WHERE oid='gbt_cash_distance(internal,money,int2,oid,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='gbtreekey8'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['bytea'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=2 WHERE oid='gbt_cash_union(internal,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='internal'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['internal'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=3 WHERE oid='gbt_cash_same(gbtreekey16,gbtreekey16,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='gbtreekey16'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['bytea'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=2 WHERE oid='gbt_macad_union(internal,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='internal'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['internal'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=3 WHERE oid='gbt_macad_same(gbtreekey16,gbtreekey16,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='gbtreekey_var'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['bytea'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=2 WHERE oid='gbt_text_union(internal,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='internal'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['internal'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=3 WHERE oid='gbt_text_same(gbtreekey_var,gbtreekey_var,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='gbtreekey_var'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['bytea'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=2 WHERE oid='gbt_bytea_union(internal,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='internal'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['internal'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=3 WHERE oid='gbt_bytea_same(gbtreekey_var,gbtreekey_var,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='gbtreekey_var'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['bytea'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=2 WHERE oid='gbt_numeric_union(internal,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='internal'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['internal'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=3 WHERE oid='gbt_numeric_same(gbtreekey_var,gbtreekey_var,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='gbtreekey_var'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['bytea'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=2 WHERE oid='gbt_bit_union(internal,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='internal'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['internal'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=3 WHERE oid='gbt_bit_same(gbtreekey_var,gbtreekey_var,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='gbtreekey16'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['bytea'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=2 WHERE oid='gbt_inet_union(internal,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='internal'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['internal'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=3 WHERE oid='gbt_inet_same(gbtreekey16,gbtreekey16,internal)'::pg_catalog.regprocedure;
