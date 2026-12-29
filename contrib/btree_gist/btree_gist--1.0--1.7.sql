-- Load through CREATE/ALTER EXTENSION only.
\echo Use CREATE/ALTER EXTENSION btree_gist to load this file. \quit

-- Preserve support-function OIDs and existing index dependencies.
UPDATE pg_catalog.pg_proc SET prorettype='float8'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['internal'::pg_catalog.regtype::pg_catalog.oid,'oid'::pg_catalog.regtype::pg_catalog.oid,'int2'::pg_catalog.regtype::pg_catalog.oid,'oid'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=5 WHERE oid='gbt_oid_distance(internal,oid,int2,oid)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='gbtreekey8'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['internal'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=2 WHERE oid='gbt_oid_union(bytea,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='internal'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['gbtreekey8'::pg_catalog.regtype::pg_catalog.oid,'gbtreekey8'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=3 WHERE oid='gbt_oid_same(internal,internal,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='float8'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['internal'::pg_catalog.regtype::pg_catalog.oid,'int2'::pg_catalog.regtype::pg_catalog.oid,'int2'::pg_catalog.regtype::pg_catalog.oid,'oid'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=5 WHERE oid='gbt_int2_distance(internal,int2,int2,oid)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='gbtreekey4'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['internal'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=2 WHERE oid='gbt_int2_union(bytea,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='internal'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['gbtreekey4'::pg_catalog.regtype::pg_catalog.oid,'gbtreekey4'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=3 WHERE oid='gbt_int2_same(internal,internal,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='float8'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['internal'::pg_catalog.regtype::pg_catalog.oid,'int4'::pg_catalog.regtype::pg_catalog.oid,'int2'::pg_catalog.regtype::pg_catalog.oid,'oid'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=5 WHERE oid='gbt_int4_distance(internal,int4,int2,oid)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='gbtreekey8'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['internal'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=2 WHERE oid='gbt_int4_union(bytea,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='internal'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['gbtreekey8'::pg_catalog.regtype::pg_catalog.oid,'gbtreekey8'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=3 WHERE oid='gbt_int4_same(internal,internal,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='float8'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['internal'::pg_catalog.regtype::pg_catalog.oid,'int8'::pg_catalog.regtype::pg_catalog.oid,'int2'::pg_catalog.regtype::pg_catalog.oid,'oid'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=5 WHERE oid='gbt_int8_distance(internal,int8,int2,oid)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='gbtreekey16'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['internal'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=2 WHERE oid='gbt_int8_union(bytea,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='internal'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['gbtreekey16'::pg_catalog.regtype::pg_catalog.oid,'gbtreekey16'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=3 WHERE oid='gbt_int8_same(internal,internal,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='float8'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['internal'::pg_catalog.regtype::pg_catalog.oid,'float4'::pg_catalog.regtype::pg_catalog.oid,'int2'::pg_catalog.regtype::pg_catalog.oid,'oid'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=5 WHERE oid='gbt_float4_distance(internal,float4,int2,oid)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='gbtreekey8'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['internal'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=2 WHERE oid='gbt_float4_union(bytea,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='internal'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['gbtreekey8'::pg_catalog.regtype::pg_catalog.oid,'gbtreekey8'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=3 WHERE oid='gbt_float4_same(internal,internal,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='float8'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['internal'::pg_catalog.regtype::pg_catalog.oid,'float8'::pg_catalog.regtype::pg_catalog.oid,'int2'::pg_catalog.regtype::pg_catalog.oid,'oid'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=5 WHERE oid='gbt_float8_distance(internal,float8,int2,oid)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='gbtreekey16'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['internal'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=2 WHERE oid='gbt_float8_union(bytea,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='internal'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['gbtreekey16'::pg_catalog.regtype::pg_catalog.oid,'gbtreekey16'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=3 WHERE oid='gbt_float8_same(internal,internal,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='float8'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['internal'::pg_catalog.regtype::pg_catalog.oid,'timestamp'::pg_catalog.regtype::pg_catalog.oid,'int2'::pg_catalog.regtype::pg_catalog.oid,'oid'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=5 WHERE oid='gbt_ts_distance(internal,timestamp,int2,oid)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='float8'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['internal'::pg_catalog.regtype::pg_catalog.oid,'timestamptz'::pg_catalog.regtype::pg_catalog.oid,'int2'::pg_catalog.regtype::pg_catalog.oid,'oid'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=5 WHERE oid='gbt_tstz_distance(internal,timestamptz,int2,oid)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='gbtreekey16'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['internal'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=2 WHERE oid='gbt_ts_union(bytea,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='internal'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['gbtreekey16'::pg_catalog.regtype::pg_catalog.oid,'gbtreekey16'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=3 WHERE oid='gbt_ts_same(internal,internal,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='float8'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['internal'::pg_catalog.regtype::pg_catalog.oid,'time'::pg_catalog.regtype::pg_catalog.oid,'int2'::pg_catalog.regtype::pg_catalog.oid,'oid'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=5 WHERE oid='gbt_time_distance(internal,time,int2,oid)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='gbtreekey16'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['internal'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=2 WHERE oid='gbt_time_union(bytea,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='internal'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['gbtreekey16'::pg_catalog.regtype::pg_catalog.oid,'gbtreekey16'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=3 WHERE oid='gbt_time_same(internal,internal,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='float8'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['internal'::pg_catalog.regtype::pg_catalog.oid,'pg_catalog."date"'::pg_catalog.regtype::pg_catalog.oid,'int2'::pg_catalog.regtype::pg_catalog.oid,'oid'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=5 WHERE oid='gbt_date_distance(internal,pg_catalog."date",int2,oid)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='gbtreekey8'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['internal'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=2 WHERE oid='gbt_date_union(bytea,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='internal'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['gbtreekey8'::pg_catalog.regtype::pg_catalog.oid,'gbtreekey8'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=3 WHERE oid='gbt_date_same(internal,internal,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='float8'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['internal'::pg_catalog.regtype::pg_catalog.oid,'interval'::pg_catalog.regtype::pg_catalog.oid,'int2'::pg_catalog.regtype::pg_catalog.oid,'oid'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=5 WHERE oid='gbt_intv_distance(internal,interval,int2,oid)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='gbtreekey32'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['internal'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=2 WHERE oid='gbt_intv_union(bytea,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='internal'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['gbtreekey32'::pg_catalog.regtype::pg_catalog.oid,'gbtreekey32'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=3 WHERE oid='gbt_intv_same(internal,internal,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='float8'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['internal'::pg_catalog.regtype::pg_catalog.oid,'money'::pg_catalog.regtype::pg_catalog.oid,'int2'::pg_catalog.regtype::pg_catalog.oid,'oid'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=5 WHERE oid='gbt_cash_distance(internal,money,int2,oid)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='gbtreekey16'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['internal'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=2 WHERE oid='gbt_cash_union(bytea,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='internal'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['gbtreekey16'::pg_catalog.regtype::pg_catalog.oid,'gbtreekey16'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=3 WHERE oid='gbt_cash_same(internal,internal,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='gbtreekey16'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['internal'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=2 WHERE oid='gbt_macad_union(bytea,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='internal'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['gbtreekey16'::pg_catalog.regtype::pg_catalog.oid,'gbtreekey16'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=3 WHERE oid='gbt_macad_same(internal,internal,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='gbtreekey_var'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['internal'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=2 WHERE oid='gbt_text_union(bytea,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='internal'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['gbtreekey_var'::pg_catalog.regtype::pg_catalog.oid,'gbtreekey_var'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=3 WHERE oid='gbt_text_same(internal,internal,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='gbtreekey_var'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['internal'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=2 WHERE oid='gbt_bytea_union(bytea,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='internal'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['gbtreekey_var'::pg_catalog.regtype::pg_catalog.oid,'gbtreekey_var'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=3 WHERE oid='gbt_bytea_same(internal,internal,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='gbtreekey_var'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['internal'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=2 WHERE oid='gbt_numeric_union(bytea,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='internal'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['gbtreekey_var'::pg_catalog.regtype::pg_catalog.oid,'gbtreekey_var'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=3 WHERE oid='gbt_numeric_same(internal,internal,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='gbtreekey_var'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['internal'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=2 WHERE oid='gbt_bit_union(bytea,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='internal'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['gbtreekey_var'::pg_catalog.regtype::pg_catalog.oid,'gbtreekey_var'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=3 WHERE oid='gbt_bit_same(internal,internal,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='gbtreekey16'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['internal'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=2 WHERE oid='gbt_inet_union(bytea,internal)'::pg_catalog.regprocedure;
UPDATE pg_catalog.pg_proc SET prorettype='internal'::pg_catalog.regtype, proargtypes=pg_catalog.array_to_string(ARRAY['gbtreekey16'::pg_catalog.regtype::pg_catalog.oid,'gbtreekey16'::pg_catalog.regtype::pg_catalog.oid,'internal'::pg_catalog.regtype::pg_catalog.oid],' ')::pg_catalog.oidvector, pronargs=3 WHERE oid='gbt_inet_same(internal,internal,internal)'::pg_catalog.regprocedure;


-- Index-only scan support new in 9.5.
CREATE FUNCTION gbt_oid_fetch(internal)
RETURNS internal
AS 'MODULE_PATHNAME'
LANGUAGE C IMMUTABLE STRICT;

CREATE FUNCTION gbt_int2_fetch(internal)
RETURNS internal
AS 'MODULE_PATHNAME'
LANGUAGE C IMMUTABLE STRICT;

CREATE FUNCTION gbt_int4_fetch(internal)
RETURNS internal
AS 'MODULE_PATHNAME'
LANGUAGE C IMMUTABLE STRICT;

CREATE FUNCTION gbt_int8_fetch(internal)
RETURNS internal
AS 'MODULE_PATHNAME'
LANGUAGE C IMMUTABLE STRICT;

CREATE FUNCTION gbt_float4_fetch(internal)
RETURNS internal
AS 'MODULE_PATHNAME'
LANGUAGE C IMMUTABLE STRICT;

CREATE FUNCTION gbt_float8_fetch(internal)
RETURNS internal
AS 'MODULE_PATHNAME'
LANGUAGE C IMMUTABLE STRICT;

CREATE FUNCTION gbt_ts_fetch(internal)
RETURNS internal
AS 'MODULE_PATHNAME'
LANGUAGE C IMMUTABLE STRICT;

CREATE FUNCTION gbt_time_fetch(internal)
RETURNS internal
AS 'MODULE_PATHNAME'
LANGUAGE C IMMUTABLE STRICT;

CREATE FUNCTION gbt_date_fetch(internal)
RETURNS internal
AS 'MODULE_PATHNAME'
LANGUAGE C IMMUTABLE STRICT;

CREATE FUNCTION gbt_intv_fetch(internal)
RETURNS internal
AS 'MODULE_PATHNAME'
LANGUAGE C IMMUTABLE STRICT;

CREATE FUNCTION gbt_cash_fetch(internal)
RETURNS internal
AS 'MODULE_PATHNAME'
LANGUAGE C IMMUTABLE STRICT;

CREATE FUNCTION gbt_macad_fetch(internal)
RETURNS internal
AS 'MODULE_PATHNAME'
LANGUAGE C IMMUTABLE STRICT;

CREATE FUNCTION gbt_var_fetch(internal)
RETURNS internal
AS 'MODULE_PATHNAME'
LANGUAGE C IMMUTABLE STRICT;



-- Add support for indexing UUID columns

-- define the GiST support methods
CREATE FUNCTION gbt_uuid_consistent(internal,uuid,int2,oid,internal)
RETURNS bool
AS 'MODULE_PATHNAME'
LANGUAGE C IMMUTABLE STRICT;

CREATE FUNCTION gbt_uuid_fetch(internal)
RETURNS internal
AS 'MODULE_PATHNAME'
LANGUAGE C IMMUTABLE STRICT;

CREATE FUNCTION gbt_uuid_compress(internal)
RETURNS internal
AS 'MODULE_PATHNAME'
LANGUAGE C IMMUTABLE STRICT;

CREATE FUNCTION gbt_uuid_penalty(internal,internal,internal)
RETURNS internal
AS 'MODULE_PATHNAME'
LANGUAGE C IMMUTABLE STRICT;

CREATE FUNCTION gbt_uuid_picksplit(internal, internal)
RETURNS internal
AS 'MODULE_PATHNAME'
LANGUAGE C IMMUTABLE STRICT;

CREATE FUNCTION gbt_uuid_union(internal, internal)
RETURNS gbtreekey32
AS 'MODULE_PATHNAME'
LANGUAGE C IMMUTABLE STRICT;

CREATE FUNCTION gbt_uuid_same(gbtreekey32, gbtreekey32, internal)
RETURNS internal
AS 'MODULE_PATHNAME'
LANGUAGE C IMMUTABLE STRICT;

-- Create the operator class
CREATE OPERATOR CLASS gist_uuid_ops
DEFAULT FOR TYPE uuid USING gist
AS
	OPERATOR	1	<   ,
	OPERATOR	2	<=  ,
	OPERATOR	3	=   ,
	OPERATOR	4	>=  ,
	OPERATOR	5	>   ,
	FUNCTION	1	gbt_uuid_consistent (internal, uuid, int2, oid, internal),
	FUNCTION	2	gbt_uuid_union (internal, internal),
	FUNCTION	3	gbt_uuid_compress (internal),
	FUNCTION	4	gbt_decompress (internal),
	FUNCTION	5	gbt_uuid_penalty (internal, internal, internal),
	FUNCTION	6	gbt_uuid_picksplit (internal, internal),
	FUNCTION	7	gbt_uuid_same (gbtreekey32, gbtreekey32, internal),
	STORAGE		gbtreekey32;

-- These are "loose" in the opfamily for consistency with the rest of btree_gist
ALTER OPERATOR FAMILY gist_uuid_ops USING gist ADD
	OPERATOR	6	<>  (uuid, uuid)  ;


--
--
--
-- enum ops
--
--
--
-- define the GiST support methods
CREATE FUNCTION gbt_enum_consistent(internal,anyenum,int2,oid,internal)
RETURNS bool
AS 'MODULE_PATHNAME'
LANGUAGE C IMMUTABLE STRICT;

CREATE FUNCTION gbt_enum_compress(internal)
RETURNS internal
AS 'MODULE_PATHNAME'
LANGUAGE C IMMUTABLE STRICT;

CREATE FUNCTION gbt_enum_fetch(internal)
RETURNS internal
AS 'MODULE_PATHNAME'
LANGUAGE C IMMUTABLE STRICT;

CREATE FUNCTION gbt_enum_penalty(internal,internal,internal)
RETURNS internal
AS 'MODULE_PATHNAME'
LANGUAGE C IMMUTABLE STRICT;

CREATE FUNCTION gbt_enum_picksplit(internal, internal)
RETURNS internal
AS 'MODULE_PATHNAME'
LANGUAGE C IMMUTABLE STRICT;

CREATE FUNCTION gbt_enum_union(internal, internal)
RETURNS gbtreekey8
AS 'MODULE_PATHNAME'
LANGUAGE C IMMUTABLE STRICT;

CREATE FUNCTION gbt_enum_same(gbtreekey8, gbtreekey8, internal)
RETURNS internal
AS 'MODULE_PATHNAME'
LANGUAGE C IMMUTABLE STRICT;

-- Create the operator class
CREATE OPERATOR CLASS gist_enum_ops
DEFAULT FOR TYPE anyenum USING gist
AS
	OPERATOR	1	<  ,
	OPERATOR	2	<= ,
	OPERATOR	3	=  ,
	OPERATOR	4	>= ,
	OPERATOR	5	>  ,
	FUNCTION	1	gbt_enum_consistent (internal, anyenum, int2, oid, internal),
	FUNCTION	2	gbt_enum_union (internal, internal),
	FUNCTION	3	gbt_enum_compress (internal),
	FUNCTION	4	gbt_decompress (internal),
	FUNCTION	5	gbt_enum_penalty (internal, internal, internal),
	FUNCTION	6	gbt_enum_picksplit (internal, internal),
	FUNCTION	7	gbt_enum_same (gbtreekey8, gbtreekey8, internal),
	STORAGE		gbtreekey8;

ALTER OPERATOR FAMILY gist_enum_ops USING gist ADD
	OPERATOR	6	<> (anyenum, anyenum)  ;


-- This upgrade scripts add support for bool.
CREATE TYPE gbtreekey2;

CREATE FUNCTION gbtreekey2_in(cstring)
RETURNS gbtreekey2
AS 'MODULE_PATHNAME', 'gbtreekey_in'
LANGUAGE C IMMUTABLE STRICT;

CREATE FUNCTION gbtreekey2_out(gbtreekey2)
RETURNS cstring
AS 'MODULE_PATHNAME', 'gbtreekey_out'
LANGUAGE C IMMUTABLE STRICT;

CREATE TYPE gbtreekey2 (
	INTERNALLENGTH = 2,
	INPUT  = gbtreekey2_in,
	OUTPUT = gbtreekey2_out
);

-- Define the GiST support methods
CREATE FUNCTION gbt_bool_consistent(internal,bool,int2,oid,internal)
RETURNS bool
AS 'MODULE_PATHNAME'
LANGUAGE C IMMUTABLE STRICT;

CREATE FUNCTION gbt_bool_compress(internal)
RETURNS internal
AS 'MODULE_PATHNAME'
LANGUAGE C IMMUTABLE STRICT;

CREATE FUNCTION gbt_bool_fetch(internal)
RETURNS internal
AS 'MODULE_PATHNAME'
LANGUAGE C IMMUTABLE STRICT;

CREATE FUNCTION gbt_bool_penalty(internal,internal,internal)
RETURNS internal
AS 'MODULE_PATHNAME'
LANGUAGE C IMMUTABLE STRICT;

CREATE FUNCTION gbt_bool_picksplit(internal, internal)
RETURNS internal
AS 'MODULE_PATHNAME'
LANGUAGE C IMMUTABLE STRICT;

CREATE FUNCTION gbt_bool_union(internal, internal)
RETURNS gbtreekey2
AS 'MODULE_PATHNAME'
LANGUAGE C IMMUTABLE STRICT;

CREATE FUNCTION gbt_bool_same(gbtreekey2, gbtreekey2, internal)
RETURNS internal
AS 'MODULE_PATHNAME'
LANGUAGE C IMMUTABLE STRICT;

-- Create the operator class
CREATE OPERATOR CLASS gist_bool_ops
DEFAULT FOR TYPE bool USING gist
AS
	OPERATOR	1	<  ,
	OPERATOR	2	<= ,
	OPERATOR	3	=  ,
	OPERATOR	4	>= ,
	OPERATOR	5	>  ,
	OPERATOR	6	<> ,
	FUNCTION	1	gbt_bool_consistent (internal, bool, int2, oid, internal),
	FUNCTION	2	gbt_bool_union (internal, internal),
	FUNCTION	3	gbt_bool_compress (internal),
	FUNCTION	4	gbt_decompress (internal),
	FUNCTION	5	gbt_bool_penalty (internal, internal, internal),
	FUNCTION	6	gbt_bool_picksplit (internal, internal),
	FUNCTION	7	gbt_bool_same (gbtreekey2, gbtreekey2, internal),
	STORAGE		gbtreekey2;
