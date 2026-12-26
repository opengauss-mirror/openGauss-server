\pset format unaligned
BEGIN;
SET LOCAL client_min_messages = warning;
CREATE SCHEMA to_reg_pkg;
SET LOCAL search_path = to_reg_pkg;

-- A package can qualify a function, including in a three-part name.
CREATE PACKAGE probe_pkg AS
    TYPE rec_t IS RECORD(id int);
    FUNCTION get_rec(r IN rec_t) RETURN int;
    FUNCTION get_id(i int) RETURN int;
END probe_pkg;
/
CREATE PACKAGE BODY probe_pkg AS
    FUNCTION get_rec(r IN rec_t) RETURN int IS
    BEGIN
        RETURN r.id;
    END;
    FUNCTION get_id(i int) RETURN int IS
    BEGIN
        RETURN i;
    END;
END probe_pkg;
/
SELECT to_regproc('probe_pkg.get_id')::oid = oid AS by_name,
       to_regprocedure('probe_pkg.get_id(int)')::oid = oid AS by_signature,
       to_regprocedure('to_reg_pkg.probe_pkg.get_id(int)')::oid = oid AS qualified,
       to_regprocedure(format('%I.to_reg_pkg.probe_pkg.get_id(int)', current_database()))::oid = oid AS local_db,
       to_regprocedure('probe_pkg.get_id(bigint)') IS NULL AS no_cast
FROM pg_proc WHERE pronamespace = to_regnamespace('to_reg_pkg') AND proname = 'get_id';

-- Resolve a real member and its exact signature through the package.
SELECT to_regtype('probe_pkg.rec_t')::oid = proargtypes[0] AS member_type,
       to_regtype('to_reg_pkg.probe_pkg.rec_t')::oid = proargtypes[0] AS qualified_type,
       to_regtype(format('%I.to_reg_pkg.probe_pkg.rec_t', current_database()))::oid = proargtypes[0] AS local_db,
       to_regprocedure('probe_pkg.get_rec(probe_pkg.rec_t)')::oid = oid AS member_signature
FROM pg_proc WHERE pronamespace = to_regnamespace('to_reg_pkg') AND proname = 'get_rec';

-- Missing members must not resolve to built-in types or row types on the search path.
CREATE TABLE outer_row (id int);
SELECT to_regtype('probe_pkg.int4') IS NULL AS no_builtin,
       to_regtype('probe_pkg.int4[]') IS NULL AS no_array,
       to_regtypemod('probe_pkg.varchar(3)') IS NULL AS no_modifier,
       to_regtype('probe_pkg.outer_row') IS NULL AS no_row,
       to_regtype('to_reg_pkg.probe_pkg.outer_row') IS NULL AS no_qualified_row,
       to_regprocedure('abs(probe_pkg.int4)') IS NULL AS no_function,
       to_regoperator('+(probe_pkg.int4,int4)') IS NULL AS no_operator;

-- Even a fully qualified package member must not fall back to a schema synonym.
CREATE SYNONYM outer_alias FOR to_reg_pkg.outer_row;
SELECT to_regtype('to_reg_pkg.outer_alias') = 'outer_row'::regtype AS schema_synonym,
       to_regtype('to_reg_pkg.probe_pkg.outer_alias') IS NULL AS no_synonym,
       to_regtype(format('%I.to_reg_pkg.probe_pkg.outer_alias', current_database())) IS NULL AS no_local_synonym;

-- Object type qualifiers select methods, never unrelated functions or argument types.
CREATE TYPE probe_obj AS OBJECT(id int,
    STATIC FUNCTION read_id(i int) RETURN int,
    MEMBER FUNCTION get_value() RETURN int);
CREATE TYPE BODY probe_obj AS
    STATIC FUNCTION read_id(i int) RETURN int AS
    BEGIN
        RETURN i;
    END;
    MEMBER FUNCTION get_value() RETURN int AS
    BEGIN
        RETURN self.id;
    END;
END;
/
SELECT to_regproc('probe_obj.read_id')::oid = oid AS by_name,
       to_regprocedure('probe_obj.read_id(int)')::oid = oid AS by_signature
FROM pg_proc WHERE pronamespace = to_regnamespace('to_reg_pkg') AND proname = 'read_id';
SELECT to_regtype('probe_obj.int4') IS NULL AS no_type,
       to_regprocedure('abs(probe_obj.int4)') IS NULL AS no_arg,
       to_regproc('probe_obj.int4abs') IS NULL AS no_proc,
       to_regprocedure('probe_obj.abs(int4)') IS NULL AS no_signature;

-- Do not count another type's methods or constructors as package or type members.
CREATE TYPE other_obj AS OBJECT(id int);
SELECT to_regproc('to_reg_pkg.probe_obj.get_value')::oid = oid AS member_name,
       to_regprocedure('probe_obj.get_value(probe_obj)')::oid = oid AS member_signature
FROM pg_proc WHERE pronamespace = to_regnamespace('to_reg_pkg') AND proname = 'get_value';
SELECT to_regproc('other_obj.get_value') IS NULL AS wrong_type,
       to_regprocedure('other_obj.get_value(probe_obj)') IS NULL AS wrong_signature,
       to_regproc('probe_pkg.get_value') IS NULL AS wrong_package,
       to_regproc('probe_pkg.other_obj') IS NULL AS wrong_constructor;

-- A package named pg_temp must not redirect other lookups to pg_catalog.
CREATE PACKAGE pg_temp AS
    FUNCTION f() RETURN int;
END pg_temp;
/
CREATE TEMP TABLE probe_temp (id int);
-- Prefer the actual temporary row type without hiding package routines.
SELECT to_regtype('pg_temp.probe_temp')::oid = reltype AS temp_type,
       to_regtypemod('pg_temp.probe_temp') = -1 AS temp_modifier,
       to_regtype('pg_temp.int4') IS NULL AS no_builtin,
       to_regprocedure('pg_temp.f()') IS NOT NULL AS package_function
FROM pg_class WHERE relnamespace = pg_my_temp_schema() AND relname = 'probe_temp';
SELECT to_regclass('pg_temp.probe_temp') = 'probe_temp'::regclass AS temp_table,
       to_regoper('pg_temp.|/') IS NULL AS no_operator,
       to_regoperator('pg_temp.+(int4,int4)') IS NULL AS no_signature,
       to_regcollation('pg_temp."C"') IS NULL AS no_collation;
ROLLBACK;
\pset format aligned
