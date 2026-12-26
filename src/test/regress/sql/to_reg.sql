\pset format unaligned
BEGIN;
SET LOCAL client_min_messages = warning;
CREATE SCHEMA to_reg_test;
CREATE TABLE to_reg_test."Mixed.Table" (id integer);
SET LOCAL search_path = to_reg_test;

-- Compare to the same catalog lookup used by clients probing for a table.
SELECT to_regclass('"Mixed.Table"')::oid = c.oid AS in_path,
       to_regclass('to_reg_test."Mixed.Table"')::oid = c.oid AS qualified,
       to_regnamespace('TO_REG_TEST') = n.oid AS schema_oid
FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE c.relname = 'Mixed.Table' AND n.nspname = 'to_reg_test';
CREATE TABLE to_reg_test."1259" (id integer);
SELECT to_regclass('"1259"')::oid = 'to_reg_test."1259"'::regclass::oid AS quoted_number,
       to_regclass(' 1259 ')::oid = 'to_reg_test."1259"'::regclass::oid AS spaced_name;
-- An overflowing number must not be retried as a name. Quoting forces a name lookup.
CREATE TABLE to_reg_test."4294967296" (id integer);
SELECT to_regclass('4294967296') IS NULL AS overflow,
       to_regclass('"4294967296"') = 'to_reg_test."4294967296"'::regclass AS quoted_overflow,
       to_regclass(repeat('9', 64)) IS NULL AS beyond_uint64,
       to_regclass(repeat('0', 64) || '1259')::oid = 1259::oid AS long_padded_oid;
SET LOCAL search_path = pg_catalog;
SELECT to_regclass('"Mixed.Table"') IS NULL AS hidden,
       to_regclass('to_reg_test."Mixed.Table"') IS NOT NULL AS qualified,
       to_regclass('pg_class')::oid = 'pg_class'::regclass::oid AS catalog_table;

SELECT to_regclass(format('%I.pg_catalog.pg_class', current_database()))::oid =
       'pg_class'::regclass::oid AS current_database;
CREATE SYNONYM to_reg_test.syn_table FOR to_reg_test."Mixed.Table";
CREATE SYNONYM to_reg_test.syn_missing FOR to_reg_test.missing;
SELECT to_regclass('to_reg_test.syn_table') = 'to_reg_test."Mixed.Table"'::regclass AS synonym_found,
       to_regclass('to_reg_test.syn_missing') IS NULL AS dangling_synonym;

-- A synonym can be created before its target becomes an unsupported relation kind.
CREATE SYNONYM to_reg_test.syn_sequence FOR to_reg_test.seq_target;
CREATE SEQUENCE to_reg_test.seq_target;
CREATE SYNONYM to_reg_test.syn_index FOR to_reg_test.idx_target;
CREATE INDEX idx_target ON to_reg_test."Mixed.Table" (id);
SET LOCAL search_path = to_reg_test;
SELECT to_regclass('seq_target')::oid = 'seq_target'::regclass::oid AS direct_sequence,
       to_regclass('idx_target')::oid = 'idx_target'::regclass::oid AS direct_index,
       to_regclass('syn_sequence') IS NULL AS invalid_sequence_synonym,
       to_regclass('to_reg_test.syn_index') IS NULL AS invalid_index_synonym;
SAVEPOINT rename_table;
ALTER TABLE to_reg_test."Mixed.Table" RENAME TO renamed;
SELECT to_regclass('to_reg_test."Mixed.Table"') IS NULL AS old_name,
       to_regclass('to_reg_test.renamed') IS NOT NULL AS new_name,
       to_regclass('to_reg_test.syn_table') IS NULL AS broken_synonym;
ROLLBACK TO rename_table;
RELEASE SAVEPOINT rename_table;
SELECT to_regclass('to_reg_test.syn_table') = 'to_reg_test."Mixed.Table"'::regclass AS restored_synonym;

-- Explicit schema order and the implicit temporary schema must determine visibility.
CREATE SCHEMA to_reg_other;
CREATE TABLE to_reg_other."Mixed.Table" (id integer);
SET LOCAL search_path = to_reg_test, to_reg_other;
SELECT to_regclass('"Mixed.Table"')::oid = 'to_reg_test."Mixed.Table"'::regclass::oid AS first_schema;
SET LOCAL search_path = to_reg_other, to_reg_test;
SELECT to_regclass('"Mixed.Table"')::oid = 'to_reg_other."Mixed.Table"'::regclass::oid AS other_first;
SELECT to_regnamespace('pg_temp') IS NULL AS no_temp_schema,
       to_regclass('pg_temp."Mixed.Table"') IS NULL AS no_temp_table;
CREATE TEMP TABLE "Mixed.Table" (id integer);
SELECT to_regclass('"Mixed.Table"')::oid = 'pg_temp."Mixed.Table"'::regclass::oid AS temp_first,
       to_regclass('pg_temp."Mixed.Table"')::oid = 'pg_temp."Mixed.Table"'::regclass::oid AS temp_alias,
       to_regnamespace('pg_temp') IS NULL AS no_literal_schema;
-- pg_temp qualifies relations, but only the real namespace name is in pg_namespace.
SELECT to_regnamespace(quote_ident(nspname)) = pg_my_temp_schema() AS temp_namespace
FROM pg_namespace WHERE oid = pg_my_temp_schema();
SET LOCAL search_path = pg_catalog;

-- Database names are single identifiers, independent of the schema search path.
SELECT to_regdatabase(quote_ident(datname)) = oid AS current_db,
       to_regdatabase(oid::text) = oid AS numeric_db
FROM pg_database WHERE datname = current_database();
SELECT to_regdatabase('TEMPLATE1') = oid AS folded_db,
       to_regdatabase('"template1"') = oid AS quoted_db
FROM pg_database WHERE datname = 'template1';
SELECT to_regdatabase(' 1234 ') IS NOT DISTINCT FROM
       (SELECT oid FROM pg_database WHERE datname = '1234') AS spaced_db_name;
SELECT pg_typeof(to_regdatabase(NULL)) AS db_type, to_regdatabase(NULL) IS NULL AS null_db,
       to_regdatabase('no_reg_db') IS NULL AS missing_db, to_regdatabase('foo.bar') IS NULL AS bad_db,
       to_regdatabase('-') = 0::oid AS unknown_db, to_regdatabase('4294967296') IS NULL AS overflow_db;

-- Types use SQL syntax. Roles and collations resolve to catalog OIDs.
SELECT to_regtype('integer[]')::oid = 'int4[]'::regtype::oid AS array_type,
       to_regtype('numeric(10,2)')::oid = 'numeric'::regtype::oid AS with_typmod,
       to_regtype('pg_catalog.int4')::oid = 'integer'::regtype::oid AS qualified;
SELECT format_type(to_regtype('varchar(32)'), to_regtypemod('varchar(32)')) AS formatted,
       to_regtypemod('integer') AS unmodified, pg_typeof(to_regtypemod(NULL)) AS mod_type,
       to_regtypemod('no_reg_type') IS NULL AS unknown_type, to_regtypemod(NULL) IS NULL AS null_input;
-- The SQL type BIT defaults to one bit. A quoted type name has no implicit length.
SELECT to_regtypemod('bit') AS sql_bit, to_regtypemod('"bit"') AS quoted_bit,
       to_regtypemod('timestamp(4)') AS fractional_precision,
       to_regtypemod('no_reg_type(4)') IS NULL AS missing_with_modifier;
SELECT to_regtype('setof int4') IS NULL AS set_type, to_regtypemod('setof int4') IS NULL AS set_mod,
       to_regprocedure('abs(setof int4)') IS NULL AS set_arg;
-- A semicolon in a comment is not a statement separator.
SELECT to_regtype('int4 /* ; */') = 'int4'::regtype AS comment_ok,
       to_regtype('/* comment */ setof int4') IS NULL AS set_rejected;
-- SQL keywords in comments or quoted identifiers are part of a valid declaration.
CREATE TABLE to_reg_test."int4 FOR READ ONLY" (id int);
SELECT to_regtype('int4 -- comment') = 'int4'::regtype AS line_comment,
       to_regtype('int4 /* FOR READ ONLY */') = 'int4'::regtype AS block_comment,
       to_regtype('to_reg_test."int4 FOR READ ONLY"') = 'to_reg_test."int4 FOR READ ONLY"'::regtype AS quoted_type;
SELECT to_regrole(quote_ident(rolname)) = oid AS role_oid FROM pg_roles WHERE rolname = current_user;
SELECT to_regnamespace('"pg_catalog"') = oid AS quoted_schema,
       to_regnamespace('pg_catalog.pg_catalog') IS NULL AS qualified_schema,
       to_regrole('pg_catalog.' || quote_ident(current_user)) IS NULL AS qualified_role
FROM pg_namespace WHERE nspname = 'pg_catalog';
SELECT to_regcollation('pg_catalog."C"') = oid AS collation_oid
FROM pg_collation WHERE collname = 'C' AND collnamespace = to_regnamespace('pg_catalog');

CREATE TYPE to_reg_test.shell_type;
-- A shell has an OID but cannot be used as a type or an argument.
SELECT to_regtype('to_reg_test.shell_type') IS NULL AS shell_type,
       to_regtypemod('to_reg_test.shell_type') IS NULL AS shell_mod,
       to_regprocedure('abs(to_reg_test.shell_type)') IS NULL AS shell_arg;

-- Quoted identifiers follow the session setting. Preserve exact catalog collation names.
SET LOCAL client_min_messages = error;
-- U+4E04 is 0x8141 in GBK and GB18030. Its second byte must survive case folding.
SET LOCAL client_encoding = 'UTF8';
CREATE TABLE to_reg_test."丄test" (id integer);
-- The GBK/GB18030 second byte of U+4E55 is '['. Both it and ';' belong to the name.
CREATE TABLE to_reg_test."乕;row" (id integer);
CREATE FUNCTION to_reg_test.fgb(to_reg_test."乕;row") RETURNS int LANGUAGE sql AS 'SELECT 1';
SELECT to_regprocedure('to_reg_test.fgb(to_reg_test."乕;row")')::oid = p.oid AS multibyte_signature
FROM pg_proc p WHERE p.proname = 'fgb' AND p.pronamespace = to_regnamespace('to_reg_test');
SET LOCAL enable_ignore_case_in_dquotes = on;
SELECT to_regclass('"PG_CATALOG"."PG_CLASS"')::oid = 'pg_class'::regclass::oid AS folded_table,
       to_regprocedure('"ABS"("INT4")')::oid = 'abs(int4)'::regprocedure::oid AS folded_signature,
       to_regcollation('"PG_CATALOG"."C"') IS NOT NULL AS c_collation,
       to_regcollation('"POSIX"') IS NOT NULL AS posix_collation;
SELECT to_regclass('to_reg_test."丄TEST"')::oid = oid AS multibyte_table,
       to_regtype('to_reg_test."丄TEST"')::oid = reltype AS multibyte_type
FROM pg_class WHERE relnamespace = to_regnamespace('to_reg_test') AND relname = '丄test';
-- The legacy casts still fold quoted input when this setting is enabled.
SELECT to_regclass('"PG_CATALOG"."PG_CLASS"') = '"PG_CATALOG"."PG_CLASS"'::regclass AS cast_rel,
       to_regtype('"INT4"') = '"INT4"'::regtype AS cast_type,
       to_regproc('"INT4ABS"') = '"INT4ABS"'::regproc AS cast_proc,
       to_regprocedure('"ABS"("INT4")') = '"ABS"("INT4")'::regprocedure AS cast_signature,
       to_regoperator('+("INT4","INT4")') = '+("INT4","INT4")'::regoperator AS cast_operator;
-- A failed parse must restore the session's quoted-identifier setting.
\set VERBOSITY terse
SAVEPOINT bad_quoted_type;
SELECT to_regtype('to_reg_test."丄TEST"[');
ROLLBACK TO bad_quoted_type;
RELEASE SAVEPOINT bad_quoted_type;
\set VERBOSITY default
SELECT current_setting('enable_ignore_case_in_dquotes') AS ignore_case,
       to_regtype('"INT4"')::oid = 'int4'::regtype::oid AS folded_after_error;
SET LOCAL enable_ignore_case_in_dquotes = off;
SET LOCAL client_min_messages = warning;

-- Name-only lookups require a unique candidate. Signatures match exact argument types.
SELECT to_regproc('pg_catalog.int4abs')::oid = 'int4abs'::regproc::oid AS by_name,
       to_regproc('abs') IS NULL AS overloaded,
       to_regprocedure('abs(integer)')::oid = 'abs(int4)'::regprocedure::oid AS by_args,
       to_regprocedure('pg_backend_pid()')::oid = 'pg_backend_pid'::regproc::oid AS no_args;
-- Match the declared argument type even for client-encrypted columns.
SELECT to_regprocedure('byteawithoutordercolout(byteawithoutordercol)')::oid =
       'byteawithoutordercolout(byteawithoutordercol)'::regprocedure::oid AS declared_type;
SELECT to_regoper('|/')::oid = '|/'::regoper::oid AS by_name,
       to_regoper('+') IS NULL AS overloaded,
       to_regoperator('+(integer,integer)')::oid = '+(int4,int4)'::regoperator::oid AS binary_op,
       to_regoperator('-(NONE,int4)')::oid = '-(NONE,int4)'::regoperator::oid AS unary_op;

-- Commas and parentheses inside quoted names or type modifiers do not split arguments.
CREATE TABLE to_reg_test."Row,()""X" (id int);
CREATE FUNCTION to_reg_test."fn(keep)"(to_reg_test."Row,()""X", numeric)
RETURNS int LANGUAGE sql AS 'SELECT 1';
SELECT to_regprocedure('to_reg_test."fn(keep)"(to_reg_test."Row,()""X", numeric(8,2))')::oid = p.oid AS exact_signature
FROM pg_proc p WHERE p.proname = 'fn(keep)' AND p.pronamespace = to_regnamespace('to_reg_test');

-- Reusing a prepared query must reflect both a new overload and its rollback.
PREPARE to_reg_overload AS
SELECT to_regproc('to_reg_test."fn(keep)"') IS NOT NULL AS unique_name,
       to_regprocedure('to_reg_test."fn(keep)"(text)') IS NOT NULL AS text_signature;
EXECUTE to_reg_overload;
SAVEPOINT add_overload;
CREATE FUNCTION to_reg_test."fn(keep)"(text) RETURNS int LANGUAGE sql AS 'SELECT 2';
EXECUTE to_reg_overload;
ROLLBACK TO add_overload;
RELEASE SAVEPOINT add_overload;
EXECUTE to_reg_overload;
DEALLOCATE to_reg_overload;

-- NULL results alone cannot establish the STRICT and STABLE catalog attributes.
SELECT count(DISTINCT proname) AS probe_count, bool_and(proisstrict) AS all_strict,
       bool_and(provolatile = 's') AS all_stable
FROM pg_proc
WHERE pronamespace = 11 AND proargtypes = '25'::oidvector
  AND proname IN ('to_regclass', 'to_regcollation', 'to_regdatabase', 'to_regnamespace',
                  'to_regoper', 'to_regoperator', 'to_regproc', 'to_regprocedure',
                  'to_regrole', 'to_regtype', 'to_regtypemod');

-- A cast to oid would hide a wrong declared return type.
SELECT pg_typeof(to_regclass(NULL)) AS rel_type, pg_typeof(to_regtype(NULL)) AS type_type,
       pg_typeof(to_regproc(NULL)) AS proc_type, pg_typeof(to_regprocedure(NULL)) AS procedure_type,
       pg_typeof(to_regoper(NULL)) AS oper_type, pg_typeof(to_regoperator(NULL)) AS operator_type,
       pg_typeof(to_regnamespace(NULL)) AS schema_type, pg_typeof(to_regrole(NULL)) AS role_type,
       pg_typeof(to_regcollation(NULL)) AS collation_type;
SELECT to_regtype(NULL) IS NULL AND to_regproc(NULL) IS NULL AND to_regprocedure(NULL) IS NULL
       AND to_regoper(NULL) IS NULL AND to_regoperator(NULL) IS NULL AND to_regnamespace(NULL) IS NULL
       AND to_regrole(NULL) IS NULL AND to_regcollation(NULL) IS NULL AS null_inputs;

-- Numeric OIDs need no catalog entry. Only the out-of-range value yields NULL.
SELECT n, to_regclass(n)::oid AS rel_oid, to_regtype(n)::oid AS type_oid,
       to_regproc(n)::oid AS proc_oid, to_regprocedure(n)::oid AS procedure_oid,
       to_regoper(n)::oid AS oper_oid, to_regoperator(n)::oid AS operator_oid,
       to_regnamespace(n) AS schema_oid, to_regrole(n) AS role_oid, to_regcollation(n) AS collation_oid
FROM (VALUES ('0'::text), ('23'), ('1259'), ('4294967295'), ('4294967296')) AS inputs(n)
ORDER BY n::bigint;
-- Leading zeroes follow the decimal OID convention of openGauss.
SELECT to_regclass('010')::oid = '010'::regclass::oid AS decimal_oid,
       to_regclass('08')::oid = '08'::regclass::oid AS eight,
       to_regclass('00001259')::oid = 'pg_class'::regclass::oid AS padded_oid;
-- A dash denotes OID zero except for operators, where it is an operator name.
SELECT to_regclass('-')::oid AS rel_oid, to_regtype('-')::oid AS type_oid,
       to_regproc('-')::oid AS proc_oid, to_regprocedure('-')::oid AS procedure_oid,
       to_regnamespace('-') AS schema_oid, to_regrole('-') AS role_oid, to_regcollation('-') AS collation_oid,
       to_regoper('-') IS NULL AS overloaded, to_regoperator('-') IS NULL AS no_signature;

-- A qualified name in the current database must still use the specified schema.
SELECT to_regtype(format('%I.pg_catalog.int4', current_database()))::oid = 'int4'::regtype::oid AS local_type,
       to_regprocedure(format('%I.pg_catalog.abs(int4)', current_database())) = 'abs(int4)'::regprocedure AS local_func,
       to_regoperator(format('%I.pg_catalog.+(int4,int4)', current_database())) =
           '+(int4,int4)'::regoperator AS local_op,
       to_regcollation(format('%I.pg_catalog."C"', current_database())) = to_regcollation('"C"') AS local_collation;
-- A row type named after the schema is not a package or an object method owner.
DO $$
BEGIN
    EXECUTE format('CREATE SCHEMA IF NOT EXISTS %I', current_database());
    EXECUTE format('CREATE TABLE %I.pg_catalog (id int)', current_database());
    EXECUTE format('CREATE TABLE %I.to_reg_test (id int)', current_database());
END $$;
SELECT to_regproc(format('%I.pg_catalog.int4abs', current_database())) = 'int4abs'::regproc AS by_name,
       to_regprocedure(format('%I.pg_catalog.abs(int4)', current_database())) = 'abs(int4)'::regprocedure AS by_args,
       to_regtype(format('%I.pg_catalog.int4', current_database())) = 'int4'::regtype AS by_type,
       to_regtypemod(format('%I.pg_catalog.varchar(3)', current_database())) = 7 AS by_modifier,
       to_regoper(format('%I.pg_catalog.|/', current_database())) = '|/'::regoper AS by_operator,
       to_regoperator(format('%I.pg_catalog.+(int4,int4)', current_database())) =
           '+(int4,int4)'::regoperator AS by_signature,
       to_regcollation(format('%I.pg_catalog."C"', current_database())) = to_regcollation('"C"') AS by_collation;
SELECT to_regtype(format('%I.to_reg_test."Mixed.Table"', current_database()))::oid = reltype AS row_type
FROM pg_class WHERE oid = 'to_reg_test."Mixed.Table"'::regclass;
-- A cross-database reference is an error, including inside an argument type.
\set VERBOSITY terse
SAVEPOINT cross_db;
SELECT to_regclass('no_reg_db.pg_catalog.pg_class');
ROLLBACK TO cross_db;
SELECT to_regclass('no_reg_db.no_reg_schema.t');
ROLLBACK TO cross_db;
SELECT to_regtype('no_reg_db.pg_catalog.int4');
ROLLBACK TO cross_db;
SELECT to_regtypemod('no_reg_db.pg_catalog.varchar(3)');
ROLLBACK TO cross_db;
SELECT to_regproc('no_reg_db.pg_catalog.int4abs');
ROLLBACK TO cross_db;
SELECT to_regprocedure('no_reg_db.pg_catalog.abs(int4)');
ROLLBACK TO cross_db;
SELECT to_regprocedure('abs(no_reg_db.pg_catalog.int4)');
ROLLBACK TO cross_db;
SELECT to_regoper('no_reg_db.pg_catalog.|/');
ROLLBACK TO cross_db;
SELECT to_regoperator('no_reg_db.pg_catalog.+(int4,int4)');
ROLLBACK TO cross_db;
SELECT to_regoperator('+(int4,no_reg_db.pg_catalog.int4)');
ROLLBACK TO cross_db;
SELECT to_regcollation('no_reg_db.pg_catalog."C"');
ROLLBACK TO cross_db;
SELECT to_regcollation('to_reg_test."Mixed.Table"."C"');
ROLLBACK TO cross_db;
-- A row type in another schema cannot make a cross-database name local.
SELECT to_regtype('pg_catalog.pg_class.int4');
ROLLBACK TO cross_db;
SELECT to_regtypemod('pg_catalog.pg_class.varchar(3)');
ROLLBACK TO cross_db;
SELECT to_regproc('pg_catalog.pg_class.int4abs');
ROLLBACK TO cross_db;
SELECT to_regprocedure('pg_catalog.pg_class.abs(int4)');
ROLLBACK TO cross_db;
RELEASE SAVEPOINT cross_db;
\set VERBOSITY default

-- Missing objects, schemas and argument types must not abort a probe.
SELECT to_regclass('to_reg_test.missing') IS NULL AS no_table,
       to_regclass('no_reg_schema.t') IS NULL AS no_schema,
       to_regtype('no_reg_schema.t') IS NULL AS no_type,
       to_regnamespace('no_reg_schema') IS NULL AS no_namespace,
       to_regrole('no_reg_role') IS NULL AS no_role,
       to_regcollation('no_reg_collation') IS NULL AS no_collation;
-- An explicit schema must not fall back to a matching object in pg_catalog.
SELECT to_regclass('to_reg_test.pg_class') IS NULL AS no_rel,
       to_regtype('to_reg_test.int4') IS NULL AS no_type,
       to_regproc('to_reg_test.int4abs') IS NULL AS no_proc,
       to_regprocedure('to_reg_test.abs(int4)') IS NULL AS no_procedure,
       to_regoper('to_reg_test.|/') IS NULL AS no_oper,
       to_regoperator('to_reg_test.+(int4,int4)') IS NULL AS no_operator,
       to_regcollation('to_reg_test."C"') IS NULL AS no_collation;
-- A missing schema may share its name with an unsupported type.
SELECT to_regproc('line.now') IS NULL AS no_schema_proc,
       to_regtype('line.int4') IS NULL AS no_schema_type,
       to_regoperator('pg_node_tree.+(int4,int4)') IS NULL AS no_schema_operator,
       to_regcollation('pg_node_tree."C"') IS NULL AS no_schema_collation;
-- Once the schema exists, its name must not be interpreted as the unsupported line type.
CREATE SCHEMA "line";
SET LOCAL search_path = "line";
CREATE TABLE probe_row (id int);
CREATE FUNCTION probe_fn(i int) RETURNS int LANGUAGE sql AS 'SELECT 1';
SET LOCAL search_path = pg_catalog;
SELECT to_regproc('line.probe_fn')::oid = oid AS by_name,
       to_regprocedure('line.probe_fn(int)')::oid = oid AS by_signature
FROM pg_proc WHERE pronamespace = to_regnamespace('line') AND proname = 'probe_fn';
SELECT to_regclass('line.probe_row')::oid = oid AS by_table,
       to_regtype('line.probe_row')::oid = reltype AS by_type,
       to_regtypemod('line.probe_row') = -1 AS no_modifier
FROM pg_class WHERE relnamespace = to_regnamespace('line') AND relname = 'probe_row';
SELECT to_regproc('line.int4abs') IS NULL AS no_proc,
       to_regtype('line.int4') IS NULL AS no_type,
       to_regoper('line.|/') IS NULL AS no_oper,
       to_regoperator('line.+(int4,int4)') IS NULL AS no_operator,
       to_regcollation('line."C"') IS NULL AS no_collation;
SELECT to_regproc('no_reg_schema.f') IS NULL AS no_proc,
       to_regprocedure('abs(no_reg_type)') IS NULL AS no_arg_type,
       to_regprocedure('abs(int4,int4)') IS NULL AS wrong_args,
       to_regoper('no_reg_schema.+') IS NULL AS no_oper,
       to_regoperator('-(no_reg_type,int4)') IS NULL AS not_unary;
SELECT to_regclass(NULL) IS NULL AS null_input,
       to_regclass('bad..name') IS NULL AS bad_name,
       to_regprocedure('abs(') IS NULL AS bad_signature,
       to_regoperator('-(int4)') IS NULL AS bad_arity;
-- Whitespace can fill an empty list, but cannot supply an operand after a comma.
SELECT to_regprocedure('pg_backend_pid( )') = 'pg_backend_pid()'::regprocedure AS empty_list,
       to_regoperator('+(int4,int4, )') IS NULL AS missing_operand;
SELECT to_regprocedure('abs(int4,)') IS NULL AS trailing_comma,
       to_regprocedure('abs(,int4)') IS NULL AS empty_arg,
       to_regprocedure('abs("int4)') IS NULL AS unclosed_quote,
       to_regoperator('+(int4,int4,int4)') IS NULL AS extra_arg;

-- Wrong arity with valid operand types is a miss, even for an overqualified name.
SELECT to_regprocedure('abs') IS NULL AS no_parens,
       to_regprocedure('abs(int4,,int4)') IS NULL AS missing_middle,
       to_regoperator('+()') IS NULL AS no_operands,
       to_regoperator('+(NONE,NONE)') IS NULL AS both_absent,
       to_regoperator('a.b.c.+(int4)') IS NULL AS bad_arity;

-- An inaccessible schema must still raise a permission error.
\set VERBOSITY terse
SAVEPOINT restricted_lookup;
CREATE ROLE to_reg_reader NOLOGIN PASSWORD 'RegTest!234';
GRANT USAGE ON SCHEMA to_reg_other TO to_reg_reader;
-- Check role visibility after SET ROLE, with each privileged attribute tested separately.
SAVEPOINT role_visibility;
ALTER ROLE to_reg_reader CREATEROLE;
SET ROLE to_reg_reader PASSWORD 'RegTest!234';
SELECT to_regrole(quote_ident(session_user)) = oid AS createrole_lookup
FROM pg_roles WHERE rolname = session_user;
ROLLBACK TO role_visibility;
ALTER ROLE to_reg_reader SYSADMIN;
SET ROLE to_reg_reader PASSWORD 'RegTest!234';
SELECT to_regrole(quote_ident(session_user)) = oid AS sysadmin_lookup
FROM pg_roles WHERE rolname = session_user;
ROLLBACK TO role_visibility;
RELEASE SAVEPOINT role_visibility;
SET ROLE to_reg_reader PASSWORD 'RegTest!234';
SELECT to_regrole('TO_REG_READER') = oid AS folded_role,
       to_regclass('no_reg_schema.t') IS NULL AS absent_schema
FROM pg_roles WHERE rolname = current_user;
-- Hidden and missing role names both yield NULL. A numeric OID is just an input value.
SELECT to_regrole(quote_ident(session_user)) IS NULL AS hidden_role,
       to_regrole('no_reg_role') IS NULL AS missing_role,
       to_regrole('10') = 10::oid AS numeric_role;
-- Resolving a namespace OID does not grant USAGE on its contents.
SELECT to_regnamespace('to_reg_test') IS NOT NULL AS schema_visible;
-- USAGE alone permits a name lookup even without SELECT on the table.
SELECT to_regclass('to_reg_other."Mixed.Table"') IS NOT NULL AS can_resolve,
       has_table_privilege('to_reg_other."Mixed.Table"', 'SELECT') AS can_select;
SAVEPOINT denied;
-- The database-qualified lookup must still enforce the target schema's USAGE.
SELECT to_regtype(format('%I.to_reg_test."Mixed.Table"', current_database()));
ROLLBACK TO denied;
SELECT to_regclass('to_reg_test."Mixed.Table"');
ROLLBACK TO denied;
SELECT to_regtype('to_reg_test."Mixed.Table"');
ROLLBACK TO denied;
SELECT to_regtypemod('to_reg_test."Mixed.Table"');
ROLLBACK TO denied;
SELECT to_regproc('to_reg_test."fn(keep)"');
ROLLBACK TO denied;
SELECT to_regprocedure('to_reg_test."fn(keep)"(text)');
ROLLBACK TO denied;
SELECT to_regoper('to_reg_test.|/');
ROLLBACK TO denied;
SELECT to_regoperator('to_reg_test.+(int4,int4)');
ROLLBACK TO denied;
SELECT to_regcollation('to_reg_test."C"');
ROLLBACK TO denied;
-- Qualifying a schema that shares a type name must still check USAGE.
SELECT to_regtype('line.probe_row');
ROLLBACK TO denied;
SELECT to_regprocedure('line.probe_fn(int)');
ROLLBACK TO restricted_lookup;
RELEASE SAVEPOINT restricted_lookup;
SELECT to_regrole('to_reg_reader') IS NULL AS rolled_back_role;

-- The corresponding casts must still report errors, even after a failed probe.
SAVEPOINT strict_cast;
SELECT 'abs'::regproc;
ROLLBACK TO strict_cast;
SELECT 'abs(int4,)'::regprocedure;
ROLLBACK TO strict_cast;
SELECT '-(int4)'::regoperator;
ROLLBACK TO strict_cast;
SELECT 'bad..name'::regclass;
ROLLBACK TO strict_cast;
SELECT 'setof int4'::regtype;
ROLLBACK TO strict_cast;
SELECT 'to_reg_test.shell_type'::regtype;
ROLLBACK TO strict_cast;
SELECT '+'::regoper;
ROLLBACK TO strict_cast;
SELECT '4294967296'::regclass;
ROLLBACK TO strict_cast;
RELEASE SAVEPOINT strict_cast;

-- Invalid SQL declarations must follow normal type validation, including in signatures.
SAVEPOINT bad_type;
SELECT to_regtype('integer[');
ROLLBACK TO bad_type;
SELECT to_regtype('int4(1)');
ROLLBACK TO bad_type;
SELECT to_regtype('float(0)');
ROLLBACK TO bad_type;
SELECT to_regprocedure('abs(int4(1))');
ROLLBACK TO bad_type;
SELECT to_regtypemod('int4(1)');
ROLLBACK TO bad_type;
-- A numeric OID is accepted by to_regtype only when it consists entirely of digits.
SELECT to_regtype(' 23 ');
ROLLBACK TO bad_type;
SELECT to_regtypemod('23');
ROLLBACK TO bad_type;
SELECT to_regtypemod(' 23');
ROLLBACK TO bad_type;
SELECT to_regtypemod('23 ');
ROLLBACK TO bad_type;
-- A declaration cannot contain an alias, a SQL clause or another statement.
SELECT to_regtype('int4 AS fake');
ROLLBACK TO bad_type;
SELECT to_regtype('int4, 1');
ROLLBACK TO bad_type;
SELECT to_regtype('int4 FROM pg_class');
ROLLBACK TO bad_type;
-- FOR READ ONLY disappears from the parse tree of a top-level SELECT.
SELECT to_regtype('int4 FOR READ ONLY');
ROLLBACK TO bad_type;
SELECT to_regtypemod('varchar(12) FOR /* comment */ READ ONLY');
ROLLBACK TO bad_type;
SELECT to_regprocedure('abs(int4 FOR READ ONLY)');
ROLLBACK TO bad_type;
SELECT to_regoperator('+(int4,int4 FOR READ ONLY)');
ROLLBACK TO bad_type;
SELECT to_regtype('int4;');
ROLLBACK TO bad_type;
SELECT to_regtype('int4; SELECT 1');
ROLLBACK TO bad_type;
SELECT to_regtype('int4 WHERE false');
ROLLBACK TO bad_type;
SELECT to_regtype('int4::int8');
ROLLBACK TO bad_type;
SELECT to_regtype('integer xyz');
ROLLBACK TO bad_type;
SELECT to_regtype('int4; /* comment */');
ROLLBACK TO bad_type;
SELECT to_regtypemod('int4;');
ROLLBACK TO bad_type;
SELECT to_regprocedure('abs(int4 AS fake)');
ROLLBACK TO bad_type;
SELECT to_regprocedure('abs(int4;)');
ROLLBACK TO bad_type;
-- A local database can qualify a package, but not an arbitrary fourth name.
SELECT to_regproc('a.b.c.d.e');
ROLLBACK TO bad_type;
SELECT to_regclass('a.b.c.d');
ROLLBACK TO bad_type;
SELECT to_regtype('way.too.many.names');
ROLLBACK TO bad_type;
-- Check invalid argument types before testing the number of operands or name components.
SELECT to_regprocedure('a.b.c.d.e(int4(1))');
ROLLBACK TO bad_type;
SELECT to_regoperator('a.b.c.+(int4,int4(1))');
ROLLBACK TO bad_type;
SELECT to_regoperator('+(int4,int4,int4(1))');
ROLLBACK TO bad_type;
SELECT to_regprocedure('abs(int4)(int4)');
ROLLBACK TO bad_type;
SELECT to_regoperator('+(int4)(,int4)');
ROLLBACK TO bad_type;
RELEASE SAVEPOINT bad_type;
\set VERBOSITY default

-- A failed probe must not leave the next PL/pgSQL compilation in an error state.
SET LOCAL plsql_show_all_error = on;
\set VERBOSITY terse
SAVEPOINT plpgsql_ref;
SELECT to_regtype('pg_catalog.pg_class.no_col%type');
ROLLBACK TO plpgsql_ref;
SELECT to_regtypemod('no_reg_table%rowtype');
ROLLBACK TO plpgsql_ref;
SELECT to_regtype('no_reg_rel%rowtype');
ROLLBACK TO plpgsql_ref;
SELECT to_regtype('a.b%type');
ROLLBACK TO plpgsql_ref;
SELECT to_regtypemod('a.b%type');
ROLLBACK TO plpgsql_ref;
SELECT to_regprocedure('abs(foo%type)');
ROLLBACK TO plpgsql_ref;
RELEASE SAVEPOINT plpgsql_ref;
\set VERBOSITY default
SELECT to_regtype('no_reg_type') IS NULL AS missing_type,
       to_regclass('""') IS NULL AS empty_name, to_regtype('  ') IS NULL AS blank_type;
CREATE FUNCTION to_reg_test.after_probe() RETURNS integer AS $$
BEGIN
    RETURN 42;
END;
$$ LANGUAGE plpgsql;
SELECT to_reg_test.after_probe() AS after_probe;
ROLLBACK;
\pset format aligned
