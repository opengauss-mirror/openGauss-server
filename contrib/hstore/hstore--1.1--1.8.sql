-- Run via CREATE/ALTER EXTENSION.
\echo Use CREATE/ALTER EXTENSION hstore to load this file. \quit

-- Repair missing native 1.1 objects, reusing only existing hstore members.
DO $$
DECLARE
    ns oid;
    ext oid;
BEGIN
    SELECT oid,extnamespace INTO ext,ns FROM pg_catalog.pg_extension WHERE extname='hstore';
    BEGIN
        CREATE OPERATOR -> (
            LEFTARG = hstore,
            RIGHTARG = text,
            PROCEDURE = fetchval
        );
    EXCEPTION WHEN duplicate_function OR duplicate_object THEN
        IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend WHERE classid='pg_catalog.pg_operator'::pg_catalog.regclass AND objid=(SELECT oid FROM pg_catalog.pg_operator WHERE oprnamespace=ns AND oprname='->' AND oprleft='hstore'::pg_catalog.regtype AND oprright='text'::pg_catalog.regtype) AND refclassid='pg_catalog.pg_extension'::pg_catalog.regclass AND refobjid=ext AND deptype='e') THEN
            RAISE;
        END IF;
    END;
    BEGIN
        CREATE OPERATOR -> (
            LEFTARG = hstore,
            RIGHTARG = text[],
            PROCEDURE = slice_array
        );
    EXCEPTION WHEN duplicate_function OR duplicate_object THEN
        IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend WHERE classid='pg_catalog.pg_operator'::pg_catalog.regclass AND objid=(SELECT oid FROM pg_catalog.pg_operator WHERE oprnamespace=ns AND oprname='->' AND oprleft='hstore'::pg_catalog.regtype AND oprright='text[]'::pg_catalog.regtype) AND refclassid='pg_catalog.pg_extension'::pg_catalog.regclass AND refobjid=ext AND deptype='e') THEN
            RAISE;
        END IF;
    END;
    BEGIN
        CREATE OPERATOR ? (
            LEFTARG = hstore,
            RIGHTARG = text,
            PROCEDURE = exist,
            RESTRICT = contsel,
            JOIN = contjoinsel
        );
    EXCEPTION WHEN duplicate_function OR duplicate_object THEN
        IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend WHERE classid='pg_catalog.pg_operator'::pg_catalog.regclass AND objid=(SELECT oid FROM pg_catalog.pg_operator WHERE oprnamespace=ns AND oprname='?' AND oprleft='hstore'::pg_catalog.regtype AND oprright='text'::pg_catalog.regtype) AND refclassid='pg_catalog.pg_extension'::pg_catalog.regclass AND refobjid=ext AND deptype='e') THEN
            RAISE;
        END IF;
    END;
    BEGIN
        CREATE OPERATOR ?| (
            LEFTARG = hstore,
            RIGHTARG = text[],
            PROCEDURE = exists_any,
            RESTRICT = contsel,
            JOIN = contjoinsel
        );
    EXCEPTION WHEN duplicate_function OR duplicate_object THEN
        IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend WHERE classid='pg_catalog.pg_operator'::pg_catalog.regclass AND objid=(SELECT oid FROM pg_catalog.pg_operator WHERE oprnamespace=ns AND oprname='?|' AND oprleft='hstore'::pg_catalog.regtype AND oprright='text[]'::pg_catalog.regtype) AND refclassid='pg_catalog.pg_extension'::pg_catalog.regclass AND refobjid=ext AND deptype='e') THEN
            RAISE;
        END IF;
    END;
    BEGIN
        CREATE OPERATOR ?& (
            LEFTARG = hstore,
            RIGHTARG = text[],
            PROCEDURE = exists_all,
            RESTRICT = contsel,
            JOIN = contjoinsel
        );
    EXCEPTION WHEN duplicate_function OR duplicate_object THEN
        IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend WHERE classid='pg_catalog.pg_operator'::pg_catalog.regclass AND objid=(SELECT oid FROM pg_catalog.pg_operator WHERE oprnamespace=ns AND oprname='?&' AND oprleft='hstore'::pg_catalog.regtype AND oprright='text[]'::pg_catalog.regtype) AND refclassid='pg_catalog.pg_extension'::pg_catalog.regclass AND refobjid=ext AND deptype='e') THEN
            RAISE;
        END IF;
    END;
    BEGIN
        CREATE OPERATOR - (
            LEFTARG = hstore,
            RIGHTARG = text,
            PROCEDURE = delete
        );
    EXCEPTION WHEN duplicate_function OR duplicate_object THEN
        IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend WHERE classid='pg_catalog.pg_operator'::pg_catalog.regclass AND objid=(SELECT oid FROM pg_catalog.pg_operator WHERE oprnamespace=ns AND oprname='-' AND oprleft='hstore'::pg_catalog.regtype AND oprright='text'::pg_catalog.regtype) AND refclassid='pg_catalog.pg_extension'::pg_catalog.regclass AND refobjid=ext AND deptype='e') THEN
            RAISE;
        END IF;
    END;
    BEGIN
        CREATE OPERATOR - (
            LEFTARG = hstore,
            RIGHTARG = text[],
            PROCEDURE = delete
        );
    EXCEPTION WHEN duplicate_function OR duplicate_object THEN
        IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend WHERE classid='pg_catalog.pg_operator'::pg_catalog.regclass AND objid=(SELECT oid FROM pg_catalog.pg_operator WHERE oprnamespace=ns AND oprname='-' AND oprleft='hstore'::pg_catalog.regtype AND oprright='text[]'::pg_catalog.regtype) AND refclassid='pg_catalog.pg_extension'::pg_catalog.regclass AND refobjid=ext AND deptype='e') THEN
            RAISE;
        END IF;
    END;
    BEGIN
        CREATE OPERATOR - (
            LEFTARG = hstore,
            RIGHTARG = hstore,
            PROCEDURE = delete
        );
    EXCEPTION WHEN duplicate_function OR duplicate_object THEN
        IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend WHERE classid='pg_catalog.pg_operator'::pg_catalog.regclass AND objid=(SELECT oid FROM pg_catalog.pg_operator WHERE oprnamespace=ns AND oprname='-' AND oprleft='hstore'::pg_catalog.regtype AND oprright='hstore'::pg_catalog.regtype) AND refclassid='pg_catalog.pg_extension'::pg_catalog.regclass AND refobjid=ext AND deptype='e') THEN
            RAISE;
        END IF;
    END;
    BEGIN
        CREATE OPERATOR || (
            LEFTARG = hstore,
            RIGHTARG = hstore,
            PROCEDURE = hs_concat
        );
    EXCEPTION WHEN duplicate_function OR duplicate_object THEN
        IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend WHERE classid='pg_catalog.pg_operator'::pg_catalog.regclass AND objid=(SELECT oid FROM pg_catalog.pg_operator WHERE oprnamespace=ns AND oprname='||' AND oprleft='hstore'::pg_catalog.regtype AND oprright='hstore'::pg_catalog.regtype) AND refclassid='pg_catalog.pg_extension'::pg_catalog.regclass AND refobjid=ext AND deptype='e') THEN
            RAISE;
        END IF;
    END;
    BEGIN
        CREATE OPERATOR @> (
            LEFTARG = hstore,
            RIGHTARG = hstore,
            PROCEDURE = hs_contains,
            COMMUTATOR = '<@',
            RESTRICT = contsel,
            JOIN = contjoinsel
        );
    EXCEPTION WHEN duplicate_function OR duplicate_object THEN
        IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend WHERE classid='pg_catalog.pg_operator'::pg_catalog.regclass AND objid=(SELECT oid FROM pg_catalog.pg_operator WHERE oprnamespace=ns AND oprname='@>' AND oprleft='hstore'::pg_catalog.regtype AND oprright='hstore'::pg_catalog.regtype) AND refclassid='pg_catalog.pg_extension'::pg_catalog.regclass AND refobjid=ext AND deptype='e') THEN
            RAISE;
        END IF;
    END;
    BEGIN
        CREATE OPERATOR <@ (
            LEFTARG = hstore,
            RIGHTARG = hstore,
            PROCEDURE = hs_contained,
            COMMUTATOR = '@>',
            RESTRICT = contsel,
            JOIN = contjoinsel
        );
    EXCEPTION WHEN duplicate_function OR duplicate_object THEN
        IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend WHERE classid='pg_catalog.pg_operator'::pg_catalog.regclass AND objid=(SELECT oid FROM pg_catalog.pg_operator WHERE oprnamespace=ns AND oprname='<@' AND oprleft='hstore'::pg_catalog.regtype AND oprright='hstore'::pg_catalog.regtype) AND refclassid='pg_catalog.pg_extension'::pg_catalog.regclass AND refobjid=ext AND deptype='e') THEN
            RAISE;
        END IF;
    END;
    BEGIN
        CREATE OPERATOR @ (
            LEFTARG = hstore,
            RIGHTARG = hstore,
            PROCEDURE = hs_contains,
            COMMUTATOR = '~',
            RESTRICT = contsel,
            JOIN = contjoinsel
        );
    EXCEPTION WHEN duplicate_function OR duplicate_object THEN
        IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend WHERE classid='pg_catalog.pg_operator'::pg_catalog.regclass AND objid=(SELECT oid FROM pg_catalog.pg_operator WHERE oprnamespace=ns AND oprname='@' AND oprleft='hstore'::pg_catalog.regtype AND oprright='hstore'::pg_catalog.regtype) AND refclassid='pg_catalog.pg_extension'::pg_catalog.regclass AND refobjid=ext AND deptype='e') THEN
            RAISE;
        END IF;
    END;
    BEGIN
        CREATE OPERATOR ~ (
            LEFTARG = hstore,
            RIGHTARG = hstore,
            PROCEDURE = hs_contained,
            COMMUTATOR = '@',
            RESTRICT = contsel,
            JOIN = contjoinsel
        );
    EXCEPTION WHEN duplicate_function OR duplicate_object THEN
        IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend WHERE classid='pg_catalog.pg_operator'::pg_catalog.regclass AND objid=(SELECT oid FROM pg_catalog.pg_operator WHERE oprnamespace=ns AND oprname='~' AND oprleft='hstore'::pg_catalog.regtype AND oprright='hstore'::pg_catalog.regtype) AND refclassid='pg_catalog.pg_extension'::pg_catalog.regclass AND refobjid=ext AND deptype='e') THEN
            RAISE;
        END IF;
    END;
    BEGIN
        CREATE OPERATOR %% (
               RIGHTARG = hstore,
               PROCEDURE = hstore_to_array
        );
    EXCEPTION WHEN duplicate_function OR duplicate_object THEN
        IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend WHERE classid='pg_catalog.pg_operator'::pg_catalog.regclass AND objid=(SELECT oid FROM pg_catalog.pg_operator WHERE oprnamespace=ns AND oprname='%%' AND oprleft=0 AND oprright='hstore'::pg_catalog.regtype) AND refclassid='pg_catalog.pg_extension'::pg_catalog.regclass AND refobjid=ext AND deptype='e') THEN
            RAISE;
        END IF;
    END;
    BEGIN
        CREATE OPERATOR %# (
               RIGHTARG = hstore,
               PROCEDURE = hstore_to_matrix
        );
    EXCEPTION WHEN duplicate_function OR duplicate_object THEN
        IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend WHERE classid='pg_catalog.pg_operator'::pg_catalog.regclass AND objid=(SELECT oid FROM pg_catalog.pg_operator WHERE oprnamespace=ns AND oprname='%#' AND oprleft=0 AND oprright='hstore'::pg_catalog.regtype) AND refclassid='pg_catalog.pg_extension'::pg_catalog.regclass AND refobjid=ext AND deptype='e') THEN
            RAISE;
        END IF;
    END;
    BEGIN
        CREATE FUNCTION populate_record(anyelement,hstore)
        RETURNS anyelement
        AS 'MODULE_PATHNAME', 'hstore_populate_record'
        LANGUAGE C IMMUTABLE NOT FENCED;
    EXCEPTION WHEN duplicate_function OR duplicate_object THEN
        IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend WHERE classid='pg_catalog.pg_proc'::pg_catalog.regclass AND objid=(SELECT oid FROM pg_catalog.pg_proc WHERE pronamespace=ns AND proname='populate_record' AND proargtypes=('anyelement'::pg_catalog.regtype::oid::text || ' ' || 'hstore'::pg_catalog.regtype::oid::text)::pg_catalog.oidvector) AND refclassid='pg_catalog.pg_extension'::pg_catalog.regclass AND refobjid=ext AND deptype='e') THEN
            RAISE;
        END IF;
    END;
    BEGIN
        CREATE OPERATOR #= (
            LEFTARG = anyelement,
            RIGHTARG = hstore,
            PROCEDURE = populate_record
        );
    EXCEPTION WHEN duplicate_function OR duplicate_object THEN
        IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend WHERE classid='pg_catalog.pg_operator'::pg_catalog.regclass AND objid=(SELECT oid FROM pg_catalog.pg_operator WHERE oprnamespace=ns AND oprname='#=' AND oprleft='anyelement'::pg_catalog.regtype AND oprright='hstore'::pg_catalog.regtype) AND refclassid='pg_catalog.pg_extension'::pg_catalog.regclass AND refobjid=ext AND deptype='e') THEN
            RAISE;
        END IF;
    END;
    BEGIN
        CREATE FUNCTION hstore_eq(hstore,hstore)
        RETURNS boolean
        AS 'MODULE_PATHNAME','hstore_eq'
        LANGUAGE C STRICT IMMUTABLE NOT FENCED;
    EXCEPTION WHEN duplicate_function OR duplicate_object THEN
        IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend WHERE classid='pg_catalog.pg_proc'::pg_catalog.regclass AND objid=(SELECT oid FROM pg_catalog.pg_proc WHERE pronamespace=ns AND proname='hstore_eq' AND proargtypes=('hstore'::pg_catalog.regtype::oid::text || ' ' || 'hstore'::pg_catalog.regtype::oid::text)::pg_catalog.oidvector) AND refclassid='pg_catalog.pg_extension'::pg_catalog.regclass AND refobjid=ext AND deptype='e') THEN
            RAISE;
        END IF;
    END;
    BEGIN
        CREATE FUNCTION hstore_ne(hstore,hstore)
        RETURNS boolean
        AS 'MODULE_PATHNAME','hstore_ne'
        LANGUAGE C STRICT IMMUTABLE NOT FENCED;
    EXCEPTION WHEN duplicate_function OR duplicate_object THEN
        IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend WHERE classid='pg_catalog.pg_proc'::pg_catalog.regclass AND objid=(SELECT oid FROM pg_catalog.pg_proc WHERE pronamespace=ns AND proname='hstore_ne' AND proargtypes=('hstore'::pg_catalog.regtype::oid::text || ' ' || 'hstore'::pg_catalog.regtype::oid::text)::pg_catalog.oidvector) AND refclassid='pg_catalog.pg_extension'::pg_catalog.regclass AND refobjid=ext AND deptype='e') THEN
            RAISE;
        END IF;
    END;
    BEGIN
        CREATE FUNCTION hstore_gt(hstore,hstore)
        RETURNS boolean
        AS 'MODULE_PATHNAME','hstore_gt'
        LANGUAGE C STRICT IMMUTABLE NOT FENCED;
    EXCEPTION WHEN duplicate_function OR duplicate_object THEN
        IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend WHERE classid='pg_catalog.pg_proc'::pg_catalog.regclass AND objid=(SELECT oid FROM pg_catalog.pg_proc WHERE pronamespace=ns AND proname='hstore_gt' AND proargtypes=('hstore'::pg_catalog.regtype::oid::text || ' ' || 'hstore'::pg_catalog.regtype::oid::text)::pg_catalog.oidvector) AND refclassid='pg_catalog.pg_extension'::pg_catalog.regclass AND refobjid=ext AND deptype='e') THEN
            RAISE;
        END IF;
    END;
    BEGIN
        CREATE FUNCTION hstore_ge(hstore,hstore)
        RETURNS boolean
        AS 'MODULE_PATHNAME','hstore_ge'
        LANGUAGE C STRICT IMMUTABLE NOT FENCED;
    EXCEPTION WHEN duplicate_function OR duplicate_object THEN
        IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend WHERE classid='pg_catalog.pg_proc'::pg_catalog.regclass AND objid=(SELECT oid FROM pg_catalog.pg_proc WHERE pronamespace=ns AND proname='hstore_ge' AND proargtypes=('hstore'::pg_catalog.regtype::oid::text || ' ' || 'hstore'::pg_catalog.regtype::oid::text)::pg_catalog.oidvector) AND refclassid='pg_catalog.pg_extension'::pg_catalog.regclass AND refobjid=ext AND deptype='e') THEN
            RAISE;
        END IF;
    END;
    BEGIN
        CREATE FUNCTION hstore_lt(hstore,hstore)
        RETURNS boolean
        AS 'MODULE_PATHNAME','hstore_lt'
        LANGUAGE C STRICT IMMUTABLE NOT FENCED;
    EXCEPTION WHEN duplicate_function OR duplicate_object THEN
        IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend WHERE classid='pg_catalog.pg_proc'::pg_catalog.regclass AND objid=(SELECT oid FROM pg_catalog.pg_proc WHERE pronamespace=ns AND proname='hstore_lt' AND proargtypes=('hstore'::pg_catalog.regtype::oid::text || ' ' || 'hstore'::pg_catalog.regtype::oid::text)::pg_catalog.oidvector) AND refclassid='pg_catalog.pg_extension'::pg_catalog.regclass AND refobjid=ext AND deptype='e') THEN
            RAISE;
        END IF;
    END;
    BEGIN
        CREATE FUNCTION hstore_le(hstore,hstore)
        RETURNS boolean
        AS 'MODULE_PATHNAME','hstore_le'
        LANGUAGE C STRICT IMMUTABLE NOT FENCED;
    EXCEPTION WHEN duplicate_function OR duplicate_object THEN
        IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend WHERE classid='pg_catalog.pg_proc'::pg_catalog.regclass AND objid=(SELECT oid FROM pg_catalog.pg_proc WHERE pronamespace=ns AND proname='hstore_le' AND proargtypes=('hstore'::pg_catalog.regtype::oid::text || ' ' || 'hstore'::pg_catalog.regtype::oid::text)::pg_catalog.oidvector) AND refclassid='pg_catalog.pg_extension'::pg_catalog.regclass AND refobjid=ext AND deptype='e') THEN
            RAISE;
        END IF;
    END;
    BEGIN
        CREATE FUNCTION hstore_cmp(hstore,hstore)
        RETURNS integer
        AS 'MODULE_PATHNAME','hstore_cmp'
        LANGUAGE C STRICT IMMUTABLE NOT FENCED;
    EXCEPTION WHEN duplicate_function OR duplicate_object THEN
        IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend WHERE classid='pg_catalog.pg_proc'::pg_catalog.regclass AND objid=(SELECT oid FROM pg_catalog.pg_proc WHERE pronamespace=ns AND proname='hstore_cmp' AND proargtypes=('hstore'::pg_catalog.regtype::oid::text || ' ' || 'hstore'::pg_catalog.regtype::oid::text)::pg_catalog.oidvector) AND refclassid='pg_catalog.pg_extension'::pg_catalog.regclass AND refobjid=ext AND deptype='e') THEN
            RAISE;
        END IF;
    END;
    BEGIN
        CREATE OPERATOR = (
               LEFTARG = hstore,
               RIGHTARG = hstore,
               PROCEDURE = hstore_eq,
               COMMUTATOR = =,
               NEGATOR = <>,
               RESTRICT = eqsel,
               JOIN = eqjoinsel,
               MERGES,
               HASHES
        );
    EXCEPTION WHEN duplicate_function OR duplicate_object THEN
        IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend WHERE classid='pg_catalog.pg_operator'::pg_catalog.regclass AND objid=(SELECT oid FROM pg_catalog.pg_operator WHERE oprnamespace=ns AND oprname='=' AND oprleft='hstore'::pg_catalog.regtype AND oprright='hstore'::pg_catalog.regtype) AND refclassid='pg_catalog.pg_extension'::pg_catalog.regclass AND refobjid=ext AND deptype='e') THEN
            RAISE;
        END IF;
    END;
    BEGIN
        CREATE OPERATOR <> (
               LEFTARG = hstore,
               RIGHTARG = hstore,
               PROCEDURE = hstore_ne,
               COMMUTATOR = <>,
               NEGATOR = =,
               RESTRICT = neqsel,
               JOIN = neqjoinsel
        );
    EXCEPTION WHEN duplicate_function OR duplicate_object THEN
        IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend WHERE classid='pg_catalog.pg_operator'::pg_catalog.regclass AND objid=(SELECT oid FROM pg_catalog.pg_operator WHERE oprnamespace=ns AND oprname='<>' AND oprleft='hstore'::pg_catalog.regtype AND oprright='hstore'::pg_catalog.regtype) AND refclassid='pg_catalog.pg_extension'::pg_catalog.regclass AND refobjid=ext AND deptype='e') THEN
            RAISE;
        END IF;
    END;
    BEGIN
        CREATE OPERATOR #<# (
               LEFTARG = hstore,
               RIGHTARG = hstore,
               PROCEDURE = hstore_lt,
               COMMUTATOR = #>#,
               NEGATOR = #>=#,
               RESTRICT = scalarltsel,
               JOIN = scalarltjoinsel
        );
    EXCEPTION WHEN duplicate_function OR duplicate_object THEN
        IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend WHERE classid='pg_catalog.pg_operator'::pg_catalog.regclass AND objid=(SELECT oid FROM pg_catalog.pg_operator WHERE oprnamespace=ns AND oprname='#<#' AND oprleft='hstore'::pg_catalog.regtype AND oprright='hstore'::pg_catalog.regtype) AND refclassid='pg_catalog.pg_extension'::pg_catalog.regclass AND refobjid=ext AND deptype='e') THEN
            RAISE;
        END IF;
    END;
    BEGIN
        CREATE OPERATOR #<=# (
               LEFTARG = hstore,
               RIGHTARG = hstore,
               PROCEDURE = hstore_le,
               COMMUTATOR = #>=#,
               NEGATOR = #>#,
               RESTRICT = scalarltsel,
               JOIN = scalarltjoinsel
        );
    EXCEPTION WHEN duplicate_function OR duplicate_object THEN
        IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend WHERE classid='pg_catalog.pg_operator'::pg_catalog.regclass AND objid=(SELECT oid FROM pg_catalog.pg_operator WHERE oprnamespace=ns AND oprname='#<=#' AND oprleft='hstore'::pg_catalog.regtype AND oprright='hstore'::pg_catalog.regtype) AND refclassid='pg_catalog.pg_extension'::pg_catalog.regclass AND refobjid=ext AND deptype='e') THEN
            RAISE;
        END IF;
    END;
    BEGIN
        CREATE OPERATOR #># (
               LEFTARG = hstore,
               RIGHTARG = hstore,
               PROCEDURE = hstore_gt,
               COMMUTATOR = #<#,
               NEGATOR = #<=#,
               RESTRICT = scalargtsel,
               JOIN = scalargtjoinsel
        );
    EXCEPTION WHEN duplicate_function OR duplicate_object THEN
        IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend WHERE classid='pg_catalog.pg_operator'::pg_catalog.regclass AND objid=(SELECT oid FROM pg_catalog.pg_operator WHERE oprnamespace=ns AND oprname='#>#' AND oprleft='hstore'::pg_catalog.regtype AND oprright='hstore'::pg_catalog.regtype) AND refclassid='pg_catalog.pg_extension'::pg_catalog.regclass AND refobjid=ext AND deptype='e') THEN
            RAISE;
        END IF;
    END;
    BEGIN
        CREATE OPERATOR #>=# (
               LEFTARG = hstore,
               RIGHTARG = hstore,
               PROCEDURE = hstore_ge,
               COMMUTATOR = #<=#,
               NEGATOR = #<#,
               RESTRICT = scalargtsel,
               JOIN = scalargtjoinsel
        );
    EXCEPTION WHEN duplicate_function OR duplicate_object THEN
        IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend WHERE classid='pg_catalog.pg_operator'::pg_catalog.regclass AND objid=(SELECT oid FROM pg_catalog.pg_operator WHERE oprnamespace=ns AND oprname='#>=#' AND oprleft='hstore'::pg_catalog.regtype AND oprright='hstore'::pg_catalog.regtype) AND refclassid='pg_catalog.pg_extension'::pg_catalog.regclass AND refobjid=ext AND deptype='e') THEN
            RAISE;
        END IF;
    END;
    BEGIN
        CREATE OPERATOR CLASS btree_hstore_ops
        DEFAULT FOR TYPE hstore USING btree
        AS
            OPERATOR    1   #<# ,
            OPERATOR    2   #<=# ,
            OPERATOR    3   = ,
            OPERATOR    4   #>=# ,
            OPERATOR    5   #># ,
            FUNCTION    1   hstore_cmp(hstore,hstore);
    EXCEPTION WHEN duplicate_function OR duplicate_object THEN
        IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend WHERE classid='pg_catalog.pg_opclass'::pg_catalog.regclass AND objid=(SELECT oid FROM pg_catalog.pg_opclass WHERE opcnamespace=ns AND opcname='btree_hstore_ops' AND opcmethod=(SELECT oid FROM pg_catalog.pg_am WHERE amname='btree')) AND refclassid='pg_catalog.pg_extension'::pg_catalog.regclass AND refobjid=ext AND deptype='e') THEN
            RAISE;
        END IF;
    END;
    BEGIN
        CREATE FUNCTION hstore_hash(hstore)
        RETURNS integer
        AS 'MODULE_PATHNAME','hstore_hash'
        LANGUAGE C STRICT IMMUTABLE NOT FENCED;
    EXCEPTION WHEN duplicate_function OR duplicate_object THEN
        IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend WHERE classid='pg_catalog.pg_proc'::pg_catalog.regclass AND objid=(SELECT oid FROM pg_catalog.pg_proc WHERE pronamespace=ns AND proname='hstore_hash' AND proargtypes=('hstore'::pg_catalog.regtype::oid::text)::pg_catalog.oidvector) AND refclassid='pg_catalog.pg_extension'::pg_catalog.regclass AND refobjid=ext AND deptype='e') THEN
            RAISE;
        END IF;
    END;
    BEGIN
        CREATE OPERATOR CLASS hash_hstore_ops
        DEFAULT FOR TYPE hstore USING hash
        AS
            OPERATOR    1   = ,
            FUNCTION    1   hstore_hash(hstore);
    EXCEPTION WHEN duplicate_function OR duplicate_object THEN
        IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend WHERE classid='pg_catalog.pg_opclass'::pg_catalog.regclass AND objid=(SELECT oid FROM pg_catalog.pg_opclass WHERE opcnamespace=ns AND opcname='hash_hstore_ops' AND opcmethod=(SELECT oid FROM pg_catalog.pg_am WHERE amname='hash')) AND refclassid='pg_catalog.pg_extension'::pg_catalog.regclass AND refobjid=ext AND deptype='e') THEN
            RAISE;
        END IF;
    END;
    BEGIN
        CREATE TYPE ghstore;
    EXCEPTION WHEN duplicate_function OR duplicate_object THEN
        IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend WHERE classid='pg_catalog.pg_type'::pg_catalog.regclass AND objid=(SELECT oid FROM pg_catalog.pg_type WHERE typnamespace=ns AND typname='ghstore') AND refclassid='pg_catalog.pg_extension'::pg_catalog.regclass AND refobjid=ext AND deptype='e') THEN
            RAISE;
        END IF;
    END;
    BEGIN
        CREATE FUNCTION ghstore_in(cstring)
        RETURNS ghstore
        AS 'MODULE_PATHNAME'
        LANGUAGE C STRICT IMMUTABLE NOT FENCED;
    EXCEPTION WHEN duplicate_function OR duplicate_object THEN
        IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend WHERE classid='pg_catalog.pg_proc'::pg_catalog.regclass AND objid=(SELECT oid FROM pg_catalog.pg_proc WHERE pronamespace=ns AND proname='ghstore_in' AND proargtypes=('cstring'::pg_catalog.regtype::oid::text)::pg_catalog.oidvector) AND refclassid='pg_catalog.pg_extension'::pg_catalog.regclass AND refobjid=ext AND deptype='e') THEN
            RAISE;
        END IF;
    END;
    BEGIN
        CREATE FUNCTION ghstore_out(ghstore)
        RETURNS cstring
        AS 'MODULE_PATHNAME'
        LANGUAGE C STRICT IMMUTABLE NOT FENCED;
    EXCEPTION WHEN duplicate_function OR duplicate_object THEN
        IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend WHERE classid='pg_catalog.pg_proc'::pg_catalog.regclass AND objid=(SELECT oid FROM pg_catalog.pg_proc WHERE pronamespace=ns AND proname='ghstore_out' AND proargtypes=('ghstore'::pg_catalog.regtype::oid::text)::pg_catalog.oidvector) AND refclassid='pg_catalog.pg_extension'::pg_catalog.regclass AND refobjid=ext AND deptype='e') THEN
            RAISE;
        END IF;
    END;
    BEGIN
        CREATE TYPE ghstore (
                INTERNALLENGTH = -1,
                INPUT = ghstore_in,
                OUTPUT = ghstore_out
        );
    EXCEPTION WHEN duplicate_function OR duplicate_object THEN
        IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend WHERE classid='pg_catalog.pg_type'::pg_catalog.regclass AND objid=(SELECT oid FROM pg_catalog.pg_type WHERE typnamespace=ns AND typname='ghstore') AND refclassid='pg_catalog.pg_extension'::pg_catalog.regclass AND refobjid=ext AND deptype='e') THEN
            RAISE;
        END IF;
    END;
    BEGIN
        CREATE FUNCTION ghstore_compress(internal)
        RETURNS internal
        AS 'MODULE_PATHNAME'
        LANGUAGE C IMMUTABLE STRICT NOT FENCED;
    EXCEPTION WHEN duplicate_function OR duplicate_object THEN
        IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend WHERE classid='pg_catalog.pg_proc'::pg_catalog.regclass AND objid=(SELECT oid FROM pg_catalog.pg_proc WHERE pronamespace=ns AND proname='ghstore_compress' AND proargtypes=('internal'::pg_catalog.regtype::oid::text)::pg_catalog.oidvector) AND refclassid='pg_catalog.pg_extension'::pg_catalog.regclass AND refobjid=ext AND deptype='e') THEN
            RAISE;
        END IF;
    END;
    BEGIN
        CREATE FUNCTION ghstore_decompress(internal)
        RETURNS internal
        AS 'MODULE_PATHNAME'
        LANGUAGE C IMMUTABLE STRICT NOT FENCED;
    EXCEPTION WHEN duplicate_function OR duplicate_object THEN
        IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend WHERE classid='pg_catalog.pg_proc'::pg_catalog.regclass AND objid=(SELECT oid FROM pg_catalog.pg_proc WHERE pronamespace=ns AND proname='ghstore_decompress' AND proargtypes=('internal'::pg_catalog.regtype::oid::text)::pg_catalog.oidvector) AND refclassid='pg_catalog.pg_extension'::pg_catalog.regclass AND refobjid=ext AND deptype='e') THEN
            RAISE;
        END IF;
    END;
    BEGIN
        CREATE FUNCTION ghstore_penalty(internal,internal,internal)
        RETURNS internal
        AS 'MODULE_PATHNAME'
        LANGUAGE C IMMUTABLE STRICT NOT FENCED;
    EXCEPTION WHEN duplicate_function OR duplicate_object THEN
        IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend WHERE classid='pg_catalog.pg_proc'::pg_catalog.regclass AND objid=(SELECT oid FROM pg_catalog.pg_proc WHERE pronamespace=ns AND proname='ghstore_penalty' AND proargtypes=('internal'::pg_catalog.regtype::oid::text || ' ' || 'internal'::pg_catalog.regtype::oid::text || ' ' || 'internal'::pg_catalog.regtype::oid::text)::pg_catalog.oidvector) AND refclassid='pg_catalog.pg_extension'::pg_catalog.regclass AND refobjid=ext AND deptype='e') THEN
            RAISE;
        END IF;
    END;
    BEGIN
        CREATE FUNCTION ghstore_picksplit(internal, internal)
        RETURNS internal
        AS 'MODULE_PATHNAME'
        LANGUAGE C IMMUTABLE STRICT NOT FENCED;
    EXCEPTION WHEN duplicate_function OR duplicate_object THEN
        IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend WHERE classid='pg_catalog.pg_proc'::pg_catalog.regclass AND objid=(SELECT oid FROM pg_catalog.pg_proc WHERE pronamespace=ns AND proname='ghstore_picksplit' AND proargtypes=('internal'::pg_catalog.regtype::oid::text || ' ' || 'internal'::pg_catalog.regtype::oid::text)::pg_catalog.oidvector) AND refclassid='pg_catalog.pg_extension'::pg_catalog.regclass AND refobjid=ext AND deptype='e') THEN
            RAISE;
        END IF;
    END;
    BEGIN
        CREATE FUNCTION ghstore_union(internal, internal)
        RETURNS internal
        AS 'MODULE_PATHNAME'
        LANGUAGE C IMMUTABLE STRICT NOT FENCED;
    EXCEPTION WHEN duplicate_function OR duplicate_object THEN
        IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend WHERE classid='pg_catalog.pg_proc'::pg_catalog.regclass AND objid=(SELECT oid FROM pg_catalog.pg_proc WHERE pronamespace=ns AND proname='ghstore_union' AND proargtypes=('internal'::pg_catalog.regtype::oid::text || ' ' || 'internal'::pg_catalog.regtype::oid::text)::pg_catalog.oidvector) AND refclassid='pg_catalog.pg_extension'::pg_catalog.regclass AND refobjid=ext AND deptype='e') THEN
            RAISE;
        END IF;
    END;
    BEGIN
        CREATE FUNCTION ghstore_same(internal, internal, internal)
        RETURNS internal
        AS 'MODULE_PATHNAME'
        LANGUAGE C IMMUTABLE STRICT NOT FENCED;
    EXCEPTION WHEN duplicate_function OR duplicate_object THEN
        IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend WHERE classid='pg_catalog.pg_proc'::pg_catalog.regclass AND objid=(SELECT oid FROM pg_catalog.pg_proc WHERE pronamespace=ns AND proname='ghstore_same' AND proargtypes=('internal'::pg_catalog.regtype::oid::text || ' ' || 'internal'::pg_catalog.regtype::oid::text || ' ' || 'internal'::pg_catalog.regtype::oid::text)::pg_catalog.oidvector) AND refclassid='pg_catalog.pg_extension'::pg_catalog.regclass AND refobjid=ext AND deptype='e') THEN
            RAISE;
        END IF;
    END;
    BEGIN
        CREATE FUNCTION ghstore_consistent(internal,internal,int,oid,internal)
        RETURNS bool
        AS 'MODULE_PATHNAME'
        LANGUAGE C IMMUTABLE STRICT NOT FENCED;
    EXCEPTION WHEN duplicate_function OR duplicate_object THEN
        IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend WHERE classid='pg_catalog.pg_proc'::pg_catalog.regclass AND objid=(SELECT oid FROM pg_catalog.pg_proc WHERE pronamespace=ns AND proname='ghstore_consistent' AND proargtypes=('internal'::pg_catalog.regtype::oid::text || ' ' || 'internal'::pg_catalog.regtype::oid::text || ' ' || 'int'::pg_catalog.regtype::oid::text || ' ' || 'oid'::pg_catalog.regtype::oid::text || ' ' || 'internal'::pg_catalog.regtype::oid::text)::pg_catalog.oidvector) AND refclassid='pg_catalog.pg_extension'::pg_catalog.regclass AND refobjid=ext AND deptype='e') THEN
            RAISE;
        END IF;
    END;
    BEGIN
        CREATE OPERATOR CLASS gist_hstore_ops
        DEFAULT FOR TYPE hstore USING gist
        AS
            OPERATOR        7       @> ,
            OPERATOR        9       ?(hstore,text) ,
            OPERATOR        10      ?|(hstore,text[]) ,
            OPERATOR        11      ?&(hstore,text[]) ,
                OPERATOR        13      @ ,
                FUNCTION        1       ghstore_consistent (internal, internal, int, oid, internal),
                FUNCTION        2       ghstore_union (internal, internal),
                FUNCTION        3       ghstore_compress (internal),
                FUNCTION        4       ghstore_decompress (internal),
                FUNCTION        5       ghstore_penalty (internal, internal, internal),
                FUNCTION        6       ghstore_picksplit (internal, internal),
                FUNCTION        7       ghstore_same (internal, internal, internal),
                STORAGE         ghstore;
    EXCEPTION WHEN duplicate_function OR duplicate_object THEN
        IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend WHERE classid='pg_catalog.pg_opclass'::pg_catalog.regclass AND objid=(SELECT oid FROM pg_catalog.pg_opclass WHERE opcnamespace=ns AND opcname='gist_hstore_ops' AND opcmethod=(SELECT oid FROM pg_catalog.pg_am WHERE amname='gist')) AND refclassid='pg_catalog.pg_extension'::pg_catalog.regclass AND refobjid=ext AND deptype='e') THEN
            RAISE;
        END IF;
    END;
    BEGIN
        CREATE FUNCTION gin_extract_hstore(internal, internal)
        RETURNS internal
        AS 'MODULE_PATHNAME'
        LANGUAGE C IMMUTABLE STRICT NOT FENCED;
    EXCEPTION WHEN duplicate_function OR duplicate_object THEN
        IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend WHERE classid='pg_catalog.pg_proc'::pg_catalog.regclass AND objid=(SELECT oid FROM pg_catalog.pg_proc WHERE pronamespace=ns AND proname='gin_extract_hstore' AND proargtypes=('internal'::pg_catalog.regtype::oid::text || ' ' || 'internal'::pg_catalog.regtype::oid::text)::pg_catalog.oidvector) AND refclassid='pg_catalog.pg_extension'::pg_catalog.regclass AND refobjid=ext AND deptype='e') THEN
            RAISE;
        END IF;
    END;
    BEGIN
        CREATE FUNCTION gin_extract_hstore_query(internal, internal, int2, internal, internal)
        RETURNS internal
        AS 'MODULE_PATHNAME'
        LANGUAGE C IMMUTABLE STRICT NOT FENCED;
    EXCEPTION WHEN duplicate_function OR duplicate_object THEN
        IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend WHERE classid='pg_catalog.pg_proc'::pg_catalog.regclass AND objid=(SELECT oid FROM pg_catalog.pg_proc WHERE pronamespace=ns AND proname='gin_extract_hstore_query' AND proargtypes=('internal'::pg_catalog.regtype::oid::text || ' ' || 'internal'::pg_catalog.regtype::oid::text || ' ' || 'int2'::pg_catalog.regtype::oid::text || ' ' || 'internal'::pg_catalog.regtype::oid::text || ' ' || 'internal'::pg_catalog.regtype::oid::text)::pg_catalog.oidvector) AND refclassid='pg_catalog.pg_extension'::pg_catalog.regclass AND refobjid=ext AND deptype='e') THEN
            RAISE;
        END IF;
    END;
    BEGIN
        CREATE FUNCTION gin_consistent_hstore(internal, int2, internal, int4, internal, internal)
        RETURNS bool
        AS 'MODULE_PATHNAME'
        LANGUAGE C IMMUTABLE STRICT NOT FENCED;
    EXCEPTION WHEN duplicate_function OR duplicate_object THEN
        IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend WHERE classid='pg_catalog.pg_proc'::pg_catalog.regclass AND objid=(SELECT oid FROM pg_catalog.pg_proc WHERE pronamespace=ns AND proname='gin_consistent_hstore' AND proargtypes=('internal'::pg_catalog.regtype::oid::text || ' ' || 'int2'::pg_catalog.regtype::oid::text || ' ' || 'internal'::pg_catalog.regtype::oid::text || ' ' || 'int4'::pg_catalog.regtype::oid::text || ' ' || 'internal'::pg_catalog.regtype::oid::text || ' ' || 'internal'::pg_catalog.regtype::oid::text)::pg_catalog.oidvector) AND refclassid='pg_catalog.pg_extension'::pg_catalog.regclass AND refobjid=ext AND deptype='e') THEN
            RAISE;
        END IF;
    END;
    BEGIN
        CREATE OPERATOR CLASS gin_hstore_ops
        DEFAULT FOR TYPE hstore USING gin
        AS
            OPERATOR        7       @>,
            OPERATOR        9       ?(hstore,text),
            OPERATOR        10      ?|(hstore,text[]),
            OPERATOR        11      ?&(hstore,text[]),
            FUNCTION        1       pg_catalog.bttextcmp(text,text),
            FUNCTION        2       gin_extract_hstore(internal, internal),
            FUNCTION        3       gin_extract_hstore_query(internal, internal, int2, internal, internal),
            FUNCTION        4       gin_consistent_hstore(internal, int2, internal, int4, internal, internal),
            STORAGE         text;
    EXCEPTION WHEN duplicate_function OR duplicate_object THEN
        IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend WHERE classid='pg_catalog.pg_opclass'::pg_catalog.regclass AND objid=(SELECT oid FROM pg_catalog.pg_opclass WHERE opcnamespace=ns AND opcname='gin_hstore_ops' AND opcmethod=(SELECT oid FROM pg_catalog.pg_am WHERE amname='gin')) AND refclassid='pg_catalog.pg_extension'::pg_catalog.regclass AND refobjid=ext AND deptype='e') THEN
            RAISE;
        END IF;
    END;
    BEGIN
        CREATE OPERATOR CLASS ubtree_hstore_ops
        DEFAULT FOR TYPE hstore USING ubtree
        AS OPERATOR 1 #<#, OPERATOR 2 #<=#, OPERATOR 3 =,
           OPERATOR 4 #>=#, OPERATOR 5 #>#, FUNCTION 1 hstore_cmp(hstore,hstore);
    EXCEPTION WHEN duplicate_function OR duplicate_object THEN
        IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend WHERE classid='pg_catalog.pg_opclass'::pg_catalog.regclass AND objid=(SELECT oid FROM pg_catalog.pg_opclass WHERE opcnamespace=ns AND opcname='ubtree_hstore_ops' AND opcmethod=(SELECT oid FROM pg_catalog.pg_am WHERE amname='ubtree')) AND refclassid='pg_catalog.pg_extension'::pg_catalog.regclass AND refobjid=ext AND deptype='e') THEN
            RAISE;
        END IF;
    END;
END
$$;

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
    UPDATE pg_catalog.pg_proc SET proargtypes=(gh::text || ' ' || gh::text || ' ' || 'internal'::pg_catalog.regtype::oid::text)::pg_catalog.oidvector
    WHERE pronamespace=ns AND proname='ghstore_same'
      AND proargtypes=('internal'::pg_catalog.regtype::oid::text || ' ' || 'internal'::pg_catalog.regtype::oid::text || ' ' || 'internal'::pg_catalog.regtype::oid::text)::pg_catalog.oidvector;
    UPDATE pg_catalog.pg_proc SET proargtypes=('internal'::pg_catalog.regtype::oid::text || ' ' || hs::text || ' ' || 'int2'::pg_catalog.regtype::oid::text || ' ' || 'oid'::pg_catalog.regtype::oid::text || ' ' || 'internal'::pg_catalog.regtype::oid::text)::pg_catalog.oidvector
    WHERE pronamespace=ns AND proname='ghstore_consistent'
      AND proargtypes=('internal'::pg_catalog.regtype::oid::text || ' ' || 'internal'::pg_catalog.regtype::oid::text || ' ' || 'int'::pg_catalog.regtype::oid::text || ' ' || 'oid'::pg_catalog.regtype::oid::text || ' ' || 'internal'::pg_catalog.regtype::oid::text)::pg_catalog.oidvector;
    UPDATE pg_catalog.pg_proc SET proargtypes=(hs::text || ' ' || 'internal'::pg_catalog.regtype::oid::text)::pg_catalog.oidvector
    WHERE pronamespace=ns AND proname='gin_extract_hstore'
      AND proargtypes=('internal'::pg_catalog.regtype::oid::text || ' ' || 'internal'::pg_catalog.regtype::oid::text)::pg_catalog.oidvector;
    UPDATE pg_catalog.pg_proc SET proargtypes=(hs::text || ' ' || 'internal'::pg_catalog.regtype::oid::text || ' ' || 'int2'::pg_catalog.regtype::oid::text || ' ' || 'internal'::pg_catalog.regtype::oid::text || ' ' || 'internal'::pg_catalog.regtype::oid::text)::pg_catalog.oidvector
    WHERE pronamespace=ns AND proname='gin_extract_hstore_query'
      AND proargtypes=('internal'::pg_catalog.regtype::oid::text || ' ' || 'internal'::pg_catalog.regtype::oid::text || ' ' || 'int2'::pg_catalog.regtype::oid::text || ' ' || 'internal'::pg_catalog.regtype::oid::text || ' ' || 'internal'::pg_catalog.regtype::oid::text)::pg_catalog.oidvector;
    UPDATE pg_catalog.pg_proc SET proargtypes=('internal'::pg_catalog.regtype::oid::text || ' ' || 'int2'::pg_catalog.regtype::oid::text || ' ' || hs::text || ' ' || 'int4'::pg_catalog.regtype::oid::text || ' ' || 'internal'::pg_catalog.regtype::oid::text || ' ' || 'internal'::pg_catalog.regtype::oid::text)::pg_catalog.oidvector
    WHERE pronamespace=ns AND proname='gin_consistent_hstore'
      AND proargtypes=('internal'::pg_catalog.regtype::oid::text || ' ' || 'int2'::pg_catalog.regtype::oid::text || ' ' || 'internal'::pg_catalog.regtype::oid::text || ' ' || 'int4'::pg_catalog.regtype::oid::text || ' ' || 'internal'::pg_catalog.regtype::oid::text || ' ' || 'internal'::pg_catalog.regtype::oid::text)::pg_catalog.oidvector;
    UPDATE pg_catalog.pg_proc SET prorettype=gh
    WHERE pronamespace=ns AND proname='ghstore_union' AND pronargs=2;
END
$$;

CREATE FUNCTION hstore_to_json(hstore) RETURNS json
AS 'MODULE_PATHNAME', 'hstore_to_json' LANGUAGE C IMMUTABLE STRICT NOT FENCED;

CREATE FUNCTION hstore_to_json_loose(hstore) RETURNS json
AS 'MODULE_PATHNAME', 'hstore_to_json_loose' LANGUAGE C IMMUTABLE STRICT NOT FENCED;

CREATE FUNCTION hstore_to_jsonb(hstore) RETURNS jsonb
AS 'MODULE_PATHNAME', 'hstore_to_jsonb' LANGUAGE C IMMUTABLE STRICT NOT FENCED;

CREATE FUNCTION hstore_to_jsonb_loose(hstore) RETURNS jsonb
AS 'MODULE_PATHNAME', 'hstore_to_jsonb_loose' LANGUAGE C IMMUTABLE STRICT NOT FENCED;

CREATE FUNCTION hstore_hash_extended(hstore,bigint) RETURNS bigint
AS 'MODULE_PATHNAME', 'hstore_hash_extended' LANGUAGE C IMMUTABLE STRICT NOT FENCED;

CREATE CAST (hstore AS json) WITH FUNCTION hstore_to_json(hstore);
CREATE CAST (hstore AS jsonb) WITH FUNCTION hstore_to_jsonb(hstore);
