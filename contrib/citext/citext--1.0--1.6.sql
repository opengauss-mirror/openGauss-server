-- Load using CREATE/ALTER EXTENSION only.
\echo Use CREATE/ALTER EXTENSION citext to load this file. \quit

-- Native RESTRICT does not reliably protect dependent views.
DO $$ BEGIN
 IF EXISTS (
 SELECT 1 FROM pg_catalog.pg_depend d
 JOIN pg_catalog.pg_depend m ON m.classid=d.refclassid AND m.objid=d.refobjid
 JOIN pg_catalog.pg_proc p ON p.oid=m.objid AND m.classid='pg_catalog.pg_proc'::regclass
 JOIN pg_catalog.pg_extension e ON m.refobjid=e.oid AND m.refclassid='pg_catalog.pg_extension'::regclass
 WHERE e.extname='citext' AND m.deptype='e' AND d.classid='pg_catalog.pg_rewrite'::regclass
 AND p.proname IN ('regexp_matches')) THEN
 RAISE EXCEPTION USING ERRCODE='2BP01', MESSAGE='cannot change citext regexp_matches return type while dependent views exist';
 END IF;
END $$;
/* First we have to remove them from the extension */
ALTER EXTENSION citext DROP FUNCTION regexp_matches( citext, citext );
ALTER EXTENSION citext DROP FUNCTION regexp_matches( citext, citext, text );

/* Then we can drop them */
DROP FUNCTION regexp_matches( citext, citext );
DROP FUNCTION regexp_matches( citext, citext, text );

/* Now redefine */
CREATE FUNCTION regexp_matches( citext, citext ) RETURNS SETOF TEXT[] AS $$
    SELECT pg_catalog.regexp_matches( $1::pg_catalog.text, $2::pg_catalog.text, 'i' );
$$ LANGUAGE SQL IMMUTABLE STRICT ROWS 1;

CREATE FUNCTION regexp_matches( citext, citext, text ) RETURNS SETOF TEXT[] AS $$
    SELECT pg_catalog.regexp_matches( $1::pg_catalog.text, $2::pg_catalog.text, CASE WHEN pg_catalog.strpos($3, 'c') = 0 THEN  $3 || 'i' ELSE $3 END );
$$ LANGUAGE SQL IMMUTABLE STRICT ROWS 10;
-- Use the native set-returning regex engine to implement scalar PG regexp_match.
CREATE FUNCTION regexp_match(citext, citext, text) RETURNS text[] AS $$
BEGIN
    IF pg_catalog.strpos($3, 'g') > 0 THEN
        RAISE EXCEPTION USING ERRCODE='22023', MESSAGE='regexp_match() does not support the global option';
    END IF;
    RETURN (SELECT pg_catalog.regexp_matches($1::pg_catalog.text, $2::pg_catalog.text,
        CASE WHEN pg_catalog.strpos($3, 'c') = 0 THEN $3 || 'i' ELSE $3 END) LIMIT 1);
END
$$ LANGUAGE plpgsql IMMUTABLE STRICT;
CREATE FUNCTION regexp_match(citext, citext) RETURNS text[] AS $$
    SELECT (SELECT pg_catalog.regexp_matches($1::pg_catalog.text, $2::pg_catalog.text, 'i') LIMIT 1);
$$ LANGUAGE SQL IMMUTABLE STRICT;
CREATE FUNCTION citext_pattern_lt( citext, citext )
RETURNS bool
AS 'MODULE_PATHNAME'
LANGUAGE C IMMUTABLE STRICT;

CREATE FUNCTION citext_pattern_le( citext, citext )
RETURNS bool
AS 'MODULE_PATHNAME'
LANGUAGE C IMMUTABLE STRICT;

CREATE FUNCTION citext_pattern_gt( citext, citext )
RETURNS bool
AS 'MODULE_PATHNAME'
LANGUAGE C IMMUTABLE STRICT;

CREATE FUNCTION citext_pattern_ge( citext, citext )
RETURNS bool
AS 'MODULE_PATHNAME'
LANGUAGE C IMMUTABLE STRICT;

CREATE OPERATOR ~<~ (
    LEFTARG    = CITEXT,
    RIGHTARG   = CITEXT,
    NEGATOR    = ~>=~,
    COMMUTATOR = ~>~,
    PROCEDURE  = citext_pattern_lt,
    RESTRICT   = scalarltsel,
    JOIN       = scalarltjoinsel
);

CREATE OPERATOR ~<=~ (
    LEFTARG    = CITEXT,
    RIGHTARG   = CITEXT,
    NEGATOR    = ~>~,
    COMMUTATOR = ~>=~,
    PROCEDURE  = citext_pattern_le,
    RESTRICT   = scalarltsel,
    JOIN       = scalarltjoinsel
);

CREATE OPERATOR ~>=~ (
    LEFTARG    = CITEXT,
    RIGHTARG   = CITEXT,
    NEGATOR    = ~<~,
    COMMUTATOR = ~<=~,
    PROCEDURE  = citext_pattern_ge,
    RESTRICT   = scalargtsel,
    JOIN       = scalargtjoinsel
);

CREATE OPERATOR ~>~ (
    LEFTARG    = CITEXT,
    RIGHTARG   = CITEXT,
    NEGATOR    = ~<=~,
    COMMUTATOR = ~<~,
    PROCEDURE  = citext_pattern_gt,
    RESTRICT   = scalargtsel,
    JOIN       = scalargtjoinsel
);

CREATE FUNCTION citext_pattern_cmp(citext, citext)
RETURNS int4
AS 'MODULE_PATHNAME'
LANGUAGE C STRICT IMMUTABLE;

CREATE OPERATOR CLASS citext_pattern_ops
FOR TYPE CITEXT USING btree AS
    OPERATOR    1   ~<~  (citext, citext),
    OPERATOR    2   ~<=~ (citext, citext),
    OPERATOR    3   =    (citext, citext),
    OPERATOR    4   ~>=~ (citext, citext),
    OPERATOR    5   ~>~  (citext, citext),
    FUNCTION    1   citext_pattern_cmp(citext, citext);
CREATE FUNCTION citext_hash_extended(citext, int8)
RETURNS int8
AS 'MODULE_PATHNAME'
LANGUAGE C STRICT IMMUTABLE;

-- Native hash AM has one support slot; extended hash is callable SQL.
-- UStore uses its own B-tree access method.
CREATE OPERATOR CLASS citext_ops DEFAULT FOR TYPE citext USING ubtree AS
 OPERATOR 1 < (citext,citext), OPERATOR 2 <= (citext,citext),
 OPERATOR 3 = (citext,citext), OPERATOR 4 >= (citext,citext),
 OPERATOR 5 > (citext,citext), FUNCTION 1 citext_cmp(citext,citext);
CREATE OPERATOR CLASS citext_pattern_ops FOR TYPE citext USING ubtree AS
 OPERATOR 1 ~<~ (citext,citext), OPERATOR 2 ~<=~ (citext,citext),
 OPERATOR 3 = (citext,citext), OPERATOR 4 ~>=~ (citext,citext),
 OPERATOR 5 ~>~ (citext,citext), FUNCTION 1 citext_pattern_cmp(citext,citext);
-- Native equivalent of PG COMBINEFUNC, preserving aggregate OIDs.
UPDATE pg_catalog.pg_aggregate SET aggcollectfn=aggtransfn
WHERE aggfnoid IN ('min(citext)'::regprocedure, 'max(citext)'::regprocedure);
