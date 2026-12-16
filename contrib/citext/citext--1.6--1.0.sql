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
 AND p.proname IN ('regexp_match','regexp_matches','citext_hash_extended','citext_pattern_cmp','citext_pattern_lt','citext_pattern_le','citext_pattern_gt','citext_pattern_ge')) THEN
 RAISE EXCEPTION USING ERRCODE='2BP01', MESSAGE='cannot downgrade citext while views depend on changed functions';
 END IF;
END $$;
-- Also protect views that refer to the new operators rather than functions.
DO $$ BEGIN
 IF EXISTS (SELECT 1 FROM pg_catalog.pg_depend d
 JOIN pg_catalog.pg_operator o ON d.refclassid='pg_catalog.pg_operator'::regclass AND o.oid=d.refobjid
 JOIN pg_catalog.pg_extension e ON e.extnamespace=o.oprnamespace AND e.extname='citext'
 WHERE d.classid='pg_catalog.pg_rewrite'::regclass AND o.oprname IN ('~<~','~<=~','~>=~','~>~')) THEN
 RAISE EXCEPTION USING ERRCODE='2BP01', MESSAGE='cannot downgrade citext while views depend on pattern operators';
 END IF;
END $$;
DO $$ BEGIN
 IF EXISTS (SELECT 1 FROM pg_catalog.pg_depend d
 JOIN pg_catalog.pg_class idx ON d.classid='pg_catalog.pg_class'::regclass AND idx.oid=d.objid AND idx.relkind='i'
 JOIN pg_catalog.pg_opclass c ON d.refclassid='pg_catalog.pg_opclass'::regclass AND d.refobjid=c.oid
 JOIN pg_catalog.pg_extension e ON e.extnamespace=c.opcnamespace AND e.extname='citext'
 JOIN pg_catalog.pg_am a ON a.oid=c.opcmethod
 WHERE c.opcname='citext_pattern_ops' OR (c.opcname='citext_ops' AND a.amname='ubtree')) THEN
 RAISE EXCEPTION USING ERRCODE='2BP01', MESSAGE='drop indexes using new citext operator classes before downgrading';
 END IF;
END $$;
DROP OPERATOR CLASS citext_pattern_ops USING btree;
DROP OPERATOR FAMILY citext_pattern_ops USING btree;
DROP OPERATOR CLASS citext_pattern_ops USING ubtree;
DROP OPERATOR FAMILY citext_pattern_ops USING ubtree;
DROP OPERATOR CLASS citext_ops USING ubtree;
DROP OPERATOR FAMILY citext_ops USING ubtree;
DROP OPERATOR ~<~ (citext,citext);
DROP OPERATOR ~<=~ (citext,citext);
DROP OPERATOR ~>=~ (citext,citext);
DROP OPERATOR ~>~ (citext,citext);
DROP FUNCTION citext_pattern_lt(citext,citext);
DROP FUNCTION citext_pattern_le(citext,citext);
DROP FUNCTION citext_pattern_gt(citext,citext);
DROP FUNCTION citext_pattern_ge(citext,citext);
DROP FUNCTION citext_pattern_cmp(citext,citext);
DROP FUNCTION citext_hash_extended(citext,bigint);
DROP FUNCTION regexp_match(citext,citext);
DROP FUNCTION regexp_match(citext,citext,text);
ALTER EXTENSION citext DROP FUNCTION regexp_matches(citext,citext);
DROP FUNCTION regexp_matches(citext,citext);
ALTER EXTENSION citext DROP FUNCTION regexp_matches(citext,citext,text);
DROP FUNCTION regexp_matches(citext,citext,text);
CREATE FUNCTION regexp_matches( citext, citext ) RETURNS TEXT[] AS $$
    SELECT pg_catalog.regexp_matches( $1::pg_catalog.text, $2::pg_catalog.text, 'i' );
$$ LANGUAGE SQL IMMUTABLE STRICT;

CREATE FUNCTION regexp_matches( citext, citext, text ) RETURNS TEXT[] AS $$
    SELECT pg_catalog.regexp_matches( $1::pg_catalog.text, $2::pg_catalog.text, CASE WHEN pg_catalog.strpos($3, 'c') = 0 THEN  $3 || 'i' ELSE $3 END );
$$ LANGUAGE SQL IMMUTABLE STRICT;

UPDATE pg_catalog.pg_aggregate SET aggcollectfn=0 WHERE aggfnoid IN ('min(citext)'::regprocedure,'max(citext)'::regprocedure);
