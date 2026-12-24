-- Run through CREATE/ALTER EXTENSION, not as a standalone SQL script.
\echo Use CREATE EXTENSION or ALTER EXTENSION pg_trgm to load this file. \quit

-- Native DROP FUNCTION may leave dependent views invalid instead of rejecting
-- the drop. Refuse downgrade before removing any 1.6 objects in that case.
DO $$
BEGIN
    IF EXISTS (
        SELECT 1
        FROM pg_catalog.pg_depend v
        JOIN pg_catalog.pg_depend m
          ON m.classid=v.refclassid AND m.objid=v.refobjid
        JOIN pg_catalog.pg_proc p ON m.classid='pg_catalog.pg_proc'::regclass AND p.oid=m.objid
        JOIN pg_catalog.pg_extension e
          ON m.refclassid='pg_catalog.pg_extension'::regclass AND m.refobjid=e.oid
        WHERE e.extname='pg_trgm' AND m.deptype='e'
          AND v.classid='pg_catalog.pg_rewrite'::regclass
          AND (p.proname IN (
              'word_similarity', 'word_similarity_op', 'word_similarity_commutator_op',
              'word_similarity_dist_op', 'word_similarity_dist_commutator_op',
              'strict_word_similarity', 'strict_word_similarity_op',
              'strict_word_similarity_commutator_op', 'strict_word_similarity_dist_op',
              'strict_word_similarity_dist_commutator_op', 'gin_trgm_triconsistent')
              OR (p.proname='gtrgm_distance' AND p.pronargs=5))
    ) THEN
        RAISE EXCEPTION USING ERRCODE='2BP01',
            MESSAGE='cannot downgrade pg_trgm: a view depends on functions added after 1.0',
            HINT='Remove or replace the dependent view before downgrading.';
    END IF;
END
$$;

-- Remove only loose family members added after 1.0; keep existing index OIDs.
ALTER OPERATOR FAMILY gist_trgm_ops USING gist DROP
    OPERATOR 5 (text,text), OPERATOR 6 (text,text),
    OPERATOR 7 (text,text), OPERATOR 8 (text,text),
    OPERATOR 9 (text,text), OPERATOR 10 (text,text), OPERATOR 11 (text,text),
    FUNCTION 8 (text,text);
ALTER OPERATOR FAMILY gist_trgm_ops USING gist ADD
    FUNCTION 8 (text,text) gtrgm_distance(internal,text,int,oid);
ALTER OPERATOR FAMILY gin_trgm_ops USING gin DROP
    OPERATOR 5 (text,text), OPERATOR 6 (text,text),
    OPERATOR 7 (text,text), OPERATOR 9 (text,text), OPERATOR 11 (text,text),
    FUNCTION 6 (text,text);
DROP OPERATOR <% (text,text);
DROP OPERATOR %> (text,text);
DROP OPERATOR <<-> (text,text);
DROP OPERATOR <->> (text,text);
DROP OPERATOR <<% (text,text);
DROP OPERATOR %>> (text,text);
DROP OPERATOR <<<-> (text,text);
DROP OPERATOR <->>> (text,text);
DROP FUNCTION word_similarity(text,text);
DROP FUNCTION word_similarity_op(text,text);
DROP FUNCTION word_similarity_commutator_op(text,text);
DROP FUNCTION word_similarity_dist_op(text,text);
DROP FUNCTION word_similarity_dist_commutator_op(text,text);
DROP FUNCTION strict_word_similarity(text,text);
DROP FUNCTION strict_word_similarity_op(text,text);
DROP FUNCTION strict_word_similarity_commutator_op(text,text);
DROP FUNCTION strict_word_similarity_dist_op(text,text);
DROP FUNCTION strict_word_similarity_dist_commutator_op(text,text);
DROP FUNCTION gin_trgm_triconsistent(internal,int2,text,int4,internal,internal,internal);
DROP FUNCTION gtrgm_distance(internal,text,int,oid,internal);
