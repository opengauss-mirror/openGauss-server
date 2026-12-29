-- Run through CREATE/ALTER EXTENSION.
\echo Use CREATE/ALTER EXTENSION ltree to load this file. \quit

DO $$
BEGIN
 IF EXISTS (
  SELECT 1 FROM pg_catalog.pg_depend d
  JOIN pg_catalog.pg_proc p ON d.refclassid='pg_catalog.pg_proc'::regclass AND d.refobjid=p.oid
  JOIN pg_catalog.pg_extension e ON p.pronamespace=e.extnamespace
  WHERE e.extname='ltree' AND d.classid='pg_catalog.pg_rewrite'::regclass
    AND p.proname IN ('ltree_send','ltree_recv','lquery_send','lquery_recv','ltxtq_send','ltxtq_recv','hash_ltree','hash_ltree_extended')
 ) THEN
  RAISE EXCEPTION USING ERRCODE='2BP01', MESSAGE='cannot downgrade ltree: a view depends on a 1.3 function', HINT='Drop the dependent view before downgrading.';
 END IF;
END $$;
DROP OPERATOR CLASS hash_ltree_ops USING hash;
DROP OPERATOR FAMILY hash_ltree_ops USING hash;
UPDATE pg_catalog.pg_operator SET oprcanhash=false WHERE oid='=(ltree,ltree)'::regoperator;
DO $$
DECLARE ns oid;
BEGIN
 SELECT extnamespace INTO ns FROM pg_catalog.pg_extension WHERE extname='ltree';
 DELETE FROM pg_catalog.pg_depend WHERE classid='pg_catalog.pg_type'::regclass
 AND objid IN (SELECT oid FROM pg_catalog.pg_type WHERE typnamespace=ns AND typname IN ('ltree','lquery','ltxtquery'))
 AND refclassid='pg_catalog.pg_proc'::regclass
 AND refobjid IN (SELECT oid FROM pg_catalog.pg_proc WHERE pronamespace=ns AND proname IN ('ltree_recv','ltree_send','lquery_recv','lquery_send','ltxtq_recv','ltxtq_send'));
 UPDATE pg_catalog.pg_type SET typreceive=0,typsend=0
 WHERE typnamespace=ns AND typname IN ('ltree','lquery','ltxtquery');
END $$;
DROP FUNCTION hash_ltree(ltree);
DROP FUNCTION hash_ltree_extended(ltree,bigint);
DROP FUNCTION ltree_recv(internal);
DROP FUNCTION ltree_send(ltree);
DROP FUNCTION lquery_recv(internal);
DROP FUNCTION lquery_send(lquery);
DROP FUNCTION ltxtq_recv(internal);
DROP FUNCTION ltxtq_send(ltxtquery);
-- Restore native 1.0 signatures without replacing the support functions.
DO $$
DECLARE ns oid;
BEGIN
 SELECT extnamespace INTO ns FROM pg_catalog.pg_extension WHERE extname='ltree';
 UPDATE pg_catalog.pg_proc SET proargtypes=('internal'::regtype::oid::text || ' ' || 'internal'::regtype::oid::text || ' ' || 'int2'::regtype::oid::text || ' ' || 'oid'::regtype::oid::text || ' ' || 'internal'::regtype::oid::text)::oidvector
 WHERE pronamespace=ns AND proname IN ('ltree_consistent','_ltree_consistent') AND pronargs=5;
 UPDATE pg_catalog.pg_proc SET proargtypes=('internal'::regtype::oid::text || ' ' || 'internal'::regtype::oid::text || ' ' || 'internal'::regtype::oid::text)::oidvector
 WHERE pronamespace=ns AND proname IN ('ltree_same','_ltree_same') AND pronargs=3;
 UPDATE pg_catalog.pg_proc SET prorettype='int4'::regtype
 WHERE pronamespace=ns AND proname IN ('ltree_union','_ltree_union') AND pronargs=2;
END $$;

ALTER FUNCTION ltree_in(cstring) VOLATILE;
ALTER FUNCTION ltree_out(ltree) VOLATILE;
ALTER FUNCTION lquery_in(cstring) VOLATILE;
ALTER FUNCTION lquery_out(lquery) VOLATILE;
ALTER FUNCTION ltxtq_in(cstring) VOLATILE;
ALTER FUNCTION ltxtq_out(ltxtquery) VOLATILE;
ALTER FUNCTION ltree_gist_in(cstring) VOLATILE;
ALTER FUNCTION ltree_gist_out(ltree_gist) VOLATILE;
