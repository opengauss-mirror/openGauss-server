-- Run through CREATE/ALTER EXTENSION.
\echo Use CREATE/ALTER EXTENSION ltree to load this file. \quit

-- Correct support signatures while preserving old index dependencies and OIDs.
DO $$
DECLARE ns oid; lt oid; la oid; gt oid;
BEGIN
 SELECT extnamespace INTO ns FROM pg_catalog.pg_extension WHERE extname='ltree';
 SELECT oid INTO lt FROM pg_catalog.pg_type WHERE typnamespace=ns AND typname='ltree';
 SELECT oid INTO la FROM pg_catalog.pg_type WHERE typnamespace=ns AND typname='_ltree';
 SELECT oid INTO gt FROM pg_catalog.pg_type WHERE typnamespace=ns AND typname='ltree_gist';
 UPDATE pg_catalog.pg_proc SET proargtypes=('internal'::regtype::oid::text || ' ' || lt::text || ' ' || 'int2'::regtype::oid::text || ' ' || 'oid'::regtype::oid::text || ' ' || 'internal'::regtype::oid::text)::oidvector
 WHERE pronamespace=ns AND proname='ltree_consistent' AND pronargs=5;
 UPDATE pg_catalog.pg_proc SET proargtypes=('internal'::regtype::oid::text || ' ' || la::text || ' ' || 'int2'::regtype::oid::text || ' ' || 'oid'::regtype::oid::text || ' ' || 'internal'::regtype::oid::text)::oidvector
 WHERE pronamespace=ns AND proname='_ltree_consistent' AND pronargs=5;
 UPDATE pg_catalog.pg_proc SET proargtypes=(gt::text || ' ' || gt::text || ' ' || 'internal'::regtype::oid::text)::oidvector
 WHERE pronamespace=ns AND proname IN ('ltree_same','_ltree_same') AND pronargs=3;
 UPDATE pg_catalog.pg_proc SET prorettype=gt
 WHERE pronamespace=ns AND proname IN ('ltree_union','_ltree_union') AND pronargs=2;
END $$;

CREATE FUNCTION ltree_recv(internal)
RETURNS ltree
AS 'MODULE_PATHNAME'
LANGUAGE C STRICT IMMUTABLE NOT FENCED;

CREATE FUNCTION ltree_send(ltree)
RETURNS bytea
AS 'MODULE_PATHNAME'
LANGUAGE C STRICT IMMUTABLE NOT FENCED;


CREATE FUNCTION lquery_recv(internal)
RETURNS lquery
AS 'MODULE_PATHNAME'
LANGUAGE C STRICT IMMUTABLE NOT FENCED;

CREATE FUNCTION lquery_send(lquery)
RETURNS bytea
AS 'MODULE_PATHNAME'
LANGUAGE C STRICT IMMUTABLE NOT FENCED;


CREATE FUNCTION ltxtq_recv(internal)
RETURNS ltxtquery
AS 'MODULE_PATHNAME'
LANGUAGE C STRICT IMMUTABLE NOT FENCED;

CREATE FUNCTION ltxtq_send(ltxtquery)
RETURNS bytea
AS 'MODULE_PATHNAME'
LANGUAGE C STRICT IMMUTABLE NOT FENCED;



-- Native ALTER TYPE lacks SET(RECEIVE,SEND); preserve the type OIDs.
DO $$
DECLARE ns oid; typ oid; recv oid; send oid; n text; prefix text;
BEGIN
 SELECT extnamespace INTO ns FROM pg_catalog.pg_extension WHERE extname='ltree';
 FOR n, prefix IN SELECT * FROM (VALUES ('ltree','ltree'),('lquery','lquery'),('ltxtquery','ltxtq')) AS v(t,p)
 LOOP
  SELECT oid INTO typ FROM pg_catalog.pg_type WHERE typnamespace=ns AND typname=n;
  SELECT oid INTO recv FROM pg_catalog.pg_proc WHERE pronamespace=ns AND proname=prefix || '_recv' AND pronargs=1;
  SELECT oid INTO send FROM pg_catalog.pg_proc WHERE pronamespace=ns AND proname=prefix || '_send' AND pronargs=1;
  UPDATE pg_catalog.pg_type SET typreceive=recv, typsend=send WHERE oid=typ;
  INSERT INTO pg_catalog.pg_depend(classid,objid,objsubid,refclassid,refobjid,refobjsubid,deptype)
   VALUES ('pg_catalog.pg_type'::regclass,typ,0,'pg_catalog.pg_proc'::regclass,recv,0,'n'),
          ('pg_catalog.pg_type'::regclass,typ,0,'pg_catalog.pg_proc'::regclass,send,0,'n');
 END LOOP;
END $$;

CREATE FUNCTION hash_ltree(ltree)
RETURNS integer
AS 'MODULE_PATHNAME'
LANGUAGE C STRICT IMMUTABLE NOT FENCED;

CREATE FUNCTION hash_ltree_extended(ltree, bigint)
RETURNS bigint
AS 'MODULE_PATHNAME'
LANGUAGE C STRICT IMMUTABLE NOT FENCED;

CREATE OPERATOR CLASS hash_ltree_ops
DEFAULT FOR TYPE ltree USING hash
AS
	OPERATOR	1	= ,
	FUNCTION	1	hash_ltree(ltree);

UPDATE pg_catalog.pg_operator SET oprcanhash=true WHERE oid='=(ltree,ltree)'::regoperator;

-- Match fresh-install volatility metadata.
ALTER FUNCTION ltree_in(cstring) IMMUTABLE;
ALTER FUNCTION ltree_out(ltree) IMMUTABLE;
ALTER FUNCTION lquery_in(cstring) IMMUTABLE;
ALTER FUNCTION lquery_out(lquery) IMMUTABLE;
ALTER FUNCTION ltxtq_in(cstring) IMMUTABLE;
ALTER FUNCTION ltxtq_out(ltxtquery) IMMUTABLE;
ALTER FUNCTION ltree_gist_in(cstring) IMMUTABLE;
ALTER FUNCTION ltree_gist_out(ltree_gist) IMMUTABLE;
