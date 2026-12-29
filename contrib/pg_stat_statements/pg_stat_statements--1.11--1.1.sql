/* Return SQL interfaces to 1.1; the upgraded library remains installed. */
\echo Use "ALTER EXTENSION pg_stat_statements UPDATE TO '1.1'" to load this file. \quit

-- openGauss DROP RESTRICT can invalidate dependent views. Check recorded
-- dependencies before changing any public view or function signature.
DO $guard$
DECLARE
    ext_oid oid;
BEGIN
    SELECT oid INTO ext_oid FROM pg_catalog.pg_extension WHERE extname='pg_stat_statements';
    IF EXISTS (
        SELECT 1 FROM pg_catalog.pg_depend d
        WHERE ((d.refclassid='pg_catalog.pg_class'::regclass AND d.refobjid IN (
            SELECT e.objid FROM pg_catalog.pg_depend e
            JOIN pg_catalog.pg_class c ON c.oid=e.objid
            WHERE e.refclassid='pg_catalog.pg_extension'::regclass AND e.refobjid=ext_oid
              AND e.classid='pg_catalog.pg_class'::regclass AND c.relkind='v'))
          OR (d.refclassid='pg_catalog.pg_proc'::regclass AND d.refobjid IN (
            SELECT e.objid FROM pg_catalog.pg_depend e
            WHERE e.refclassid='pg_catalog.pg_extension'::regclass AND e.refobjid=ext_oid
              AND e.classid='pg_catalog.pg_proc'::regclass)))
          AND d.deptype='n'
          AND NOT (d.classid='pg_catalog.pg_rewrite'::regclass AND d.objid IN (
            SELECT r.oid FROM pg_catalog.pg_rewrite r JOIN pg_catalog.pg_depend e ON e.objid=r.ev_class
            WHERE e.refclassid='pg_catalog.pg_extension'::regclass AND e.refobjid=ext_oid
              AND e.classid='pg_catalog.pg_class'::regclass))
    ) THEN
        RAISE EXCEPTION USING ERRCODE='2BP01',
            MESSAGE='cannot change pg_stat_statements version while other objects depend on its interfaces',
            HINT='Remove dependent views or functions first; business objects will not be dropped automatically.';
    END IF;
END
$guard$;

DROP VIEW pg_stat_statements;
DROP VIEW pg_stat_statements_info;
DROP FUNCTION pg_stat_statements(boolean);
DROP FUNCTION pg_stat_statements_info();
DROP FUNCTION pg_stat_statements_reset(oid,oid,bigint,boolean);

-- Register functions.
CREATE FUNCTION pg_stat_statements_reset()
RETURNS void
AS 'MODULE_PATHNAME'
LANGUAGE C;

CREATE FUNCTION pg_stat_statements(
    OUT userid oid,
    OUT dbid oid,
    OUT query text,
    OUT calls int8,
    OUT total_time float8,
    OUT rows int8,
    OUT shared_blks_hit int8,
    OUT shared_blks_read int8,
    OUT shared_blks_dirtied int8,
    OUT shared_blks_written int8,
    OUT local_blks_hit int8,
    OUT local_blks_read int8,
    OUT local_blks_dirtied int8,
    OUT local_blks_written int8,
    OUT temp_blks_read int8,
    OUT temp_blks_written int8,
    OUT blk_read_time float8,
    OUT blk_write_time float8
)
RETURNS SETOF record
AS 'MODULE_PATHNAME'
LANGUAGE C;

-- Register a view on the function for ease of use.
CREATE VIEW pg_stat_statements AS
  SELECT * FROM pg_stat_statements();

GRANT SELECT ON pg_stat_statements TO PUBLIC;

-- Don't want this to be available to non-superusers.
REVOKE ALL ON FUNCTION pg_stat_statements_reset() FROM PUBLIC;
