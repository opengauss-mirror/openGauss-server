/* Upgrade the original openGauss pg_stat_statements 1.1 directly to 1.11. */
\echo Use "ALTER EXTENSION pg_stat_statements UPDATE TO '1.11'" to load this file. \quit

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
DROP FUNCTION pg_stat_statements();
DROP FUNCTION pg_stat_statements_reset();

CREATE FUNCTION pg_stat_statements(IN showtext boolean,
    OUT userid oid,
    OUT dbid oid,
    OUT toplevel bool,
    OUT queryid bigint,
    OUT query text,
    OUT plans int8,
    OUT total_plan_time float8,
    OUT min_plan_time float8,
    OUT max_plan_time float8,
    OUT mean_plan_time float8,
    OUT stddev_plan_time float8,
    OUT calls int8,
    OUT total_exec_time float8,
    OUT min_exec_time float8,
    OUT max_exec_time float8,
    OUT mean_exec_time float8,
    OUT stddev_exec_time float8,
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
    OUT shared_blk_read_time float8,
    OUT shared_blk_write_time float8,
    OUT local_blk_read_time float8,
    OUT local_blk_write_time float8,
    OUT temp_blk_read_time float8,
    OUT temp_blk_write_time float8,
    OUT wal_records int8,
    OUT wal_fpi int8,
    OUT wal_bytes numeric,
    OUT jit_functions int8,
    OUT jit_generation_time float8,
    OUT jit_inlining_count int8,
    OUT jit_inlining_time float8,
    OUT jit_optimization_count int8,
    OUT jit_optimization_time float8,
    OUT jit_emission_count int8,
    OUT jit_emission_time float8,
    OUT jit_deform_count int8,
    OUT jit_deform_time float8,
    OUT stats_since timestamp with time zone,
    OUT minmax_stats_since timestamp with time zone
)
RETURNS SETOF record
AS 'MODULE_PATHNAME', 'pg_stat_statements_1_11'
LANGUAGE C STRICT VOLATILE;

CREATE VIEW pg_stat_statements AS
  SELECT * FROM pg_stat_statements(true);

GRANT SELECT ON pg_stat_statements TO PUBLIC;

CREATE FUNCTION pg_stat_statements_reset(IN userid Oid DEFAULT 0,
	IN dbid Oid DEFAULT 0,
	IN queryid bigint DEFAULT 0,
	IN minmax_only boolean DEFAULT false
)
RETURNS timestamp with time zone
AS 'MODULE_PATHNAME', 'pg_stat_statements_reset_1_11'
LANGUAGE C STRICT;

-- Don't want this to be available to non-superusers.
REVOKE ALL ON FUNCTION pg_stat_statements_reset(Oid, Oid, bigint, boolean) FROM PUBLIC;

CREATE FUNCTION pg_stat_statements_info(
    OUT dealloc bigint,
    OUT stats_reset timestamp with time zone
)
RETURNS record
AS 'MODULE_PATHNAME'
LANGUAGE C STRICT VOLATILE;

CREATE VIEW pg_stat_statements_info AS
  SELECT * FROM pg_stat_statements_info();

GRANT SELECT ON pg_stat_statements_info TO PUBLIC;
