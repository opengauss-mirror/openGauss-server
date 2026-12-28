-- ============================================================
-- pg_statistic_history ACL + pg_stats_history view rollback (version: 93176)
-- Drop the pg_stats_history view introduced by upgrade 93_176 and restore the
-- pre-upgrade ACL (PUBLIC SELECT) on pg_catalog.pg_statistic_history.
-- ============================================================
DROP VIEW IF EXISTS pg_catalog.pg_stats_history CASCADE;

-- OM can run rollback-post before upgrade-post 93_033 creates the table.
DO $rollback$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_catalog.pg_tables
               WHERE schemaname = 'pg_catalog' AND tablename = 'pg_statistic_history') THEN
        GRANT SELECT ON pg_catalog.pg_statistic_history TO PUBLIC;
    END IF;
END $rollback$;
