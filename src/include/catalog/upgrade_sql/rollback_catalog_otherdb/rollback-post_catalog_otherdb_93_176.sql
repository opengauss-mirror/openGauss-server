-- ============================================================
-- pg_statistic_history ACL + pg_stats_history view rollback (version: 93176)
-- Drop the pg_stats_history view introduced by upgrade 93_176 and restore the
-- pre-upgrade ACL (PUBLIC SELECT) on pg_catalog.pg_statistic_history.
-- ============================================================
DROP VIEW IF EXISTS pg_catalog.pg_stats_history CASCADE;
GRANT SELECT ON pg_catalog.pg_statistic_history TO PUBLIC;
