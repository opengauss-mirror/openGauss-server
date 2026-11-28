\pset format unaligned
\pset null NULL
-- The sample-table MCV threshold follows the histogram target.
-- The sample is complete: 350 distinct values, 40 occurrences each, plus eight
-- extra occurrences of 1.  Only 1 lies between N / 301 and 1.25 * N / 350.
CREATE SCHEMA mcv_histogram_stats;
SET search_path = mcv_histogram_stats, public;
SET client_min_messages = warning;
SET enable_ai_stats = off;
CREATE TABLE mcv_hist_target(a int, b int);
INSERT INTO mcv_hist_target
SELECT i, i FROM generate_series(1, 350) AS i, generate_series(1, 40) AS j;
INSERT INTO mcv_hist_target SELECT 1, 1 FROM generate_series(1, 8) AS i;

SET default_statistics_target = -100;
-- Declaring extended statistics makes whole-table ANALYZE use the sample table
-- for both the single-column and the multicolumn statistics.
ALTER TABLE mcv_hist_target ADD STATISTICS ((a, b));
ANALYZE mcv_hist_target;
SELECT 'sample-table single-column' AS test, attname,
       n_distinct = 350 AS distinct_ok,
       most_common_vals::text AS mcv,
       array_length(most_common_freqs, 1) = 1 AS one_mcv,
       abs(most_common_freqs[1]::float8 - 48.0 / 14008) < 1e-7 AS freq_ok
FROM pg_stats
WHERE schemaname = 'mcv_histogram_stats' AND tablename = 'mcv_hist_target'
ORDER BY attname;
-- Extended MCV uses its own target because it has no histogram.
SELECT 1 <> ALL (ARRAY[stakind1, stakind2, stakind3, stakind4, stakind5]) AS no_multicolumn_mcv
FROM pg_catalog.pg_statistic_ext
WHERE starelid = 'mcv_hist_target'::regclass AND NOT stainherit;
DROP TABLE mcv_hist_target;
RESET search_path;
DROP SCHEMA mcv_histogram_stats;
RESET default_statistics_target;
RESET enable_ai_stats;
RESET client_min_messages;
\pset format aligned
\pset null ''
