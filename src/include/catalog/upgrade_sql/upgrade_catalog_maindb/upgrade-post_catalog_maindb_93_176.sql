REVOKE ALL ON pg_catalog.pg_statistic_history FROM PUBLIC;

CREATE OR REPLACE VIEW pg_catalog.pg_stats_history AS
    SELECT
        n.nspname AS schemaname,
        c.relname AS tablename,
        a.attname AS attname,
        h.stainherit AS inherited,
        h.stanullfrac AS null_frac,
        h.stawidth AS avg_width,
        h.stadistinct AS n_distinct,
        h.stadndistinct As n_dndistinct,
        h.last_analyzetime,
        h.current_analyzetime,
        CASE
            WHEN h.stakind1 = 1 THEN h.stavalues1
            WHEN h.stakind2 = 1 THEN h.stavalues2
            WHEN h.stakind3 = 1 THEN h.stavalues3
            WHEN h.stakind4 = 1 THEN h.stavalues4
            WHEN h.stakind5 = 1 THEN h.stavalues5
        END AS most_common_vals,
        CASE
            WHEN h.stakind1 = 1 THEN h.stanumbers1
            WHEN h.stakind2 = 1 THEN h.stanumbers2
            WHEN h.stakind3 = 1 THEN h.stanumbers3
            WHEN h.stakind4 = 1 THEN h.stanumbers4
            WHEN h.stakind5 = 1 THEN h.stanumbers5
        END AS most_common_freqs,
        CASE
            WHEN h.stakind1 = 2 THEN h.stavalues1
            WHEN h.stakind2 = 2 THEN h.stavalues2
            WHEN h.stakind3 = 2 THEN h.stavalues3
            WHEN h.stakind4 = 2 THEN h.stavalues4
            WHEN h.stakind5 = 2 THEN h.stavalues5
        END AS histogram_bounds,
        CASE
            WHEN h.stakind1 = 3 THEN h.stanumbers1[1]
            WHEN h.stakind2 = 3 THEN h.stanumbers2[1]
            WHEN h.stakind3 = 3 THEN h.stanumbers3[1]
            WHEN h.stakind4 = 3 THEN h.stanumbers4[1]
            WHEN h.stakind5 = 3 THEN h.stanumbers5[1]
        END AS correlation,
        CASE
            WHEN h.stakind1 = 4 THEN h.stavalues1
            WHEN h.stakind2 = 4 THEN h.stavalues2
            WHEN h.stakind3 = 4 THEN h.stavalues3
            WHEN h.stakind4 = 4 THEN h.stavalues4
            WHEN h.stakind5 = 4 THEN h.stavalues5
        END AS most_common_elems,
        CASE
            WHEN h.stakind1 = 4 THEN h.stanumbers1
            WHEN h.stakind2 = 4 THEN h.stanumbers2
            WHEN h.stakind3 = 4 THEN h.stanumbers3
            WHEN h.stakind4 = 4 THEN h.stanumbers4
            WHEN h.stakind5 = 4 THEN h.stanumbers5
        END AS most_common_elem_freqs,
        CASE
            WHEN h.stakind1 = 5 THEN h.stanumbers1
            WHEN h.stakind2 = 5 THEN h.stanumbers2
            WHEN h.stakind3 = 5 THEN h.stanumbers3
            WHEN h.stakind4 = 5 THEN h.stanumbers4
            WHEN h.stakind5 = 5 THEN h.stanumbers5
        END AS elem_count_histogram
    FROM pg_catalog.pg_statistic_history h
         JOIN pg_catalog.pg_class c ON (c.oid = h.starelid)
         JOIN pg_catalog.pg_attribute a ON (a.attrelid = c.oid AND a.attnum = h.staattnum)
         LEFT JOIN pg_catalog.pg_namespace n ON (n.oid = c.relnamespace)
    WHERE h.statype = 'c'
          AND h.partid = 0
          AND h.staattnum > 0
          AND c.relkind IN ('r', 'p', 'f', 'm')
          AND NOT a.attisdropped
          AND pg_catalog.has_column_privilege(c.oid, a.attnum, 'select');

GRANT SELECT ON pg_catalog.pg_stats_history TO PUBLIC;
