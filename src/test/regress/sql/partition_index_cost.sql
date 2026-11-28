\pset format unaligned
\pset null NULL
-- A pruned index scan must retain its own heap-page estimate.
-- Only compare the scan's cost, not the cost of the additional join.
SET client_min_messages = warning;
CREATE SCHEMA pruned_index_cost;
SET search_path = pruned_index_cost, public;
SET query_dop = 1;
SET effective_cache_size = '1GB';
SET enable_indexscan = on;
SET enable_indexonlyscan = off;
SET partition_page_estimation = on;

CREATE TABLE cost_part (a integer, b integer, padding text)
PARTITION BY RANGE (a)
(
    PARTITION p1 VALUES LESS THAN (50),
    PARTITION p2 VALUES LESS THAN (MAXVALUE)
);
-- A coprime permutation keeps multiple keys per partition uncorrelated with heap order.
INSERT INTO cost_part
SELECT (i * 37) % 100 + 1, i, repeat('x', 80)
FROM generate_series(1, 24000) i;
CREATE INDEX cost_part_a ON cost_part (a) LOCAL;

CREATE TABLE cost_extra (a integer, padding text);
INSERT INTO cost_extra
SELECT i, repeat('x', 80) FROM generate_series(1, 48000) i;
ANALYZE cost_part;
ANALYZE cost_extra;

CREATE FUNCTION partition_scan_cost(query_text text,
    scan_label text DEFAULT 'Partitioned Index Scan using cost_part_a on cost_part p') RETURNS text
LANGUAGE plpgsql AS $$
DECLARE
    plan_line text;
    scan_cost text;
BEGIN
    FOR plan_line IN EXECUTE 'EXPLAIN ' || query_text LOOP
        IF position(scan_label IN plan_line) > 0 THEN
            scan_cost := substring(plan_line FROM 'cost=[^ ]+');
            IF scan_cost IS NULL THEN
                RAISE EXCEPTION 'Cannot extract partition scan cost';
            END IF;
            RETURN scan_cost;
        END IF;
    END LOOP;
    RAISE EXCEPTION 'Expected partition scan was not selected';
END;
$$;

SELECT
    partition_scan_cost(
        'SELECT /*+ indexscan(p) */ p.b FROM cost_part p WHERE p.a = 25')
    =
    partition_scan_cost(
        'SELECT /*+ leading((p e)) indexscan(p) */ p.b FROM cost_part p, cost_extra e WHERE p.a = 25')
    AS same_cost_with_page_estimation;

-- A single Bitmap Heap Scan must also retain the scanned heap's own size.
-- Force the intended node; an unexpected plan must fail the helper.
SET enable_indexscan = off;
SET enable_seqscan = off;
SET enable_bitmapscan = on;
SELECT
    partition_scan_cost(
        'SELECT p.b FROM cost_part p WHERE p.a = 25',
        'Partitioned Bitmap Heap Scan on cost_part p')
    =
    partition_scan_cost(
        'SELECT /*+ leading((p e)) */ p.b FROM cost_part p, cost_extra e WHERE p.a = 25',
        'Partitioned Bitmap Heap Scan on cost_part p')
    AS same_bitmap_cost_with_page_estimation;

RESET enable_bitmapscan;
RESET enable_seqscan;

RESET partition_page_estimation;
RESET enable_indexonlyscan;
RESET enable_indexscan;
RESET effective_cache_size;
RESET query_dop;
RESET search_path;
DROP SCHEMA pruned_index_cost CASCADE;
RESET client_min_messages;
\pset format aligned
\pset null ''
