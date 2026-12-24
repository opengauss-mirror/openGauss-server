CREATE TABLE opfusion_epq (id int, k int, s text, v int) WITH (storage_type = astore);
CREATE INDEX opfusion_epq_k ON opfusion_epq (id, k);
CREATE INDEX opfusion_epq_s ON opfusion_epq (id, s);
INSERT INTO opfusion_epq SELECT i, 0, 'a', 10 FROM generate_series(1, 6) AS i;

-- Signal only after the update. A different advisory lock identifies each row.
-- Commit only once the reader is waiting on this writer's transaction ID.
CREATE FUNCTION opfusion_epq_wait_reader(row_id int) RETURNS void AS $$
BEGIN
    PERFORM pg_advisory_xact_lock('opfusion_epq'::regclass::int, row_id);
    FOR i IN 1..500 LOOP
        IF EXISTS (
            SELECT 1 FROM pg_locks h JOIN pg_locks w ON h.transactionid = w.transactionid
            WHERE h.locktype = 'transactionid' AND h.granted AND h.sessionid = pg_current_sessid()
              AND w.locktype = 'transactionid' AND NOT w.granted AND w.sessionid <> h.sessionid
        ) THEN
            RETURN;
        END IF;
        PERFORM pg_sleep(0.01);
    END LOOP;
    RAISE EXCEPTION 'reader did not block on row %', row_id;
END;
$$ LANGUAGE plpgsql;

-- Observe the signal without acquiring the lock or waiting for the writer to commit.
CREATE FUNCTION opfusion_epq_wait_writer(row_id int) RETURNS void AS $$
BEGIN
    FOR i IN 1..500 LOOP
        IF EXISTS (
            SELECT 1 FROM pg_locks
            WHERE locktype = 'advisory' AND classid = 'opfusion_epq'::regclass
              AND objid = row_id::oid AND objsubid = 2 AND granted
        ) THEN
            RETURN;
        END IF;
        PERFORM pg_sleep(0.01);
    END LOOP;
    RAISE EXCEPTION 'writer did not update row %', row_id;
END;
$$ LANGUAGE plpgsql;

\pset format unaligned
SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL READ COMMITTED;
SET allow_concurrent_tuple_update = on;
SET enable_opfusion = on;
SET explain_perf_mode = normal;
SET enable_indexscan = on;
SET enable_seqscan = off;
SET enable_bitmapscan = off;

-- Run the writer and its readiness check in two gsql workers. The check
-- finishes first, freeing a worker for the top-level statement under test.
-- The writer waits for that statement to block before committing.

-- A key updated from zero to NULL must not match any of these three statements.
EXPLAIN (COSTS OFF) UPDATE opfusion_epq SET v = 99 WHERE id = 1 AND k = 0;
\parallel on 2
DO $$ BEGIN
    UPDATE opfusion_epq SET k = NULL WHERE id = 1;
    PERFORM opfusion_epq_wait_reader(1);
END $$;
SELECT opfusion_epq_wait_writer(1);
UPDATE opfusion_epq SET v = 99 WHERE id = 1 AND k = 0;
\parallel off

EXPLAIN (COSTS OFF) DELETE FROM opfusion_epq WHERE id = 2 AND k = 0;
\parallel on 2
DO $$ BEGIN
    UPDATE opfusion_epq SET k = NULL WHERE id = 2;
    PERFORM opfusion_epq_wait_reader(2);
END $$;
SELECT opfusion_epq_wait_writer(2);
DELETE FROM opfusion_epq WHERE id = 2 AND k = 0;
\parallel off

EXPLAIN (COSTS OFF) SELECT id AS returned_row_id FROM opfusion_epq WHERE id = 3 AND k = 0 FOR UPDATE;
\parallel on 2
DO $$ BEGIN
    UPDATE opfusion_epq SET k = NULL WHERE id = 3;
    PERFORM opfusion_epq_wait_reader(3);
END $$;
SELECT opfusion_epq_wait_writer(3);
SELECT id AS returned_row_id FROM opfusion_epq WHERE id = 3 AND k = 0 FOR UPDATE;
\parallel off

-- Recheck both outcomes of a comparison with the indexed column on the right.
EXPLAIN (COSTS OFF) UPDATE opfusion_epq SET v = 99 WHERE id = 4 AND 5 > k;
\parallel on 2
DO $$ BEGIN
    UPDATE opfusion_epq SET k = 3 WHERE id = 4;
    PERFORM opfusion_epq_wait_reader(4);
END $$;
SELECT opfusion_epq_wait_writer(4);
UPDATE opfusion_epq SET v = 99 WHERE id = 4 AND 5 > k;
\parallel off

EXPLAIN (COSTS OFF) UPDATE opfusion_epq SET v = 99 WHERE id = 5 AND 5 > k;
\parallel on 2
DO $$ BEGIN
    UPDATE opfusion_epq SET k = 8 WHERE id = 5;
    PERFORM opfusion_epq_wait_reader(5);
END $$;
SELECT opfusion_epq_wait_writer(5);
UPDATE opfusion_epq SET v = 99 WHERE id = 5 AND 5 > k;
\parallel off

-- The updated text still matches. Rechecking without collation raises 42P22.
EXPLAIN (COSTS OFF) UPDATE opfusion_epq SET v = 99 WHERE id = 6 AND s < 'z';
\parallel on 2
DO $$ BEGIN
    UPDATE opfusion_epq SET s = 'b' WHERE id = 6;
    PERFORM opfusion_epq_wait_reader(6);
END $$;
SELECT opfusion_epq_wait_writer(6);
UPDATE opfusion_epq SET v = 99 WHERE id = 6 AND s < 'z';
\parallel off

SELECT id, k IS NULL AS key_is_null, k, s, v FROM opfusion_epq ORDER BY id;

-- An expression key becomes INDEX_VAR in the scan, but EPQ needs the original
-- expression. The general executor must recheck the updated tuple.
CREATE INDEX opfusion_epq_expr ON opfusion_epq ((k + 1));
INSERT INTO opfusion_epq VALUES (7, 1, 'c', 10);
EXPLAIN (COSTS OFF) UPDATE opfusion_epq SET v = 99 WHERE k + 1 = 2;
\parallel on 2
DO $$ BEGIN
    UPDATE opfusion_epq SET k = 2, v = 20 WHERE id = 7;
    PERFORM opfusion_epq_wait_reader(7);
END $$;
SELECT opfusion_epq_wait_writer(7);
UPDATE opfusion_epq SET v = 99 WHERE k + 1 = 2;
\parallel off
SELECT id, k, v FROM opfusion_epq WHERE id = 7;

EXPLAIN (COSTS OFF) DELETE FROM opfusion_epq WHERE (k + 1) IS NULL;
EXPLAIN (COSTS OFF) SELECT id FROM opfusion_epq WHERE 2 = k + 1 FOR UPDATE;

-- Remove the competing (id, s) index so IS NULL is an index condition.
DROP INDEX opfusion_epq_s;
-- The row no longer matches IS NULL after the writer changes the key.
INSERT INTO opfusion_epq VALUES (8, NULL, 'd', 10);
EXPLAIN (COSTS OFF) DELETE FROM opfusion_epq WHERE id = 8 AND k IS NULL;
\parallel on 2
DO $$ BEGIN
    UPDATE opfusion_epq SET k = 4 WHERE id = 8;
    PERFORM opfusion_epq_wait_reader(8);
END $$;
SELECT opfusion_epq_wait_writer(8);
DELETE FROM opfusion_epq WHERE id = 8 AND k IS NULL;
\parallel off
SELECT id, k, v FROM opfusion_epq WHERE id = 8;

DROP FUNCTION opfusion_epq_wait_writer(int);
DROP FUNCTION opfusion_epq_wait_reader(int);
DROP TABLE opfusion_epq;
