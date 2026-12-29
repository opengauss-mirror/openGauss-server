\pset format unaligned
CREATE TABLE opfusion_offset (id int PRIMARY KEY, k int, v int)
    WITH (storage_type = astore);
CREATE INDEX opfusion_offset_k ON opfusion_offset (k);
INSERT INTO opfusion_offset VALUES (1, 0, 10), (2, 1, 20), (3, 2, 30);

-- Probe each row from a separate session without relying on timing.
CREATE FUNCTION opfusion_offset_locked(row_id int) RETURNS boolean AS $$
DECLARE
    PRAGMA AUTONOMOUS_TRANSACTION;
BEGIN
    PERFORM id FROM opfusion_offset WHERE id = row_id FOR UPDATE NOWAIT;
    RETURN false;
EXCEPTION WHEN lock_not_available THEN
    RETURN true;
END;
$$ LANGUAGE plpgsql;

SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL READ COMMITTED;
SET allow_concurrent_tuple_update = on;
SET enable_opfusion = on;
SET explain_perf_mode = normal;
SET enable_indexscan = on;
SET enable_seqscan = off;
SET enable_bitmapscan = off;

BEGIN;
EXPLAIN (COSTS OFF) SELECT id FROM opfusion_offset WHERE id >= 1 ORDER BY id LIMIT 1 OFFSET 1 FOR UPDATE;
-- LIMIT 0 must avoid locking even the row that OFFSET would skip.
SELECT id FROM opfusion_offset WHERE id >= 1 ORDER BY id LIMIT 0 OFFSET 1 FOR UPDATE;
SELECT id, opfusion_offset_locked(id) FROM opfusion_offset ORDER BY id;
-- Lock the skipped row and the returned row, but stop before the third row.
SELECT id FROM opfusion_offset WHERE id >= 1 ORDER BY id LIMIT 1 OFFSET 1 FOR UPDATE;
SELECT id, opfusion_offset_locked(id) FROM opfusion_offset ORDER BY id;
-- Even when OFFSET exhausts the scan, the matching row must be locked.
SELECT id FROM opfusion_offset WHERE id = 3 LIMIT 1 OFFSET 1 FOR UPDATE;
SELECT opfusion_offset_locked(3);
ROLLBACK;
SELECT id, opfusion_offset_locked(id) FROM opfusion_offset ORDER BY id;

-- The writer signals after locking the row and commits when another
-- session waits on its transaction ID.
CREATE FUNCTION opfusion_offset_wait_reader() RETURNS void AS $$
BEGIN
    PERFORM pg_advisory_xact_lock('opfusion_offset'::regclass::int, 1);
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
    RAISE EXCEPTION 'reader did not block on the writer';
END;
$$ LANGUAGE plpgsql;

-- Observe the signal without acquiring the lock or waiting for the writer to commit.
CREATE FUNCTION opfusion_offset_wait_writer() RETURNS void AS $$
BEGIN
    FOR i IN 1..500 LOOP
        IF EXISTS (
            SELECT 1 FROM pg_locks
            WHERE locktype = 'advisory' AND classid = 'opfusion_offset'::regclass
              AND objid = 1 AND objsubid = 2 AND granted
        ) THEN
            RETURN;
        END IF;
        PERFORM pg_sleep(0.01);
    END LOOP;
    RAISE EXCEPTION 'writer did not acquire the row lock';
END;
$$ LANGUAGE plpgsql;

-- The writer occupies one worker. The other must see its signal before
-- gsql starts the top-level SELECT FOR UPDATE in the next worker.
EXPLAIN (COSTS OFF) SELECT id, v FROM opfusion_offset WHERE k >= 0 ORDER BY k LIMIT 1 OFFSET 1 FOR UPDATE;

-- Recheck both rows. OFFSET skips the first and the second returns its new value.
\parallel on 2
DO $$ BEGIN
    UPDATE opfusion_offset SET v = v * 10 WHERE id IN (1, 2);
    PERFORM opfusion_offset_wait_reader();
END $$;
SELECT opfusion_offset_wait_writer();
SELECT id, v FROM opfusion_offset WHERE k >= 0 ORDER BY k LIMIT 1 OFFSET 1 FOR UPDATE;
\parallel off

-- A key that no longer qualifies must not consume OFFSET.
\parallel on 2
DO $$ BEGIN
    UPDATE opfusion_offset SET k = -1 WHERE id = 1;
    PERFORM opfusion_offset_wait_reader();
END $$;
SELECT opfusion_offset_wait_writer();
SELECT id, v FROM opfusion_offset WHERE k >= 0 ORDER BY k LIMIT 1 OFFSET 1 FOR UPDATE;
\parallel off

-- SKIP LOCKED does not wait. Only the last SELECT, started after the
-- tested query finishes, waits on row 1 and lets the writer commit.
EXPLAIN (COSTS OFF) SELECT id FROM opfusion_offset WHERE id >= 1 ORDER BY id LIMIT 1 OFFSET 1 FOR UPDATE SKIP LOCKED;
\parallel on 2
DO $$ BEGIN
    PERFORM id FROM opfusion_offset WHERE id = 1 FOR UPDATE;
    PERFORM opfusion_offset_wait_reader();
END $$;
SELECT opfusion_offset_wait_writer();
SELECT id FROM opfusion_offset WHERE id >= 1 ORDER BY id LIMIT 1 OFFSET 1 FOR UPDATE SKIP LOCKED;
SELECT id FROM opfusion_offset WHERE id = 1 FOR UPDATE;
\parallel off

-- Even an update to the skipped row must raise a serialization failure at RR.
SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL REPEATABLE READ;
\parallel on 2
DO $$ BEGIN
    UPDATE opfusion_offset SET v = 101 WHERE id = 1;
    PERFORM opfusion_offset_wait_reader();
END $$;
SELECT opfusion_offset_wait_writer();
SELECT id FROM opfusion_offset WHERE id >= 1 ORDER BY id LIMIT 1 OFFSET 1 FOR UPDATE;
\parallel off

DROP FUNCTION opfusion_offset_wait_writer();
DROP FUNCTION opfusion_offset_wait_reader();
DROP FUNCTION opfusion_offset_locked(int);
DROP TABLE opfusion_offset;
