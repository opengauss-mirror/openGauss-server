\set ECHO none
-- Standalone regression: use a disposable A-compatible database with BM25.
-- Requires max_prepared_transactions > 0. Do not run gsql with -1.
-- Run: gsql -v ON_ERROR_STOP=1 -f bm25_transaction_cleanup.sql
\set ON_ERROR_STOP on
SET client_min_messages = error;
DROP SCHEMA IF EXISTS bm25_transaction_cleanup CASCADE;
CREATE SCHEMA bm25_transaction_cleanup;
SET search_path = bm25_transaction_cleanup, public;

CREATE TABLE docs (id int PRIMARY KEY, p int NOT NULL, content text NOT NULL)
WITH (storage_type = ASTORE) PARTITION BY RANGE (p) (
    PARTITION p0 VALUES LESS THAN (100),
    PARTITION p1 VALUES LESS THAN (200),
    PARTITION pmax VALUES LESS THAN (MAXVALUE)
);
CREATE INDEX docs_bm25 ON docs USING bm25(content) LOCAL;

CREATE FUNCTION assert_corpus(expected_ids text) RETURNS void
LANGUAGE plpgsql AS $$
DECLARE actual_ids text;
BEGIN
    SELECT string_agg(id::text, ',' ORDER BY id) INTO actual_ids FROM docs;
    IF actual_ids IS DISTINCT FROM expected_ids THEN
        RAISE EXCEPTION 'visible rows mismatch: expected %, got %', expected_ids, actual_ids;
    END IF;
    IF EXISTS (SELECT 1 FROM docs WHERE content LIKE '%rolledback%') THEN
        RAISE EXCEPTION 'aborted text became visible';
    END IF;
    SELECT string_agg(id::text, ',' ORDER BY id) INTO actual_ids
    FROM (SELECT id FROM docs ORDER BY content <&> 'apple' DESC LIMIT 100) q;
    IF actual_ids IS DISTINCT FROM expected_ids THEN
        RAISE EXCEPTION 'BM25 corpus mismatch: expected %, got %', expected_ids, actual_ids;
    END IF;
END;
$$;

-- PREPARE releases transaction memory without going through CommitTransaction.
-- The next INSERT touches other physical index partitions in the same session.
BEGIN;
INSERT INTO docs VALUES
    (1,0,'apple'), (2,49,'apple apple'), (3,50,'apple banana'),
    (4,99,'apple'), (5,100,'apple'), (6,199,'apple'),
    (7,200,'apple'), (8,299,'apple'), (9,400,'apple');
PREPARE TRANSACTION 'bm25_transaction_cleanup_prepare';
COMMIT PREPARED 'bm25_transaction_cleanup_prepare';
INSERT INTO docs VALUES (10,150,'apple'), (11,250,'apple');
SELECT assert_corpus('1,2,3,4,5,6,7,8,9,10,11');

-- The first BM25 write belongs to a subtransaction that is subsequently aborted.
BEGIN;
SAVEPOINT bm25_work;
INSERT INTO docs VALUES (12,50,'apple rolledback');
ROLLBACK TO SAVEPOINT bm25_work;
COMMIT;
INSERT INTO docs VALUES (12,50,'apple'), (13,250,'apple');
SELECT assert_corpus('1,2,3,4,5,6,7,8,9,10,11,12,13');

-- PL/pgSQL exception blocks also create subtransactions. The successful first
-- INSERT must be rolled back together with the rejected duplicate.
DO $$ BEGIN
    BEGIN
        INSERT INTO docs VALUES (14,150,'apple rolledback');
        INSERT INTO docs VALUES (1,999,'apple duplicate');
        RAISE EXCEPTION 'duplicate unexpectedly accepted';
    EXCEPTION WHEN unique_violation THEN NULL;
    END;
END $$;
INSERT INTO docs VALUES (14,150,'apple'), (15,250,'apple');
SELECT assert_corpus('1,2,3,4,5,6,7,8,9,10,11,12,13,14,15');

-- Top-level abort cleanup must also clear state whose recorded subxid aborted.
BEGIN;
SAVEPOINT bm25_work;
INSERT INTO docs VALUES (16,50,'apple rolledback');
ROLLBACK TO SAVEPOINT bm25_work;
ROLLBACK;
-- An aborted BM25 append uses the existing fail-safe contract: rebuild the
-- index before scanning again. The transaction cleanup must still complete.
REINDEX INDEX docs_bm25;
INSERT INTO docs VALUES (16,50,'apple'), (17,250,'apple');
SELECT assert_corpus('1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17');

DO $$ BEGIN
    IF EXISTS (SELECT 1 FROM pg_prepared_xacts WHERE database = current_database()) THEN
        RAISE EXCEPTION 'prepared transaction leaked';
    END IF;
END $$;
DROP SCHEMA bm25_transaction_cleanup CASCADE;
RESET search_path;
RESET client_min_messages;
SELECT 'BM25_TRANSACTION_CLEANUP_PASS';
\set ECHO all
