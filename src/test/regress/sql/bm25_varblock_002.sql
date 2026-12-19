-- BM25 VarBlock: heap-first build (building=true) + update/vacuum/reindex + bulk delete
-- (Merged old 004/006; parallel_workers omitted here so ORDER BY <&> ties stay stable in regression.)
SET client_min_messages = error;

DROP TABLE IF EXISTS bm25_varblock_002;

CREATE TABLE bm25_varblock_002 (
    id int PRIMARY KEY,
    content text
);

INSERT INTO bm25_varblock_002(id, content)
SELECT g, 'apple'::text
FROM generate_series(1, 800) g;

INSERT INTO bm25_varblock_002(id, content)
SELECT g, 'banana'::text
FROM generate_series(801, 1600) g;

CREATE INDEX bm25_varblock_002_bm25_idx ON bm25_varblock_002 USING bm25(content);

SET enable_seqscan = off;
SET enable_indexscan = on;

COPY (SELECT /*+ indexscan(bm25_varblock_002 bm25_varblock_002_bm25_idx) */ id
      FROM bm25_varblock_002
      ORDER BY content <&> 'apple' DESC
      LIMIT 5) TO STDOUT;

UPDATE bm25_varblock_002
SET content = 'grape'
WHERE id BETWEEN 41 AND 200;

VACUUM bm25_varblock_002;

COPY (SELECT /*+ indexscan(bm25_varblock_002 bm25_varblock_002_bm25_idx) */ id
      FROM bm25_varblock_002
      ORDER BY content <&> 'apple' DESC
      LIMIT 5) TO STDOUT;

COPY (SELECT /*+ indexscan(bm25_varblock_002 bm25_varblock_002_bm25_idx) */ id
      FROM bm25_varblock_002
      ORDER BY content <&> 'grape' DESC
      LIMIT 5) TO STDOUT;

REINDEX INDEX bm25_varblock_002_bm25_idx;

DELETE FROM bm25_varblock_002 WHERE id BETWEEN 500 AND 1200;
VACUUM bm25_varblock_002;

SET enable_seqscan = off;
SET enable_indexscan = on;

COPY (SELECT /*+ indexscan(bm25_varblock_002 bm25_varblock_002_bm25_idx) */ id
      FROM bm25_varblock_002
      ORDER BY content <&> 'banana' DESC
      LIMIT 5) TO STDOUT;

DROP TABLE bm25_varblock_002;

-- Once five rare hits set the threshold, Seek must keep the 14th posting (chunk tail)
-- and find the last hit across several full chunks. Disable length normalization.
CREATE TABLE bm25_seek_tail (id int, content text) WITH (storage_type=astore);
CREATE INDEX bm25_seek_tail_ix ON bm25_seek_tail USING bm25(content);
SET bm25_b = 0;
SET bm25_topk = 5;
SET max_score_ratio = 1.05;
SET enable_bm25_taat = off;
INSERT INTO bm25_seek_tail SELECT g, CASE WHEN g <= 5 THEN 'quokka'
    WHEN g IN (19, 5000) THEN 'quokka kiwi' ELSE 'kiwi' END FROM generate_series(1, 5000) g ORDER BY g;
COPY (SELECT count(*) FROM
      (SELECT id FROM bm25_seek_tail ORDER BY content <&> 'quokka kiwi' DESC LIMIT 5) q
      WHERE id IN (19, 5000)) TO STDOUT;
RESET enable_bm25_taat;
RESET max_score_ratio;
RESET bm25_topk;
RESET bm25_b;
DROP TABLE bm25_seek_tail;
