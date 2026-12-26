\set ECHO none
-- Standalone single-node UTF-8 regression; run as the installation superuser.
-- No installed dictionary or pre-existing analyzer is required. All fixture
-- objects and analyzer rows are rolled back. Do not invoke gsql with -1.
\set QUIET on
\set ON_ERROR_STOP on
\pset format unaligned
\pset tuples_only on

BEGIN;
SET LOCAL client_min_messages = error;
SET LOCAL query_dop = 1;
SET LOCAL explain_perf_mode = normal;
SET LOCAL extra_float_digits = 3;
DO $compat$
DECLARE options text := current_setting('behavior_compat_options');
BEGIN
    IF position('accept_empty_str' IN coalesce(options, '')) = 0 THEN
        PERFORM set_config('behavior_compat_options',
            CASE WHEN coalesce(length(options), 0) = 0 THEN 'accept_empty_str'
                 ELSE options || ',accept_empty_str' END, true);
    END IF;
END;
$compat$;

CREATE SCHEMA bm25_match_test;
CREATE TABLE bm25_match_test.docs (
    id integer PRIMARY KEY, a text, b text, status text NOT NULL
) WITH (orientation = row, storage_type = astore, autovacuum_enabled = off);

-- Tiny valid resources make ASCII tokenization and the stop word "the"
-- deterministic. HMM is disabled, but its constructor still reads a model.
DO $bind$
DECLARE analyzer bigint;
BEGIN
    analyzer := pg_catalog.bm25_position_register_analyzer(
        convert_to(E'apple 10 n\nApple 10 n\nbanana 10 n\nBANANA 10 n\ncarrot 10 n\nalpha 10 n\nbeta 10 n\ngamma 10 n\nfiller 10 n\nthe 10 n\nTHE 10 n\nabsent 10 n\n', 'UTF8'),
        convert_to(E'0 0 0 0\n0 0 0 0\n0 0 0 0\n0 0 0 0\n0 0 0 0\nx:0\nx:0\nx:0\nx:0\n', 'UTF8'),
        convert_to(E'apple\n', 'UTF8'),
        convert_to(E'apple 1\n', 'UTF8'),
        convert_to(E'the\n', 'UTF8'), false, true);
    PERFORM pg_catalog.bm25_position_bind('bm25_match_test.docs'::regclass, 2::smallint, analyzer);
    PERFORM pg_catalog.bm25_position_bind('bm25_match_test.docs'::regclass, 3::smallint, analyzer);
END;
$bind$;

INSERT INTO bm25_match_test.docs VALUES
    (1, 'apple banana', 'alpha beta', 'keep'),
    (2, 'banana apple', 'beta alpha', 'keep'),
    (3, 'apple filler banana', 'alpha filler beta', 'keep'),
    (4, 'apple', 'beta', 'keep'),
    (5, 'banana', 'alpha', 'keep'),
    (6, 'carrot', 'gamma', 'keep'),
    (7, NULL, 'alpha beta', 'keep'),
    (8, '', '', 'keep'),
    (9, 'the', 'the', 'keep'),
    (10, 'apple apple banana', 'alpha beta', 'skip');
CREATE INDEX bm25_match_a ON bm25_match_test.docs USING bm25(a) WITH (positions = on);
CREATE INDEX bm25_match_b ON bm25_match_test.docs USING bm25(b) WITH (positions = on);
-- Exercise an online append as well as the build-time postings.
INSERT INTO bm25_match_test.docs VALUES (11, 'Apple BANANA', 'alpha beta', 'keep');
CREATE FUNCTION bm25_match_test.check_match(label text, predicate text, expected integer[],
    require_topk boolean DEFAULT true) RETURNS void LANGUAGE plpgsql AS $check$
DECLARE
    inner_sql text := 'SELECT id, pg_catalog.bm25_score(a,''apple banana'') AS score '
        || 'FROM bm25_match_test.docs WHERE ' || predicate;
    native_sql text := inner_sql || ' ORDER BY score DESC, id LIMIT 3';
    fallback_sql text := 'SELECT id,score FROM (' || inner_sql
        || ' OFFSET 0) ordinary ORDER BY score DESC,id LIMIT 3';
    plan_text text;
    all_ids integer[];
    native_ids integer[] := ARRAY[]::integer[];
    fallback_ids integer[] := ARRAY[]::integer[];
    native_scores double precision[] := ARRAY[]::double precision[];
    fallback_scores double precision[] := ARRAY[]::double precision[];
    r record;
BEGIN
    EXECUTE 'SELECT coalesce(array_agg(id ORDER BY id),ARRAY[]::integer[]) FROM ('
        || inner_sql || ' OFFSET 0) ordinary' INTO all_ids;
    IF all_ids IS DISTINCT FROM expected THEN
        RAISE EXCEPTION '%: expected matches %, got %', label, expected, all_ids;
    END IF;
    EXECUTE 'EXPLAIN (FORMAT JSON) ' || fallback_sql INTO plan_text;
    IF plan_text ~ '"Node Type"[[:space:]]*:[[:space:]]*"BM25 TopK Scan"' THEN
        RAISE EXCEPTION '%: comparison query unexpectedly used TopK', label;
    END IF;
    EXECUTE 'EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON) ' || native_sql INTO plan_text;
    IF require_topk AND plan_text !~ '"BM25 Execution Mode"[[:space:]]*:[[:space:]]*"Score-First"' THEN
        RAISE EXCEPTION '%: indexed query did not execute TopK: %', label, plan_text;
    ELSIF NOT require_topk AND plan_text ~ '"Node Type"[[:space:]]*:[[:space:]]*"BM25 TopK Scan"' THEN
        RAISE EXCEPTION '%: unsafe predicate unexpectedly used TopK: %', label, plan_text;
    END IF;
    FOR r IN EXECUTE native_sql LOOP
        native_ids := array_append(native_ids, r.id);
        native_scores := array_append(native_scores, r.score);
    END LOOP;
    FOR r IN EXECUTE fallback_sql LOOP
        fallback_ids := array_append(fallback_ids, r.id);
        fallback_scores := array_append(fallback_scores, r.score);
    END LOOP;
    IF native_ids IS DISTINCT FROM fallback_ids OR native_scores IS DISTINCT FROM fallback_scores THEN
        RAISE EXCEPTION '%: indexed ids/scores %/% differ from ordinary %/%',
            label, native_ids, native_scores, fallback_ids, fallback_scores;
    END IF;
END;
$check$;

DO $semantics$
DECLARE r record;
BEGIN
    -- Check SQL NULL, non-NULL empty strings and stop-only queries directly,
    -- rather than deriving their expected answers from another BM25 call.
    FOR r IN SELECT id,a,
        pg_catalog.bm25_match(a,'apple banana') AS default_or,
        pg_catalog.bm25_match(a,'apple banana','oR') AS explicit_or,
        pg_catalog.bm25_match(a,'apple banana','aNd') AS match_and,
        pg_catalog.bm25_match_phrase(a,'apple banana') AS phrase,
        pg_catalog.bm25_match(a,'apple apple','and') AS duplicate_and,
        pg_catalog.bm25_match(a,NULL::text) AS null_query,
        pg_catalog.bm25_match(a,'apple',NULL::text) AS null_mode,
        pg_catalog.bm25_match(a,'') AS empty_query,
        pg_catalog.bm25_match(a,E' \t\n ','AND') AS whitespace_query,
        pg_catalog.bm25_match(a,'the THE','or') AS stop_or,
        pg_catalog.bm25_match(a,'the','and') AS stop_and
        FROM bm25_match_test.docs
    LOOP
        IF r.null_query IS NOT NULL OR r.null_mode IS NOT NULL THEN
            RAISE EXCEPTION 'row %: NULL query or mode must return NULL', r.id;
        END IF;
        IF r.a IS NULL THEN
            IF r.default_or IS NOT NULL OR r.explicit_or IS NOT NULL OR r.match_and IS NOT NULL
                OR r.empty_query IS NOT NULL OR r.stop_or IS NOT NULL THEN
                RAISE EXCEPTION 'row %: NULL document must return NULL', r.id;
            END IF;
        ELSE
            IF r.default_or IS DISTINCT FROM (r.id IN (1,2,3,4,5,10,11))
                OR r.explicit_or IS DISTINCT FROM r.default_or
                OR r.match_and IS DISTINCT FROM (r.id IN (1,2,3,10,11))
                OR r.phrase IS DISTINCT FROM (r.id IN (1,10,11))
                OR r.duplicate_and IS DISTINCT FROM (r.id IN (1,2,3,4,10,11)) THEN
                RAISE EXCEPTION 'row %: unexpected default OR/explicit OR/AND/phrase/repeated AND: %/%/%/%/%',
                    r.id, r.default_or, r.explicit_or, r.match_and, r.phrase, r.duplicate_and;
            END IF;
            IF r.empty_query IS DISTINCT FROM false OR r.whitespace_query IS DISTINCT FROM false
                OR r.stop_or IS DISTINCT FROM false OR r.stop_and IS DISTINCT FROM false THEN
                RAISE EXCEPTION 'row %: query without searchable terms must return false', r.id;
            END IF;
        END IF;
    END LOOP;
END;
$semantics$;

DO $indexed$
DECLARE native_plan text; predicate text;
BEGIN
    PERFORM bm25_match_test.check_match('default OR',
        $$pg_catalog.bm25_match(a,'apple banana')$$, ARRAY[1,2,3,4,5,10,11]);
    PERFORM bm25_match_test.check_match('explicit mixed-case OR',
        $$pg_catalog.bm25_match(a,'apple banana','oR')$$, ARRAY[1,2,3,4,5,10,11]);
    PERFORM bm25_match_test.check_match('AND ignores order and adjacency',
        $$pg_catalog.bm25_match(a,'apple banana','aNd')$$, ARRAY[1,2,3,10,11]);
    PERFORM bm25_match_test.check_match('phrase still requires ordered adjacency',
        $$pg_catalog.bm25_match_phrase(a,'apple banana')$$, ARRAY[1,10,11]);
    PERFORM bm25_match_test.check_match('repeated query terms need one occurrence',
        $$pg_catalog.bm25_match(a,'apple apple','and')$$, ARRAY[1,2,3,4,10,11]);
    PERFORM bm25_match_test.check_match('OR ignores absent terms',
        $$pg_catalog.bm25_match(a,'apple absent','or')$$, ARRAY[1,2,3,4,10,11]);
    PERFORM bm25_match_test.check_match('AND rejects absent terms',
        $$pg_catalog.bm25_match(a,'apple absent','and')$$, ARRAY[]::integer[]);
    PERFORM bm25_match_test.check_match('AND ignores analyzed stop words',
        $$pg_catalog.bm25_match(a,'apple the banana','and')$$, ARRAY[1,2,3,10,11]);
    PERFORM bm25_match_test.check_match('empty query',
        $$pg_catalog.bm25_match(a,'')$$, ARRAY[]::integer[]);
    PERFORM bm25_match_test.check_match('stop-only AND',
        $$pg_catalog.bm25_match(a,'the','and')$$, ARRAY[]::integer[]);
    PERFORM bm25_match_test.check_match('mixed columns and Boolean operators',
        $p$(pg_catalog.bm25_match(a,'apple banana','and') AND pg_catalog.bm25_match(b,'alpha beta','and'))
            OR pg_catalog.bm25_match(b,'gamma')$p$, ARRAY[1,2,3,6,10,11]);
    PERFORM bm25_match_test.check_match('zero-scoring NULL document in another arm',
        $$pg_catalog.bm25_match(a,'apple') OR pg_catalog.bm25_match(b,'alpha')$$,
        ARRAY[1,2,3,4,5,7,10,11]);
    PERFORM bm25_match_test.check_match('safe text residual',
        $$pg_catalog.bm25_match(a,'apple banana','and') AND status='keep'$$, ARRAY[1,2,3,11]);
    FOREACH predicate IN ARRAY ARRAY[$$pg_catalog.bm25_match(a,'apple banana')$$,
        $$pg_catalog.bm25_match(a,'apple banana','and')$$] LOOP
        EXECUTE $$EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON)
            SELECT id, pg_catalog.bm25_score(a,'apple banana') AS score FROM bm25_match_test.docs WHERE $$
            || predicate || ' ORDER BY score DESC,id LIMIT 3' INTO native_plan;
        IF native_plan !~ '"BM25 Execution Mode"[[:space:]]*:[[:space:]]*"Score-First"'
            OR native_plan ~ '"BM25 Fallback Reason"'
            OR native_plan !~ '"BM25 Decoded Positions"[[:space:]]*:[[:space:]]*0[[:space:],}]' THEN
            RAISE EXCEPTION 'term match did not execute natively without decoding positions: %', native_plan;
        END IF;
    END LOOP;
END;
$indexed$;

DO $residuals$
BEGIN
    PERFORM bm25_match_test.check_match('NULL document in a different column',
        $$pg_catalog.bm25_match(b,'alpha') AND a IS NULL$$, ARRAY[7]);
    PERFORM bm25_match_test.check_match('non-NULL document',
        $$pg_catalog.bm25_match(b,'alpha') AND a IS NOT NULL$$, ARRAY[1,2,3,5,10,11]);
    PERFORM bm25_match_test.check_match('LIKE and exact phrase',
        $$pg_catalog.bm25_match_phrase(a,'apple banana') AND status LIKE 'ke%'$$, ARRAY[1,11]);
    PERFORM bm25_match_test.check_match('IN with a NULL element',
        $$pg_catalog.bm25_match(a,'apple banana') AND status IN ('keep',NULL)$$, ARRAY[1,2,3,4,5,11]);
    -- Exclude high-scoring rows. Applying NOT IN after LIMIT 3 would lose hits.
    PERFORM bm25_match_test.check_match('NOT IN before LIMIT',
        $$pg_catalog.bm25_match(a,'apple banana') AND id NOT IN (1,2,10,11)$$, ARRAY[3,4,5]);
    PERFORM bm25_match_test.check_match('NOT IN never true with a NULL element',
        $$pg_catalog.bm25_match(b,'alpha') AND a NOT IN ('banana',NULL)$$, ARRAY[]::integer[]);
    PERFORM bm25_match_test.check_match('ordinary disjunction under AND',
        $$pg_catalog.bm25_match(b,'alpha') AND (a IS NULL OR status LIKE 'sk%')$$, ARRAY[7,10]);
    PERFORM bm25_match_test.check_match('recheck filters in their own OR arms',
        $p$(pg_catalog.bm25_match_phrase(a,'apple banana') AND status LIKE 'sk%')
            OR (pg_catalog.bm25_match(b,'alpha') AND a IS NULL)$p$, ARRAY[7,10]);
    -- Row 7 cannot be found in the posting list for carrot.
    PERFORM bm25_match_test.check_match('ordinary OR arm needs a full scan',
        $$pg_catalog.bm25_match(a,'carrot') OR a IS NULL$$, ARRAY[6,7], false);
    PERFORM bm25_match_test.check_match('built-in scalar function',
        $$pg_catalog.bm25_match(b,'alpha') AND lower(status) NOT LIKE 'sk%'$$, ARRAY[1,2,3,5,7,11]);
    PERFORM bm25_match_test.check_match('volatile filters cannot be skipped or replayed',
        $$pg_catalog.bm25_match(b,'alpha') AND random() >= 0$$, ARRAY[1,2,3,5,7,10,11], false);
    PERFORM bm25_match_test.check_match('subquery result is not an external parameter',
        $$pg_catalog.bm25_match(b,'alpha') AND id < (SELECT max(id) FROM bm25_match_test.docs)$$,
        ARRAY[1,2,3,5,7,10], false);
END;
$residuals$;

SET LOCAL plan_cache_mode = force_generic_plan;
PREPARE bm25_residual_params(int,int,text) AS
    SELECT id, pg_catalog.bm25_score(a,'apple banana') AS score FROM bm25_match_test.docs
    WHERE pg_catalog.bm25_match(b,'alpha') AND (id IN ($1,$2,NULL) OR status LIKE $3)
    ORDER BY score DESC,id LIMIT 3;
DO $params$
DECLARE plan_text text; r record; ids integer[] := ARRAY[]::integer[];
BEGIN
    EXECUTE $$EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON)
        EXECUTE bm25_residual_params(2,7,'sk%')$$ INTO plan_text;
    IF plan_text !~ '"BM25 Execution Mode"[[:space:]]*:[[:space:]]*"Score-First"' THEN
        RAISE EXCEPTION 'parameterized filters did not use TopK: %', plan_text;
    END IF;
    FOR r IN EXECUTE $$EXECUTE bm25_residual_params(2,7,'sk%')$$ LOOP
        ids := array_append(ids,r.id);
    END LOOP;
    IF array_length(ids,1) <> 3 OR NOT (ids @> ARRAY[2,7,10]) THEN
        RAISE EXCEPTION 'unexpected parameterized hits: %', ids;
    END IF;
END;
$params$;
DEALLOCATE bm25_residual_params;

PREPARE bm25_match_param(text,text) AS
    SELECT id,pg_catalog.bm25_score(a,$1) AS score FROM bm25_match_test.docs
    WHERE pg_catalog.bm25_match(a,$1,$2) ORDER BY score DESC,id LIMIT 3;
PREPARE bm25_match_param_oracle(text,text) AS
    SELECT id,score FROM (
        SELECT id,pg_catalog.bm25_score(a,$1) AS score FROM bm25_match_test.docs
        WHERE pg_catalog.bm25_match(a,$1,$2) OFFSET 0
    ) ordinary ORDER BY score DESC,id LIMIT 3;
PREPARE bm25_match_default_param(text) AS
    SELECT count(*) FROM bm25_match_test.docs WHERE pg_catalog.bm25_match(a,$1);
PREPARE bm25_match_all_param(text,text) AS
    SELECT coalesce(array_agg(id ORDER BY id),ARRAY[]::integer[]) FROM bm25_match_test.docs
    WHERE pg_catalog.bm25_match(a,$1,$2);

CREATE FUNCTION bm25_match_test.check_prepared(query_text text, mode_text text,
    expected integer[])
RETURNS void LANGUAGE plpgsql AS $prepared$
DECLARE
    arguments text := format('(%L,%L)', query_text, mode_text);
    plan_text text;
    native_ids integer[] := ARRAY[]::integer[];
    fallback_ids integer[] := ARRAY[]::integer[];
    native_scores double precision[] := ARRAY[]::double precision[];
    fallback_scores double precision[] := ARRAY[]::double precision[];
    all_ids integer[];
    r record;
BEGIN
    EXECUTE 'EXECUTE bm25_match_all_param' || arguments INTO all_ids;
    IF all_ids IS DISTINCT FROM expected THEN
        RAISE EXCEPTION 'generic query % mode %: expected matches %, got %',
            query_text, mode_text, expected, all_ids;
    END IF;
    EXECUTE 'EXPLAIN (FORMAT JSON) EXECUTE bm25_match_param' || arguments INTO plan_text;
    IF plan_text !~ '"Node Type"[[:space:]]*:[[:space:]]*"BM25 TopK Scan"' THEN
        RAISE EXCEPTION 'generic parameter plan did not use TopK: %', plan_text;
    END IF;
    EXECUTE 'EXPLAIN (FORMAT JSON) EXECUTE bm25_match_param_oracle' || arguments INTO plan_text;
    IF plan_text ~ '"Node Type"[[:space:]]*:[[:space:]]*"BM25 TopK Scan"' THEN
        RAISE EXCEPTION 'generic parameter oracle unexpectedly used TopK';
    END IF;
    FOR r IN EXECUTE 'EXECUTE bm25_match_param' || arguments LOOP
        native_ids := array_append(native_ids, r.id);
        native_scores := array_append(native_scores, r.score);
    END LOOP;
    FOR r IN EXECUTE 'EXECUTE bm25_match_param_oracle' || arguments LOOP
        fallback_ids := array_append(fallback_ids, r.id);
        fallback_scores := array_append(fallback_scores, r.score);
    END LOOP;
    IF native_ids IS DISTINCT FROM fallback_ids OR native_scores IS DISTINCT FROM fallback_scores THEN
        RAISE EXCEPTION 'generic query % mode %: indexed %/% differ from ordinary %/%',
            query_text, mode_text, native_ids, native_scores, fallback_ids, fallback_scores;
    END IF;
END;
$prepared$;

DO $parameters$
DECLARE count_rows bigint;
BEGIN
    PERFORM bm25_match_test.check_prepared('apple banana','OR',ARRAY[1,2,3,4,5,10,11]);
    PERFORM bm25_match_test.check_prepared('apple banana','and',ARRAY[1,2,3,10,11]);
    PERFORM bm25_match_test.check_prepared('apple absent','oR',ARRAY[1,2,3,4,10,11]);
    PERFORM bm25_match_test.check_prepared('apple absent','AND',ARRAY[]::integer[]);
    PERFORM bm25_match_test.check_prepared('apple apple','and',ARRAY[1,2,3,4,10,11]);
    PERFORM bm25_match_test.check_prepared('','or',ARRAY[]::integer[]);
    PERFORM bm25_match_test.check_prepared('the','and',ARRAY[]::integer[]);
    PERFORM bm25_match_test.check_prepared(NULL,'or',ARRAY[]::integer[]);
    PERFORM bm25_match_test.check_prepared('apple',NULL,ARRAY[]::integer[]);
    -- Reuse the same plan after empty/NULL/different-mode executions.
    PERFORM bm25_match_test.check_prepared('apple banana','OR',ARRAY[1,2,3,4,5,10,11]);
    EXECUTE 'EXECUTE bm25_match_default_param(''apple banana'')' INTO count_rows;
    IF count_rows <> 7 THEN
        RAISE EXCEPTION 'prepared default OR returned % rows instead of 7', count_rows;
    END IF;
END;
$parameters$;

DO $invalid$
DECLARE command text; rejected boolean;
BEGIN
    FOREACH command IN ARRAY ARRAY[
        $$SELECT pg_catalog.bm25_match(a,'apple','xor') FROM bm25_match_test.docs WHERE id=1$$,
        $$SELECT pg_catalog.bm25_match(a,'apple','') FROM bm25_match_test.docs WHERE id=1$$,
        $$SELECT pg_catalog.bm25_match(a,'','bad') FROM bm25_match_test.docs WHERE id=1$$,
        $$SELECT pg_catalog.bm25_match(a,'the','bad') FROM bm25_match_test.docs WHERE id=1$$,
        $$SELECT id FROM bm25_match_test.docs WHERE pg_catalog.bm25_match(a,'apple','bad')
            ORDER BY pg_catalog.bm25_score(a,'apple') DESC,id LIMIT 3$$,
        $$EXECUTE bm25_match_param('apple','bad')$$
    ] LOOP
        rejected := false;
        BEGIN
            EXECUTE command;
        EXCEPTION WHEN SQLSTATE '22023' THEN
            rejected := true;
        END;
        IF NOT rejected THEN
            RAISE EXCEPTION 'invalid mode did not raise SQLSTATE 22023: %', command;
        END IF;
    END LOOP;
END;
$invalid$;

-- Deleted/updated postings remain physically present; only visible heap
-- versions may contribute results. New postings must be visible immediately.
UPDATE bm25_match_test.docs SET a='carrot' WHERE id=1;
DELETE FROM bm25_match_test.docs WHERE id=2;
INSERT INTO bm25_match_test.docs VALUES (12,'banana','gamma','keep');
DO $writes$
BEGIN
    PERFORM bm25_match_test.check_match('OR after insert/update/delete',
        $$pg_catalog.bm25_match(a,'apple banana')$$, ARRAY[3,4,5,10,11,12]);
    PERFORM bm25_match_test.check_match('AND after insert/update/delete',
        $$pg_catalog.bm25_match(a,'apple banana','and')$$, ARRAY[3,10,11]);
    PERFORM bm25_match_test.check_prepared('apple banana','or',ARRAY[3,4,5,10,11,12]);
    PERFORM bm25_match_test.check_prepared('apple banana','and',ARRAY[3,10,11]);
END;
$writes$;
DEALLOCATE bm25_match_param;
DEALLOCATE bm25_match_param_oracle;
DEALLOCATE bm25_match_default_param;
DEALLOCATE bm25_match_all_param;

-- Force a large posting tree with both sealed blocks and online appends.
-- The ordinary fallback must be able to read the same document frequencies
-- even when a full TopK snapshot does not fit in work_mem.
INSERT INTO bm25_match_test.docs
SELECT i, CASE WHEN i % 7 = 0 THEN 'apple apple banana' ELSE 'apple banana' END,
       'alpha beta', 'keep' FROM generate_series(100, 1123) AS i;
DO $memory$
DECLARE
    query_text text := $query$
        SELECT id, pg_catalog.bm25_score(a,'apple banana') AS score
        FROM bm25_match_test.docs
        WHERE pg_catalog.bm25_match_phrase(a,'apple banana')
        ORDER BY score DESC,id LIMIT 10
    $query$;
    line text;
    native boolean := false;
    fallback boolean := false;
    ranked text;
    expected text;
    actual text;
BEGIN
    ranked := 'SELECT json_agg(row_to_json(r) ORDER BY r.score DESC,r.id)::text FROM (' || query_text || ') r';
    PERFORM set_config('work_mem', '256MB', true);
    FOR line IN EXECUTE 'EXPLAIN (ANALYZE, TIMING OFF) ' || query_text LOOP
        native := native OR line LIKE '%BM25 Execution Mode: Score-First%';
    END LOOP;
    EXECUTE ranked INTO expected;
    PERFORM set_config('work_mem', '64kB', true);
    FOR line IN EXECUTE 'EXPLAIN (ANALYZE, TIMING OFF) ' || query_text LOOP
        fallback := fallback OR line LIKE '%BM25 Fallback Reason: BM25 scan memory exceeds work_mem%';
    END LOOP;
    EXECUTE ranked INTO actual;
    IF NOT native OR NOT fallback OR expected IS NULL OR expected IS DISTINCT FROM actual THEN
        RAISE EXCEPTION 'low memory BM25 mismatch: native %, fallback %, expected %, actual %',
            native, fallback, expected, actual;
    END IF;
END;
$memory$;
ROLLBACK;
SELECT 'bm25_match regression: ok';
